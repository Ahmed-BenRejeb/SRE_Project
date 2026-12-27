# 001 — The ledger was OOM-killed by its own reconciliation

- **Ticket:** T00.5 (ledger and SLOs)
- **Date(s):** 2026-12-27
- **Time spent:** ~30 min from symptom to deployed fix

> Draft written by Claude from what happened in the session. **Ahmed: rewrite "Root cause",
> "Gaps" and "The 2-minute version" in your own words** — those are the parts you'll speak from.

## Prediction (write BEFORE reproducing)
None: this wasn't a planned experiment. It showed up minutes after the first deploy of the ledger
to the cluster, while it was catching up on the 23.7M messages already in `raw-events`.

## Symptom
In the lab's "Inside Kubernetes" panel: `ledger-0 · Running · ready · ↻ 1 · last exit 137 OOMKilled`.
Control-plane events at the same time: `Readiness probe failed: … context deadline exceeded` on
`ledger-0`, then `Created`/`Started ×2` (the kubelet restarting the container in place).

## Impact
- Ledger availability: one container restart (~1 min of no ledger reports) while catching up.
- No data impact: the ledger only reads Kafka; it resumed from its last checkpoint.
- Risk if left: the ledger would be killed every time its reconciliation window grew past a few
  million ids, i.e. it could never produce the full-replay report it exists for.

## Timeline (UTC, from `kubectl get events`)
| Time | What I saw / did |
|---|---|
| 23:55:46 | `ledger-0` scheduled on k3d-dev-agent-2, PVC `state-ledger-0` provisioned |
| 23:55:52 | image pulled, container started; ledger consuming from offset 0 |
| 23:56:38 | readiness probe times out (`/stats` took > 1 s) |
| ~23:57 | container exits 137, reason **OOMKilled** (limit 512 Mi); kubelet restarts it |
| 23:57:25 | restarted, resumes from its checkpoint |
| ~00:00 | first fix deployed (chunked reconcile): **OOMKilled again** one minute after start |
| ~00:03 | read the container's cgroup: `memory.current` 326 Mi, `memory.peak` 512 Mi, anon 323 Mi while idle |
| ~00:04 | second cause found (the id-span array) and fixed; peak 260 Mi over several cycles, 0 restarts |

## Hypotheses
| # | Hypothesis | How I tested it | Result |
|---|---|---|---|
| 1 | The background reconciliation (every 30 s, over every id seen so far) allocates temporary arrays proportional to the window, and one of them is int64 (8 bytes/id) | `tracemalloc` peak of the old `reconcile()` on 8M and 15M ids | ✅ 152 MB at 8M ids, 285 MB at 15M (~19 bytes per id), growing with the window |
| 2 | The probe timeouts are the same cause: big numpy work holds the GIL, so `/stats` answers late | probe timeouts coincide with the reconciliation | plausible, not isolated |
| 3 | Hypothesis 1 is the *whole* cause | deployed the chunked fix | ❌ OOMKilled again after 1 min. Only half the story |
| 4 | Something else stays allocated between cycles | cgroup `memory.stat`: 323 Mi **anon** while idle (expected ~135: 61.5 MB counts + Python + librdkafka) | ✅ `nz = np.flatnonzero(copies)` (to find the first and last id) = 8 bytes × 23.4M ids = 187 MB, kept alive by the loop variable |

## Root cause
*(Ahmed: rewrite.)* `reconcile()` compared the two books over the whole window at once. Every
comparison (`copies > 0`, `in_kafka & ~seen`, …) creates a temporary array with one byte per
event_id, and the extra-copies count did `np.maximum(copies.astype(np.int64) - 1, 0)`: two int64
arrays, 8 bytes per id each. Memory therefore grew with the number of ids seen (~19 bytes/id). The
cgroup memory limit (512 Mi) is enforced by the kernel: crossing it gets the process SIGKILLed by
the OOM killer, which Kubernetes reports as exit code 137, reason OOMKilled.

## Fix
- Reconcile in **chunks of 4M ids**, accumulating the counts: peak memory no longer depends on the
  window size.
- Count extra copies as `sum(copies) − ids present` (a single reduction), not with an int64 copy.
- Find the first and last id seen by scanning in chunks (`id_span`), instead of
  `np.flatnonzero` over all ids (an int64 index per id, 187 MB at 23.4M, ~490 MB at 61.5M).
- Readiness probe `timeoutSeconds: 3` (default 1 s is too short while a reconciliation runs).

Rejected: raising the memory limit. It would hide the bug until the next, bigger window (the full
replay is 61.5M ids), and the T00.5 constraint is that the ledger must not become the problem.

## Evidence
| Metric | Before | After |
|---|---|---|
| reconcile peak extra memory, 8M-id window | 152 MB | 16 MB |
| reconcile peak extra memory, 15M-id window | 285 MB | 16 MB |
| reconcile peak extra memory, 61.5M-id window | (would be ~1.2 GB) | 16 MB |
| same answers on the self-test (100k ids, 1 % drop, 0.5 % dup) | 1,000 / 500 / 0 | 1,000 / 500 / 0 |
| ledger pod, cgroup anon memory when idle (23.4M ids) | 323 Mi | 169 Mi |
| ledger pod, cgroup `memory.peak` over several reconcile cycles | 512 Mi (limit) → OOMKilled | 260 Mi, 0 restarts |

## Read after
- Kubernetes docs: "Resource Management for Pods and Containers" (requests vs limits, OOM kill)
- Linux cgroup v2 memory controller: `memory.max`, `memory.peak`, `memory.stat` (anon vs file) and the OOM killer.
  Lesson: read the kernel's numbers (`memory.peak`, anon) instead of guessing from the code;
  the first guess was only half right.

## What breaks at 100×
100× the events (6 billion ids): one byte per id is 6 GB of ledger state on one pod. The design
would have to change: shard the ledger by partition (each instance owns some partitions' ids), or
keep a compact structure (run-length ranges of ids, or a bitmap per run) instead of a dense array.

## Gaps (from interviewer mode)
*(Ahmed: fill in after an interviewer-mode session.)*

## The 2-minute version
*(Ahmed: rewrite in your words.)* I built a ledger that checks every event_id across the pipeline.
On its first deploy it was OOM-killed: its reconciliation allocated temporary arrays that grew with
the number of ids, ~19 bytes per id, and passed its 512 Mi limit. I measured the peak with
tracemalloc (285 MB at 15M ids), changed it to work in fixed-size chunks (flat 16 MB, same answers
on the fault-injection self-test), and kept the limit instead of raising it, because a bigger limit
would only have moved the failure to the full 61.5M replay.

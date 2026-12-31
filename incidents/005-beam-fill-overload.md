# 005 — Beam fill: a burst at 3× capacity

- **Ticket:** T01
- **Date(s):** 31 Dec 2026 –
- **Time spent:** (in progress)

> Drafted by Claude from what happened in the session. **Ahmed: rewrite "Root cause" and "The
> 2-minute version" in your own words.**

## Prediction (write BEFORE reproducing)
Ahmed, 31 Dec 2026, before the first fill: **"sim timeouts, events lost"**: ingest queues requests,
latency climbs past the sender's 5 s timeout, the sender gives up, and the ledger shows losses.

## Setup (measured first, as the ticket asks)
Where: namespace **tier0-load** (a kustomize overlay of tier0 with its own topic `raw-events-load`,
NodePorts 31090/31092/31093, no lake), so the fills use fresh event_ids and never touch the proven
full-replay state.

What ingest sustains (1 pod, 1 Redpanda broker, laptop; `sim --rate 0 | d2 -workers N`, 200k–300k
events per step, latency from ingest's own histogram via `tools/promhist.py`):

| connections | throughput | p50 | p99 |
|---|---|---|---|
| 8 | 2,685/s | | |
| 16 | 4,940/s | | |
| 32 | 6,056–6,307/s | 3.2 ms | 18.1 ms |
| 64 | 8,327–9,933/s | 3.7 ms | 18.4 ms |
| 128 | 10,541/s | 6.3 ms | 25.0 ms |
| 256 | 14,420/s | 8.7 ms | 38.5 ms |
| 512 | **16,318/s** | 16.3 ms | **49.2 ms** (≈ the 50 ms SLO) |
| 1,024 | 15,180/s (lower) | 24.9 ms | 97.1 ms |

**Sustained ≈ 16,000 events/s** within the latency SLO. Past 512 connections, more concurrency
only adds queueing (Little's law: in-flight = throughput × latency; throughput stopped growing, so
latency grew instead). Ingest memory 22 Mi → 89 Mi at 1,024 connections (limit 256 Mi). The sim
alone produces ~47,600 events/s, so the load generator was not the limit.

**The fill:** baseline 2,000/s, burst **48,000/s (3 × 16k)** for 90 s. Two sims with separate id
ranges (one tops out at ~47k/s), each into d2 (2,048 workers, 200,000-event buffer, 5 s request
timeout, no retries). Script: `drills/t01/fill.sh` (same script for before and after).

## Symptom
"Before" run (2 fills, 240 s period, 90 s bursts at 48k/s, baseline 2k/s, d2 with 5 s timeout and
no retries): the senders reported **8,773,395 of 9,240,000 requests failed**. Ingest went into
**OOMKilled → CrashLoopBackOff** (6 restarts, exit 137). Readiness probes failed first
("context deadline exceeded"), then "connection refused". Once ingest was down, the senders
burned through the rest of their events as instant failures (~8,500/s).

## Impact
Ledger, settled, on the clean id range (sim B, 30,000,000–34,619,999: never sent before):
- sent 4,620,000 · in Kafka 233,415 · **LOST before Kafka 4,386,585 (95.0 %)** · lost after Kafka 0
- d2 counted 228,642 accepted: **4,773 "failed" requests were stored anyway** (reply lost)
- ingest: 6 OOM kills; the trigger and ledger were fine (0 lost after Kafka)
(Sim A's range 0–4.62M overlapped 800k ids from the throughput tests, so it's not used for numbers.)

## Timeline
| Time (local) | What I saw / did |
|---|---|
| 31 Dec ~23:50 | Measured what ingest sustains: ~16k/s at 512 connections, p99 49 ms |
| 00:15:15 | "Before" run starts (baseline 2k/s; burst due at ~00:17:45) |
| 00:15:20–00:16:40 | Prometheus: ingest goroutines 13 → **3,159**, memory 76 → 141 MB, at only 2,000 accepted/s |
| 00:16:13 | Redpanda: `Segment roll lock contested for {kafka/raw-events-load/2}`; produce ack p99 2.1–2.3 s, 5.0 s at 00:17:00 |
| 00:17:00 | accepted/s collapses (561/s); scrapes stop; ingest OOMKilled, **before the burst** |
| 00:24:06 | senders done; 6 restarts; ledger: 95 % lost |
| 00:26–00:29 | Test of hypothesis 2: same 2×2,048 workers, baseline only: **no OOM**, ~280 goroutines, 30 MB, produce p99 4–86 ms, 0 Redpanda warnings |
| ~00:35 | Fix: ingest load shedding + IdleTimeout + GOMEMLIMIT; d2 retries with full jitter |

## Hypotheses
| # | Hypothesis | How I tested it | Result |
|---|---|---|---|
| 1 | (Ahmed's prediction) sender timeouts → events lost | before run + ledger | ✅ outcome (95 % lost), ✅ timeouts happened (5 s produce waits), but the dominant mechanism was the OOM kill below |
| 2 | (Claude) too many open connections: 2×2,048 keep-alive connections = ~3,000 goroutines + buffers push ingest past 256 Mi, burst or not | same senders, baseline only, no burst | ❌ no OOM, ~280 goroutines, 30 MB. Connections alone are harmless |
| 3 | (Claude, from Prometheus) Redpanda slowed (segment-roll stall, as in incident 002); ingest has **no limit on waiting requests**, so in-flight = rate × ack time = 2,000/s × ~2 s ≈ 4,000 requests, each holding memory → OOM | produce p99 and goroutines over time; Redpanda log | ✅ stall at 00:16:13 = the jump in ack time and goroutines; none in the baseline-only run |

## Root cause
*(Ahmed: rewrite.)* Ingest had no admission control. Its memory was proportional to arrival rate ×
downstream latency (Little's law), with no upper bound, so **any** slowdown in Redpanda, here a
2–5 s segment-roll stall at a gentle 2,000 events/s, turned into thousands of requests waiting
inside ingest, each holding a goroutine and its body, until the kernel OOM-killed it. A dead ingest
then refused everything, and the senders, which didn't retry, counted every event as lost. The
burst was never the trigger: the system fell over at 1/8 of its capacity because one dependency
paused. That's a cascading failure: a slow dependency became a dead service.

## Fix
**Round 1** (ingest `-max-inflight 1024` + `IdleTimeout` + `GOMEMLIMIT=200MiB`; d2 `-retries 30`
with full-jitter backoff honouring `Retry-After`). Same experiment, fresh ids (40M, 50M):
- **0 lost** (ledger, settled, 9,240,000 events), 0 failed at the senders, **0 ingest restarts**,
  ingest memory 150–202 Mi (was OOM-killed at 256 Mi six times)
- ~2.23M requests shed (503 + Retry-After) and retried; 3,147 extra copies in Kafka from retries of
  requests that had been stored (reply lost), removed by the trigger's dedupe
- the backlog moved to the **sender**: 1,000 s to send what was scheduled for 480 s, sim up to 478 s
  behind schedule. Shedding moves overload to where it can wait; it doesn't add capacity
- **latency SLO missed**: accepted-request p99 422 ms in the median minute, max 5,000 ms (the produce
  timeout), 32 of 34 minutes above 50 ms. Little's law: 1,024 admitted at ~13k/s ≈ 80 ms of queueing
  each, more when Redpanda slows. 1,024 protects memory but is too many to protect latency.

**Round 2**: `-max-inflight 256`, from the capacity table (256 connections: 14.4k/s at p99 38.5 ms,
inside the SLO). More 503s and retries, but admitted requests stay fast.
Result (fresh ids 15M, 20M): **0 lost**, 0 restarts, ingest memory ~115 Mi, 69 extra copies (was
3,147: fewer produce timeouts), accepted p99 **77 ms** in the median minute (was 422), worst 1,271 ms
(was 5,000), 22 of 37 minutes above 50 ms. Better, still not inside the latency SLO at saturation.

**Where is the ceiling?** 2 ingest replicas, same load (d2 with retries, 400k events per step):

| ingest replicas | connections | accepted/s | accepted p99 |
|---|---|---|---|
| 1 | 512 | 14,709 | 36.9 ms |
| 2 | 512 | 11,926 | 96.3 ms |
| 2 | 1,024 | 15,148 | 83.4 ms |

A second ingest pod added **no throughput and doubled latency**: twice as many requests waiting on
the same broker (Little's law: same throughput, more in flight, so each waits longer). The ceiling
is **Redpanda, running with `--smp=1`**: one Seastar shard (one core) does all produce work for all
partitions, which also explains why a segment roll stalls everything. Autoscaling ingest here would
make the SLO worse: the classic mistake of scaling the tier that isn't the bottleneck.

**Correction (same night): that conclusion was wrong, or at least incomplete.** Tests that each
removed one candidate, all at ~15k/s:

| change | accepted/s | accepted p99 |
|---|---|---|
| Redpanda `--smp=2` (partitions spread over both shards by its core balancer), 512 conns | 15,350 | 28.8 ms |
| + producer `-linger 5ms` (bigger batches), 512 / 1,024 conns | 15,303 / 15,617 | 28.4 / 35.4 ms |
| CPU during a run: Redpanda ~0.3 of 2 cores, ingest ~1.45 cores (no limit), d2 ~1.15, sim ~0.4 | | |
| `oha` GET /stats through the same NodePort | ~40,000 req/s | |
| `oha` POST /events (one fixed event → one partition) | **26,282/s, all 202** | |

The server side accepts at least 26k/s; the ~15k/s ceiling was mostly **the load generator**
(sim → pipe → d2), not ingest or Redpanda. The second Redpanda core still helped the tail (p99
~37 → ~29 ms at the same load). Lesson: confirm the bottleneck by measuring each candidate's
saturation (CPU, queueing) before changing it. "Throughput didn't change" after a change is the
signal that the change wasn't on the critical path. (Open: why d2 tops out at ~15k/s; and why two
ingest pods doubled latency, since the broker wasn't saturated.)

## Proof run: target set BEFORE it (31 Dec, 21:58)
6 fills on the ticket's clock (90 s at 48k/s every 600 s, baseline 2k/s), ingest `-max-inflight 256`,
Redpanda 2 cores, d2 `-retries 30`, fresh `tier0-load` (topic + checkpoints reset), ids 0–16.02M and
30M–46.02M. Script: `drills/t01/fill.sh 6 600 90 24000 1000 2048`.

**Drain target, computed before the run:** where the backlog waits is the sender (load shedding
moved it there). Per burst it grows by (48k offered − ~15k accepted) × 90 s ≈ 2.97M events, and
drains at (15k − 2k baseline) ≈ 13k/s → ≈ 228 s. **Target: each fill's backlog drained ≤ 300 s after
its burst ends** (fits inside the 510 s of baseline, so fills never pile up). Measured by: the sim's
lag behind its schedule returning to ~0, and accepted/s falling back to the baseline 2k/s.

Pass criteria (the ticket's "done when"): ledger 0 lost over all 6 fills; senders 0 failed; ingest
0 restarts; accepted-request p99 < 50 ms; drain ≤ 300 s per fill.

## Evidence
Proof run, 31 Dec 22:49–23:57 (systemd unit `t01-proof`; the two earlier attempts died with the
Claude session that started them: background jobs need their own cgroup).

| Metric | Before (no shedding, no retries) | After (shedding 256 + retries, Redpanda 2 cores) |
|---|---|---|
| events sent | 4,620,000 (clean range) | **32,040,000** (6 fills × 2 senders) |
| **lost (ledger, settled)** | **4,386,585 (95.0 %)** | **0** |
| failed at the senders | 4,391,358 | **0** (9.04M 503s, all retried) |
| ingest restarts | 6 (OOMKilled) | **0** in 66 min |
| ingest memory, max | 256 Mi → killed | **97 Mi** (sampler) |
| extra copies in Kafka | 23,286 (sim A, overlapping range) | 333 (retries of stored requests; removed by dedupe) |
| trigger lag, max | n/a | 46,355 messages, drained in seconds |
| accepted p99 per minute | up to 5,000 ms | median 80.8 ms, worst 658 ms; **41 of 67 minutes > 50 ms** |
| drain after each burst (target ≤ 300 s) | n/a | 177 · 197 · 204 · 209 · **357** · **~347** s |
| accepted/s, mean over burst + drain | n/a | 14,670 → 13,258 → 12,369 → 11,681 → 8,826 → 8,242 |

Graphs: `docs/img/t01-before.png`, `docs/img/t01-after.png`.

**Verdict against the ticket's "done when":**
- ✅ 0 lost across 6 consecutive fills (ledger)
- ✅ ingest refuses explicitly and fast (503 + Retry-After at once); the sender recovers without
  making it worse (full-jitter retries, 0 failures, 0 restarts)
- ❌ accepted requests within the latency SLO during fills: 41 of 67 minutes above 50 ms
- ⚠️ lag drains within the target set beforehand: 4 of 6 fills (177–209 s, the computed 228 s);
  fills 5–6 missed (357, ~347 s) because **accepted throughput fell fill after fill**
- ⚠️ consumers scale on a backlog signal: explained, not built (`design/t01-consumer-scaling.md`)

**Open, for the next round:** why throughput degrades over an hour (14.7k → 8.2k/s mean) with
ingest memory flat and no restarts. Candidates, none tested yet: the laptop's CPU is fully used
(Redpanda 2 cores + ingest ~1.5 + d2 ×2 ~2.3 + sims ~0.8 + trigger + ledger ≈ 8 cores) and/or
thermal throttling; Redpanda's growing log (12 segment-roll warnings in the hour, ack p99 spikes
to 485 ms); the 256 in-flight limit is still above the latency-safe level under these conditions.
Next: measure node CPU and CPU frequency over a run; try `-max-inflight 128`.

## What breaks at 100×

## Gaps (from interviewer mode)

## The 2-minute version

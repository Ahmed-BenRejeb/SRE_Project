# 14 · What went wrong along the way (your interview stories)

Every one of these really happened. Journals so far: `incidents/001` (ledger OOM), `002` (8 s freeze), `003` (reply lost). Each is a draft: rewrite its root cause and 2-minute version in your words.

| # | what happened | root cause (short) | what it teaches | journal |
|---|---|---|---|---|
| 1 | Redpanda frozen 8 s: the sender counted 1 failure, but that event was stored | an in-flight idempotent record can't be cancelled; ingest waited past the sender's 5 s timeout | layered timeouts: client > server worst case; "failed" ≠ "not stored" | **002** |
| 2 | kill -9 of ingest: Kafka held 12 more events than the 202 count | Redpanda acked, the process died before replying | at-least-once delivery; dedupe by event_id makes it harmless | **003** |
| 3 | rolling update of ingest during a replay: 23 requests failed | a terminating pod still receives traffic briefly; the sender doesn't retry | the T08 "before"; fix = readiness + preStop drain + retries with dedupe | T08 |
| 4 | the ledger OOM-killed twice on its first deploy | temporary arrays growing with the id count (285 MB at 15M ids), then a 187 MB index array | measure with the kernel's numbers (cgroup `memory.peak`); don't raise the limit to hide it | **001** |
| 5 | the ledger froze (deadlock) in its first local test | an HTTP thread called the Kafka client while holding a lock, while the main thread was in `consume()` | only one thread talks to the client; never hold a lock while waiting on the network | to write |
| 6 | checkpoint writes: most ~40 ms, but some > 2.5 s in the cluster | `fsync` behind Redpanda's heavy writes on the same disk (hypothesis) | tail latency; only visible with a histogram | to investigate |
| 7 | `kubectl delete --force --grace-period=0` didn't behave like a crash | the kubelet still sends SIGTERM first | a real SIGKILL needs the container runtime (`crictl stop -t 0`) | – |
| 8 | the lab's code popups did nothing | the script looked up the popup element before it existed in the page | reproduce in a real browser before guessing | – |

## How to turn one into a journal
Copy `incidents/TEMPLATE.md` to `incidents/00N-short-title.md`. Fill: symptom · impact (a number) ·
timeline · hypotheses **including the wrong ones** · root cause (the mechanism) · fix and the
alternatives you rejected · evidence (before/after) · what breaks at 100× · the 2-minute version.
Claude can draft from the session; **you** rewrite the root cause and the 2-minute version.

## Practise
Ask Claude for **"interviewer mode"** on incident 001: it will grill you with follow-ups and score
your answers. Do it out loud.

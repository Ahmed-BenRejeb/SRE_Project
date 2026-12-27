# 002 — Redpanda froze for 8 s: the sender said "failed", but the event was stored

- **Ticket:** T00 step 7 (ingest → Redpanda)
- **Date(s):** 2026-12-25 (the night of step 7)
- **Time spent:** ~1 h (including finding that a code comment I had written was wrong)

> Draft written by Claude from the session. **Ahmed: rewrite "Root cause", "Gaps" and "The 2-minute
> version" in your own words.**

## Prediction (write BEFORE reproducing)
Claude's comment in `createEvent` said: if Redpanda hangs, requests get a **503 within 5 s**
(`-produce-timeout`). Expected: some 503s, sender failures = 503s, nothing stored for them.

## Symptom
During a 12,000-event run, `docker pause redpanda` for 8 s, then unpause. The lab's verdict:
**"ingest has 1 more"**: the sender counted 11,999 accepted + 1 failed, but ingest and Kafka both
counted 12,000.

## Impact
1 event that the sender believes failed is in fact stored. Harmless alone; if the sender retried it,
the topic would hold it twice (a duplicate).

## Timeline
| Time | What I saw / did |
|---|---|
| t0 | sim running (python sender, 5 s HTTP timeout), Redpanda paused |
| t0 + 5 s | the sender's request times out → counted as failed |
| t0 + 8 s | Redpanda unpaused; ingest's request (still waiting) gets its ack → 202 written to a closed connection; ingest counts it accepted |

## Hypotheses
| # | Hypothesis | How I tested it | Result |
|---|---|---|---|
| 1 | ingest answers 503 after 5 s (`-produce-timeout`) | the pause test | ❌ ingest waited the full 8 s |
| 2 | the timeout only applies to records not yet sent; an in-flight record waits for its answer | read franz-go's docs/source on idempotent producing and `RecordDeliveryTimeout` | ✅ |

## Root cause
*(Ahmed: rewrite.)* With the idempotent producer, a record that has been sent but not acknowledged
**can't be failed early**: the client can't tell "never arrived" from "written, reply lost", and
failing it would break the idempotence guarantees. So `ProduceSync` waits until Redpanda answers,
whatever the context timeout. Meanwhile the sender's own timeout (5 s) is shorter than ingest's real
worst case (as long as Redpanda is frozen), so the **client gives up on work that is still happening**.

## Fix
- Documented the real behaviour in `createEvent` (the old comment was wrong) and on the lab page.
- The real rule: **layered timeouts**, each client's timeout must exceed the worst case of what it
  calls; or the server must answer by a deadline it can actually keep.
- Safety net already in place: a retried event would be a duplicate, and the trigger dedupes by
  `event_id`; the ledger (T00.5) shows such copies as "duplicated in Kafka".

## Evidence
| Metric | Value |
|---|---|
| sender: accepted / failed | 11,999 / 1 |
| ingest accepted | 12,000 |
| in Kafka | 12,000 |

## What breaks at 100×
Thousands of senders with short timeouts and automatic retries against a stalled broker: every
retry adds load and duplicates exactly when the system is weakest (a retry storm). Needed: retry
budgets with jittered backoff, and load shedding at ingest (T01).

## Gaps (from interviewer mode)
*(Ahmed: fill in.)*

## The 2-minute version
*(Ahmed: rewrite.)* I froze the broker for 8 seconds during a run. The sender reported one failure,
but that event was in Kafka: an idempotent producer can't cancel a record already in flight, so my
ingest service kept waiting after the sender's 5-second timeout had fired. It showed me that
"failed" from a client's point of view doesn't mean "not stored", that timeouts must be layered, and
why the pipeline needs deduplication by event ID.

## Seen again: full replay, 27 Dec 2026 (not provoked)
Facts only, from the session; the "why" is still open (Ahmed: hypothesis first).
- During the last 38.1M events of the full replay (d2 × 16 → ingest on k3d, ~6,000 events/s), the
  sender reported **80 failed** requests (no 202), 0 rejected.
- The ledger, settled, over all 61,540,413 ids: **26 lost before Kafka** (ids 60,336,183–186 and
  61,308,361–382), 0 lost after Kafka. So 54 of the 80 "failed" were stored anyway (reply lost:
  same pattern as above and incident 003).
- ingest's own counter: `produce_failed=26`, in two steps: 0 → 4 at 21:09:04 UTC (throughput
  dropped to 0 for ~1 s) and 4 → 26 at 21:12:38 UTC (**0 events accepted for 6 s**, 21:12:32–38).
- Redpanda logged, each time right as the stall began:
  `WARN storage - disk_log_appender.cc:107 - Segment roll lock contested for {kafka/raw-events/1}`
  (21:09:03.096 and 21:12:37.780).
- The 26 were resent with `just replay-gaps`; afterwards: 0 lost, 24,067,843 pairs, MATCH.
- Open questions: what is a segment roll and why would its lock stall produces for seconds? Why
  partition 1 both times? Does the shared laptop disk (the trigger's fsync, local-path PVs) matter?

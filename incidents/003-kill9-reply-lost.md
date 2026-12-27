# 003 — kill -9 of ingest: Kafka had more events than the sender was told about

- **Ticket:** T00 steps 9–11 (containers, Kubernetes); feeds T02 (kill -9)
- **Date(s):** 2026-12-25 to 2026-12-27
- **Time spent:** seen three times, explained the first time

> Draft written by Claude from the session. **Ahmed: rewrite "Root cause", "Gaps" and "The 2-minute
> version" in your own words.**

## Prediction (write BEFORE reproducing)
Killing ingest mid-run loses the requests in flight; Kafka should hold **at most** what the sender
got a 202 for.

## Symptom
Every time ingest was killed (or rolled) under load, Kafka held **more** events than the sender's
202 count.

## Impact
No data lost by this effect; the opposite: events stored that the sender thinks failed. A sender
that retries them would create duplicates.

## Timeline / occurrences
| when | how ingest died | sender got 202 | in Kafka | extra |
|---|---|---|---|---|
| step 9 | lab kill -9 of the ingest **container**, d2 × 16 | 18,677 | 18,689 | 12 |
| step 11 | lab kill -9 (crictl) of the ingest **pod**, d2 × 16 | 69,537 | 69,547 | 10 |
| replay, T00.5 | accidental rolling update of ingest | 135 not acknowledged | 6 of them stored | 6 |

## Hypotheses
| # | Hypothesis | How I tested it | Result |
|---|---|---|---|
| 1 | the lab's counting is wrong | the ledger (per event_id) on the replay: 135 unacknowledged, 6 present in Kafka, 129 missing | ❌ counts are right |
| 2 | Redpanda acknowledged the write, then ingest died before the 202 reached the sender | timing: the extras are exactly the requests in flight at the kill | ✅ |

## Root cause
*(Ahmed: rewrite.)* A request has three steps: ingest writes to Redpanda, Redpanda acks, ingest
answers 202. Kill the process between the ack and the 202 and the event is **stored but
unacknowledged**: the sender sees a reset connection and counts a failure. No protocol can avoid this
window (the Two Generals problem): it can only be made harmless. That's **at-least-once** delivery:
retrying is safe only because the trigger deduplicates by `event_id`.

## Fix
Nothing to "fix" in the window itself. What makes it safe:
- deterministic `event_id` + dedupe in the trigger (duplicates never reach the histogram);
- the ledger reports the copies ("duplicated in Kafka") so they're visible, not hidden;
- a sender that retries failures (T02/T08) can then do so safely.

## Evidence
See the table above; ledger on the replay: 129 lost before Kafka = 135 unacknowledged − 6 stored.

## What breaks at 100×
With many ingest replicas restarting often (rollouts, autoscaling), these "stored but unacknowledged"
events become a steady stream of duplicates once senders retry. Dedupe must then scale too (a
per-id seen list of 6 billion ids is 750 MB as a bitmap): shard it by partition, or use time-bounded
dedupe windows.

## Gaps (from interviewer mode)
*(Ahmed: fill in.)*

## The 2-minute version
*(Ahmed: rewrite.)* When I killed my ingest service under load, Kafka ended up with about ten more
events than the sender had been told were stored: the broker had acknowledged them, but the process
died before replying. That window can't be closed, only made harmless, so the pipeline is
at-least-once by design: events carry a deterministic ID and the consumer drops duplicates. My
ledger later confirmed it event by event: of 135 unacknowledged events in a replay, 6 were in fact
stored.

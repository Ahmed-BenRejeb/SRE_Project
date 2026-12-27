# 07 · ingest → Redpanda: a 202 that means "stored"

## What we built
Ingest now produces every valid event to `raw-events` with franz-go, **waits for Redpanda's ack
(acks=all)**, and only then answers 202. If the event can't be stored: **503**.

```
POST → read bytes → validate → ProduceSync(key="dataset/event_id", value=bytes) ─wait for ack─► 202
                                                    └─ error / timeout ──────────────────────► 503
```

## Decisions
| decision | why | alternative and its cost |
|---|---|---|
| 202 only **after** the ack | the sender forgets an event once it sees 202, so 202 must be true | 202 first: a crash in between loses events the sender thinks are safe |
| acks=all + idempotent producer | the broker drops duplicates from the client's own retries | acks=1 loses acked data if a leader dies (with replicas) |
| key = `dataset/event_id` | even spread over partitions; a replay lands in the same partition | key = dataset: everything in one partition (a hot partition) |
| produce the raw bytes | the trigger gets exactly what the sim sent | re-encoding could change floats |
| shutdown: HTTP first, Kafka client after | in-flight requests are waiting for acks | the reverse fails them |

## The mechanism: why it's ~3× slower
Each request now includes a round trip to Redpanda that waits for the write (~0.4 ms). With 1
connection, Little's Law: 1 request per ~0.5 ms ≈ 2,000/s. More connections in parallel help.

## Try it (lab, `just lab`)
Start Redpanda, ingest, then run the sim. The runs table has an **"in Kafka"** column and the
verdict checks **sender = ingest = Kafka**. Or by hand:
```bash
cd ingest && go run .                     # produces to localhost:19092, topic raw-events
oha -z 10s -c 16 -m POST -H 'Content-Type: application/json' \
  -d '{"v":1,"dataset":"oha","event_id":1,"sent_at_ns":1,"muons":[]}' http://localhost:8090/events
```

## Break it
| do this | expect | see it |
|---|---|---|
| ☠ kill -9 Redpanda in the lab during a sim run, then Start | ingest answers **503**; the sender counts "failed"; the verdict stays a match: nothing falsely acknowledged | lab: "N × 503" under ingest, failed dots |
| during a run: `docker pause redpanda; sleep 8; docker unpause redpanda` | requests stall; one in-flight event: the sender (5 s timeout) gives up, but ingest waits and it **is stored** | lab verdict "ingest has 1 more" |
| oha for 5 s (always event_id 1, same key) | everything lands in **one partition**: a hot partition | lab topic view |
| `go run . -linger 10ms`, run the python sender | no slowdown: `ProduceSync` flushes immediately (a wrong prediction we made) | sim rate |

## Measured
| | count-only | Kafka acks=all |
|---|---|---|
| oha, 1 connection | 13,423/s | 1,966/s, 0.50 ms |
| oha, 16 connections | 50,019/s | 16,099/s, 0.99 ms |
| python sender | 4,912/s | 1,698/s |
| d2 × 16 | 42,422/s | 13,188/s |
Kafka count = ingest count in every run. Redpanda used ~30% of a core; ingest 2.2 cores.

## Check
1. Why can franz-go not cancel a record that's already in flight, and what did the 8 s pause show?
2. A sender's "failed" doesn't mean "not stored". Why, and what protects us from the duplicate a retry would create?

## Files
`ingest/main.go` (`createEvent`, `newKafka`)

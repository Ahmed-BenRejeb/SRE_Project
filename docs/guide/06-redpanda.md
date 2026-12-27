# 06 · Redpanda: the Kafka log

## What we built
A single Redpanda broker (Kafka-compatible, one C++ binary) in a container, and the topic
`raw-events` with **3 partitions**. Started by the lab (Start on the Redpanda node), which runs
`docker compose up redpanda topics`; the one-shot `topics` job creates the topic.

## The concepts (slides: lab → Kafka basics)
- A **partition** is an append-only log; each message gets an **offset** (0, 1, 2…). Reading
  doesn't delete anything.
- The producer picks the partition: `hash(key) % 3`. Same key → same partition → ordered.
- A **consumer group** splits partitions between its members; each group stores a **committed
  offset** per partition. **Lag = high watermark − committed offset.**
- **acks**: when does the producer hear "stored"? 0 = never waits, 1 = leader wrote it,
  all = every in-sync replica has it.
- **Retention** deletes old segments (7 days here), so you can **replay** by moving an offset back.

## Decisions
| decision | why |
|---|---|
| Redpanda, not Apache Kafka | one process, no JVM/ZooKeeper, ~120 MB idle: fits a 16 GB laptop |
| 3 partitions | lets 3 consumers share the work later; also shows key spreading |
| named volume `tier0-redpanda` | data survives the container being removed |
| two listeners (internal 9092, external 19092) | containers and your laptop need different addresses (step 9) |

## Try it
```bash
docker exec redpanda rpk topic describe raw-events -p        # partitions, offsets, high watermarks
echo 'hello' | docker exec -i redpanda rpk topic produce raw-events -k test
docker exec redpanda rpk topic consume raw-events -p 0 -o -1 -n 1     # last message of partition 0
docker exec redpanda rpk group list
docker exec redpanda rpk group describe trigger              # members, committed offsets, LAG
```
In the lab, "Inside Redpanda" draws the same partitions and each group's position (▲).

## Break it
| do this | expect | see it |
|---|---|---|
| `docker exec redpanda rpk group seek trigger --to start` while the trigger runs | **INVALID_OPERATION**: you can only seek a group with no active members | rpk error |
| stop the trigger, then seek to start, start it | (without a checkpoint) it re-reads everything; with ours, the checkpoint decides (step 8) | trigger log |
| `docker exec redpanda rpk topic consume raw-events` on a fully read topic | it **waits**: lag is 0, it's waiting for new messages (Ctrl-C) | terminal |
| produce 8 messages **without a key** and describe the topic | all land in one partition: the **sticky partitioner** fills one batch at a time | `rpk topic describe -p` |
| `docker kill --signal KILL redpanda`, then Start in the lab | data is still there (volume); offsets unchanged | describe again |

## Check
1. Two consumer groups read the same topic. Does one slow down the other? Why not?
2. What exactly is "lag", and why is it the number you alert on?

## Files
`compose.yaml` (redpanda, topics) · `tools/lab/pipeline.json` (the Redpanda node)

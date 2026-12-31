# 06 · Redpanda: the Kafka log

## Slowly, step by step

```mermaid
flowchart LR
    P["producer<br/>(ingest)"]:::ing -->|"hash(key) % 3"| R0["partition 0<br/>0 1 2 3 4 5 …"]:::kaf
    P --> R1["partition 1<br/>0 1 2 3 4 …"]:::kaf
    P --> R2["partition 2<br/>0 1 2 3 4 5 6 …"]:::kaf
    R0 & R1 & R2 --> G1["group trigger<br/>bookmark per partition"]:::trg
    R0 & R1 & R2 --> G2["group ledger<br/>its own bookmarks"]:::led
    classDef sim fill:#dbeafe,stroke:#257de0,stroke-width:2px,color:#0b2a55
    classDef ing fill:#ffe8d9,stroke:#f47230,stroke-width:2px,color:#5a2300
    classDef kaf fill:#d5f5ec,stroke:#00a383,stroke-width:2px,color:#00392c
    classDef trg fill:#dcf5dc,stroke:#008a17,stroke-width:2px,color:#063d0c
    classDef led fill:#f7ead0,stroke:#9a6400,stroke-width:2px,color:#3d2800
    classDef k8s fill:#e9e3ff,stroke:#6a4ce2,stroke-width:2px,color:#24135c
    classDef file fill:#e6e9f1,stroke:#5b6b8c,stroke-width:2px,color:#1d2433
    classDef bad fill:#fde2e2,stroke:#dc3c3d,stroke-width:2px,color:#5c0c0c
    classDef ok fill:#dcf5dc,stroke:#0a9a20,stroke-width:2px,color:#063d0c
```

1. **A log, not a queue.** Messages are appended at the end and stay there (for 7 days). Reading doesn't remove anything.
2. **Offsets.** Each message gets a number in its partition: 0, 1, 2… A reader only needs to remember "the next number I should read".
3. **Partitions.** The topic is split into 3 separate logs so 3 readers could work in parallel. The message key decides which one: same key → same partition → kept in order.
4. **Consumer groups.** A group is a team of readers sharing the work: each partition goes to exactly one member. Each group keeps its own bookmarks, so the trigger and the ledger read the same data independently.
5. **Lag.** The newest offset minus a group's bookmark = how far behind that group is. That's the number you watch.
6. **Replay.** Move a bookmark back and the group reads history again. That's how you reprocess after fixing a bug.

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


## Local and Kubernetes
Same check, two ways. **Local** = `just lab` (processes on your laptop, Redpanda in Docker). **Kubernetes** = `just lab-k8s` (pods in k3d; from your laptop only NodePorts work: `<node-ip>` from `kubectl get nodes -o wide`). Ports: see page 00.

| what | local | Kubernetes |
|---|---|---|
| partitions, offsets | `docker exec redpanda rpk topic describe raw-events -p` | `kubectl -n tier0 exec redpanda-0 -- rpk topic describe raw-events -p` |
| consumer groups, lag | `docker exec redpanda rpk group describe trigger` | `kubectl -n tier0 exec redpanda-0 -- rpk group describe trigger` |
| last message of partition 0 | `docker exec redpanda rpk topic consume raw-events -p 0 -o -1 -n 1` | `kubectl -n tier0 exec redpanda-0 -- rpk topic consume raw-events -p 0 -o -1 -n 1` |
| metrics (lab topic view) | `curl -s localhost:19644/public_metrics` | `curl -s http://<node-ip>:30644/public_metrics` |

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

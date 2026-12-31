# Scaling the consumers (T01): why not now, and how it would work

> Drafted by Claude from T01's measurements, 31 Dec 2026. Ahmed decided: "revisit after the broker
> fix". This is that revisit. Rewrite the reasoning in your own words before an interview.

## The ticket asks
"Consumers scale out on a signal that actually reflects the backlog, and scale back in without
losing or duplicating anything."

## Measured: the consumers are not the bottleneck at this scale
| | rate |
|---|---|
| most the pipeline accepts (oha through the NodePort, all 202) | ~26,000 events/s |
| what the load generator achieved in the fills (sim → d2) | ~15,000 events/s |
| trigger reading a backlog (k8s full reprocess) | ~40,000–45,000 msgs/s |
| trigger reading a backlog (laptop, 480k messages in 7.2 s) | ~67,000 msgs/s |

The trigger has ~1.7× the capacity of the fastest thing that can feed it. In every T01 fill its
lag stayed small (thousands of messages, drained in seconds), because ingest, not the trigger,
limits the rate. Autoscaling it today would add pods that sit idle. So the decision for T01:
**explained, not built**. Build it when a measurement shows sustained trigger lag.

## The right signal (when it is needed)
- **Kafka consumer lag** (messages between the partition's end and the group's position), per
  partition, e.g. with KEDA's Kafka scaler. Lag *is* the backlog.
- **Not CPU.** The trigger can be waiting (on a slow checkpoint disk, on MinIO, paused by
  backpressure) with low CPU and a huge backlog, or busy with high CPU and no backlog at all
  (catching up fast). CPU measures effort, not work left.
- Scale in only when lag has been ~0 for a while (hysteresis), or pods flap.

## Why the trigger can't just get `replicas: 3` today
Each trigger pod keeps **one histogram, one dedupe bitmap and one checkpoint** on its own disk. Two
pods would split the partitions and each hold half a histogram (the lab experiment "Two triggers"
shows it). Worse, after a rebalance a pod would get partitions whose history lives in *another*
pod's checkpoint.

## How it would work
1. **Dedupe can be per partition, and still exact.** Ingest keys every event by
   `dataset/event_id`, and Kafka sends the same key to the same partition. So every copy of an
   event (retries, replays) lands in **the same partition**, and a dedupe bitmap per partition
   catches all duplicates. That's the property that makes splitting possible. (It breaks if the
   partition count changes: keys get re-mapped. Never resize the topic without a migration.)
2. **State per partition, not per pod.** The checkpoint becomes one file per partition (histogram
   of that partition, its seen ids, its offset, its pending lake rows), stored in MinIO instead of
   a pod's PVC. Whoever owns partition 2 after a rebalance loads `partition-2`'s checkpoint.
   `on_assign` loads, `on_revoke` saves; the existing order rules still hold (save before commit).
3. **Merge for readers.** The live histogram = the sum of the per-partition histograms (counts
   add). The API already sums per-file histograms; it would sum per-partition ones the same way.
4. **Upper bound:** at most as many active trigger pods as partitions (3). More partitions = more
   parallelism, decided when the topic is created.
5. **Proof it's right:** the same checks as today, plus: kill and scale pods during a fill, then
   ledger 0 lost, histogram == offline bin for bin, lake checks pass.

## What breaks at 100× first
At 100× the input rate, ingest and the single Redpanda broker give out first (T01: the client and
broker paths, then the broker's disk). The trigger's Python per-message parsing is next: that's
when the per-partition design above becomes necessary, and the partition count becomes the
ceiling on consumer parallelism.

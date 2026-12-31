# 13 · T00.5: the ledger, proof instead of a feeling

## Slowly, step by step

```mermaid
flowchart LR
    E["expected<br/>ids the run sent"]:::sim --> CMP{"compare<br/>id by id"}:::led
    K["in Kafka<br/>count per id<br/>(group ledger)"]:::kaf --> CMP
    T["counted<br/>trigger's seen list"]:::trg --> CMP
    CMP --> A["0 times in Kafka<br/>= lost BEFORE Kafka"]:::bad
    CMP --> B["2+ times<br/>= duplicated"]:::led
    CMP --> C["in Kafka, not counted<br/>= lost AFTER Kafka<br/>(or trigger behind)"]:::bad
    CMP --> D["counted once<br/>= made it"]:::ok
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

1. **Why totals aren't enough:** one lost event plus one duplicated event gives the same total as a perfect run. Only checking each event_id catches it.
2. **Book 1, expected:** the range of ids a run sent (for the full replay, 0 to 61,540,412).
3. **Book 2, in Kafka:** the ledger is its own reader of `raw-events`. From each message's key it takes the event_id and counts how many times it has seen it.
4. **Book 3, counted:** the trigger's seen list, fetched over HTTP.
5. **The comparison** sorts every id into one of four boxes: lost before Kafka, duplicated, lost after Kafka, or made it. Each box points to a different part of the pipeline.
6. **Settled:** while messages are still in flight, "not counted yet" looks like "lost". The report says SETTLED only when both readers have caught up.
7. **Testing the tester:** ingest can deliberately drop every 100th event and duplicate every 200th. The ledger must then report exactly 1,000 and 500 for 100,000 events. It did.

## What we built
`trigger/ledger.py`: a third consumer group, **ledger**, that counts how many times each event_id
is in Kafka (reading only the message **key** `dataset/event_id`), and reconciles that with the
trigger's seen list (`GET /seen`). `ledger.py report` answers, for any range of event_ids:
lost before Kafka · duplicated in Kafka · lost after Kafka · lost end to end. Ingest got two test
switches to inject known faults. Slides: lab → **T00.5 · ledger**; panel: **Ledger report**.

| book | source |
|---|---|
| expected | the range a run sent (`--start`, `--count`) |
| in Kafka (×N) | the ledger's own consumer group |
| counted | the trigger's seen list |

## Decisions
| decision | why |
|---|---|
| its own consumer group | reads independently; never slows ingest or the trigger |
| read the key, not the JSON | no parsing: cheap, can't become the bottleneck |
| one byte per event_id (61.5 MB) | exact count per id; simple (at 100× you'd need ranges or sharding) |
| deterministic faults (`event_id % N`) | the right answer is known in advance, so the test is exact |
| "settled" flag | a report is only final when ledger lag = trigger lag = 0 |
| reconcile in chunks of 4M ids | memory stays flat (16 MB); doing it all at once got the ledger OOM-killed (incident 001) |

## Try it
```bash
# Kubernetes (any node IP):
cd trigger && uv run ledger.py report --url http://<node-ip>:30093 --start 0 --count 61540413
# lab: "Ledger (T00.5)" panel → first event_id + how many → Run report
```


## Reading a report, line by line
Example: the full replay (`just ledger-k8s`).
```
  expected (event_ids sent)            61,540,413   ids 0 .. 61,540,412
  in Kafka (at least once)             61,540,413
  LOST before Kafka                             0
  ids duplicated in Kafka                 319,547   319,547 extra copies
  counted by the trigger               61,540,413
  LOST after Kafka (not counted)                0
  LOST end to end                               0
  duplicates in the histogram                   0   by construction: 319,547 removed by the trigger
  written to storage (lake rows)       24,067,843   159 committed files
  ids written twice                             0
  in storage, never counted                     0
  selected = in storage + pending      24,067,843   OK
  ledger lag 0 · trigger lag 0 · SETTLED: these numbers are final
```
| line | meaning | where it comes from | if it's not what you expect |
|---|---|---|---|
| expected | the event_ids you *say* were sent: the window `--start`/`--count` | your command | the ledger only knows what you tell it; a wrong window makes everything look lost |
| in Kafka (at least once) | ids with ≥ 1 copy in the topic | the ledger's own consumer group, reading message keys | |
| **LOST before Kafka** | expected − in Kafka: never stored | | the sender or ingest dropped them (a crash, a 503 not retried, a rollout). The examples tell you *when* (ids are in time order) |
| ids duplicated in Kafka | ids with ≥ 2 copies; "extra copies" counts the surplus | the same counts | harmless here (the trigger dedupes), but a big number means retries or a replay overlap |
| counted by the trigger | ids in the trigger's seen list | the trigger's `GET /seen` | |
| **LOST after Kafka** | in Kafka but not counted | in Kafka AND NOT seen | the trigger is behind (check "trigger lag"), or it lost state (a checkpoint bug) |
| **LOST end to end** | expected but not counted | | the number your SLO is about: completeness = 0 |
| duplicates in the histogram | always 0 by design | the seen list makes a second copy a no-op | if the histogram ≠ offline, this design is broken |
| written to storage | rows in the lake for ids in the window | catalog (committed files) + the `event_id` column of each | only selected pairs are stored, so this is ~39 % of counted |
| ids written twice | duplicate event_ids across lake files | | an orphan file that wasn't overwritten (step 13) |
| in storage, never counted | a lake row whose id the trigger never counted | lake ids NOT in seen | impossible unless something is badly broken |
| selected = in storage + pending | the trigger's selected count vs rows in files + rows waiting for the next file | the trigger's `/lake` | a mismatch = rows lost between the trigger and MinIO |
| lag / SETTLED | how far the ledger and trigger are behind the end of the topic | the consumer positions | **NOT settled = numbers still moving**: "lost after Kafka" may just be "not read yet". Wait, re-run |

## Local and Kubernetes
Same check, two ways. **Local** = `just lab` (processes on your laptop, Redpanda in Docker). **Kubernetes** = `just lab-k8s` (pods in k3d; from your laptop only NodePorts work: `<node-ip>` from `kubectl get nodes -o wide`). Ports: see page 00.

| what | local | Kubernetes |
|---|---|---|
| report (3 books) | `cd trigger && uv run ledger.py report --url http://localhost:8093 --start 0 --count 100000` | `... --url http://<node-ip>:30093 --start 0 --count 61540413` |
| report with storage (4 books) | needs MinIO + Postgres locally: `just lake-check` setup | `just ledger-k8s` |
| the T01 load copy | n/a | `uv run ledger.py report --url http://<node-ip>:31093 --start 30000000 --count ...` |
| ledger counters | `curl -s localhost:8093/stats` | `curl -s http://<node-ip>:30093/stats` |

## Break it: the self-test (local, on a scratch topic)
```bash
docker exec redpanda rpk topic create t005 -p 3
cd ingest && go run . -addr :8097 -topic t005 -fault-drop-every 100 -fault-dup-every 200   # terminal 1 (prints a WARNING)
cd trigger && uv run trigger.py --topic t005 --group t005-trig --checkpoint /tmp/t005-trig.npz --png /tmp/t005.png --addr 127.0.0.1:8098 --fresh   # terminal 2
cd trigger && uv run ledger.py serve --topic t005 --group t005-led --trigger http://localhost:8098 --checkpoint /tmp/t005-led.npz --addr 127.0.0.1:8099 --fresh   # terminal 3
(cd detector-sim && uv run sim.py --rate 0 --limit 100000 2>/dev/null) | drills/d2/bin/d2 -workers 16 -url http://localhost:8097/events
cd trigger && uv run ledger.py report --url http://localhost:8099 --start 0 --count 100000
# clean up: Ctrl-C the three terminals, then
docker exec redpanda rpk topic delete t005; docker exec redpanda rpk group delete t005-trig t005-led
```
**Expect exactly:** expected 100,000 · in Kafka 99,000 · **LOST before Kafka 1,000** (ids 0, 100,
200…) · **500 ids duplicated** (500 extra copies) · counted 99,000 · lost after Kafka 0 · the
trigger removed 500 duplicates · SETTLED. Change the switches (e.g. `-fault-drop-every 50`) and
predict the numbers before you run it.

| more ways to break it | expect |
|---|---|
| run a report while a sim run is still going | "NOT settled", numbers still moving |
| stop the trigger, send 10k new events, report that range | they show as "in Kafka but not counted" until the trigger runs again: lag looks like loss, which is why "settled" exists |
| report a range nobody sent (e.g. `--start 61000000 --count 1000` before a full replay) | all "lost before Kafka": the ledger only knows what you *say* was expected |

## Measured
Self-test: exactly 1,000 / 500 / 0, trigger removed exactly 500 · on the replay (23.4M ids): 129 lost
before Kafka = 135 unacknowledged by the sender − 6 stored anyway (reply lost); the missing ids sit at
00:38:30, the moment of an ingest rollout.

## Check
1. Give an example where totals match but data is wrong. How does the per-id ledger catch it?
2. Why must the faults be deterministic for the test to mean anything?

## Files
`trigger/ledger.py` · `ingest/main.go` (fault flags) · `deploy/tier0/ledger.yaml` · `design/slos.md`

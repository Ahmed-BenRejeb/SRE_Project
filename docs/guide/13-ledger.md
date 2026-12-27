# 13 · T00.5: the ledger, proof instead of a feeling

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
cd trigger && uv run ledger.py report --url http://172.28.0.5:30093 --start 0 --count 61540413
# lab: "Ledger (T00.5)" panel → first event_id + how many → Run report
```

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

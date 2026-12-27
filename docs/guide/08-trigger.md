# 08 · The trigger: the live histogram, exactly once

## What we built
`trigger/trigger.py` reads `raw-events` as consumer group **trigger**, keeps events with 2
opposite-charge muons, computes their mass with the **same `physics.py`** as the offline plot, and
adds them to a histogram in RAM. It serves `/stats`, `/histogram` (the lab's live plot),
`/plot.png`, `/metrics` and `/seen` (for the ledger). Slides: lab → **Step 8 · trigger**.

```
consume(5000 msgs) → parse → seen[event_id]? yes: duplicate, skip
                                             no:  mark seen → 2 opposite-charge muons? → mass → bin += 1
every 5 s:  histogram + seen list + offsets ──► ONE file (tmp → fsync → rename) ──► then commit offsets to Kafka
```

## Decisions
| decision | why | what goes wrong otherwise |
|---|---|---|
| histogram, seen list and offsets saved **together**, atomically | after a crash they describe the same moment, so re-reading from the saved offsets is exactly right | offset saved alone → events missing; histogram newer than offset → counted twice |
| the checkpoint file decides where to resume, not Kafka's committed offset | it's the only offset that matches the saved state | |
| commit to Kafka **after** the checkpoint | only for lag display; never ahead of saved state | |
| dedupe by `event_id` (a 61.5M-entry seen list, 61 MB) | replays and retries can't double-count | |
| bad messages counted and skipped | one bad message must not crash the consumer forever (a poison pill) | |
| refuse to start if the checkpoint is ahead of the topic | the topic was recreated; old state would be silently wrong | |
| constant muon mass (PDG) | the schema has no mass; costs ~1 event moving bin per 300k pairs vs the file's values | |

## Try it (`just lab`, Start Redpanda + ingest + trigger)
```bash
# run the sim from the lab (rate 2000, limit 50000), watch the live spectrum grow, then:
curl -s localhost:8092/stats
cd trigger && uv run compare.py          # stop the trigger first (or wait 5 s): "MATCH, 0 of 2999 bins differ"
```

## Break it
| do this | expect | see it |
|---|---|---|
| ☠ kill -9 the trigger mid-run, then Start | log: `restored checkpoint`, then **~45 s** before `assigned` (session timeout: the dead member never left); then catches up; compare still MATCH | trigger log, lab |
| Stop (SIGTERM) instead of kill -9, then Start | `assigned` immediately: the trigger sent **LeaveGroup** | trigger log |
| run the same sim range twice (start 0, limit 50000) | Kafka count doubles, trigger `duplicates` +50,000, histogram unchanged | lab: spectrum panel header |
| `echo 'hello, not json' \| docker exec -i redpanda rpk topic produce raw-events -k junk` | `bad` = 1, logged with partition@offset; the trigger keeps going | trigger log, `/stats` |
| stop the trigger, recreate the topic (`rpk topic delete raw-events && rpk topic create raw-events -p 3`), start it | refuses: "checkpoint … but the topic ends at …: run with --fresh" | trigger log |
| `cd trigger && uv run trigger.py --fresh` | deletes the checkpoint, rebuilds from offset 0 | log |

## Measured
200k → 0 of 2,999 bins differ · replay of 50k → duplicates 50,000, histogram unchanged · kill -9 →
re-read ~50k messages, 0 counted twice, still MATCH · reassignment after kill -9: ~43–45 s ·
consume rate ~56k messages/s · checkpoint ~15 ms locally.

## Check
1. Why must the histogram and the offsets be saved in the same file at the same instant?
2. After kill -9 the trigger re-reads ~50k messages, yet `duplicates` stays 0. Why?
3. Ctrl-C vs kill -9: which one causes the 45 s pause, and why? (Careful: Ctrl-C is SIGINT, polite.)

## Files
`trigger/trigger.py` · `trigger/compare.py` · `trigger/physics.py`

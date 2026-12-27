# 02 · The event message (schema v1)

## What we built
A written contract for one event on the wire: `docs/event-schema.md`. Every later component reads
or writes exactly this:

```json
{"v":1,"dataset":"cms2012bc_dimu","event_id":1234,"sent_at_ns":1798150000000000000,
 "muons":[{"pt":10.5,"eta":-0.4,"phi":-0.27,"charge":1},{"pt":16.3,"eta":0.35,"phi":2.54,"charge":-1}]}
```
About 215 bytes per event.

## Decisions (yours, in step 2)
| field | decision | why |
|---|---|---|
| `event_id` | the entry number in the ROOT file | **deterministic**: a replay gives the same id → duplicates can be detected (dedupe, ledger) |
| `muons` | a list, any length | events with 0 or 3 muons are valid data; the trigger does the physics selection |
| no `mass` | dropped | every muon has the same mass; the trigger uses the PDG value |
| `sent_at_ns` | wall-clock time at send | end-to-end latency (step 12); wall clock because it crosses processes |
| `v` | schema version | readers reject versions they don't know instead of guessing |
| floats | shortest float32 text (`10.5`, not `10.5000003`) | reads back to the exact same float32 → bit-identical physics |

Ingest **rejects**: unknown `v`, missing or wrongly typed fields, `event_id < 0`, charge not ±1,
`pt <= 0`, `|phi| > π`. It **accepts** unknown fields (a newer optional field) and any `eta`.

## Try it
```bash
cd detector-sim && uv run sim.py --rate 0 --limit 3      # three real events, one per line
```

## Break it (after step 4, with ingest running on :8090)
| do this | expect |
|---|---|
| `curl -s -w ' %{http_code}\n' -XPOST localhost:8090/events -d '{"v":2,"dataset":"t","event_id":1,"sent_at_ns":1,"muons":[]}'` | **400** unsupported schema version |
| same with `"event_id":-5` | **400** event_id must be >= 0 |
| same with `"muons":[{"pt":5,"eta":0,"phi":0,"charge":0}]` | **400** charge must be +1 or -1 |
| same with an extra field `"note":"hi"` | **202**: unknown fields are allowed |

## Check
1. Why is a deterministic `event_id` the foundation of dedupe and the ledger?
2. Why are unknown fields accepted but an unknown `v` rejected?

## Files
`docs/event-schema.md` · `ingest/event.go` (validation)

# 02 · The event message (schema v1)

## Slowly, step by step

```mermaid
flowchart LR
    R["ROOT row 1234<br/>(4 muon arrays)"]:::file --> M["JSON message<br/>v · dataset · event_id 1234<br/>sent_at_ns · muons[ ]"]:::sim
    M --> I["ingest<br/>checks every field"]:::ing
    M --> K["Kafka key<br/>cms2012bc_dimu/1234"]:::kaf
    M --> T["trigger<br/>reads muons,<br/>dedupes by event_id"]:::trg
    K --> L["ledger<br/>counts each event_id"]:::led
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

1. **Why write a contract at all?** Four programs in two languages read the same message. If they disagree on one field, data is silently wrong. A schema is the written agreement.
2. **`event_id` = the row number.** The same collision always gets the same id, even if you send it again tomorrow. That single choice makes duplicates detectable (step 8) and the ledger possible (T00.5).
3. **`muons` is a list.** Zero, two, five muons: all valid. Deciding which events are "interesting" is the trigger's job, not the message's.
4. **`sent_at_ns`** is the time the sim sent it. Later, the trigger subtracts it from "now" to measure how long the trip took (step 12).
5. **`v`** is the version. A reader that sees a version it doesn't know refuses it rather than guessing.
6. **Floats as shortest text** (`10.5`, not `10.50000003`): reading the text back gives exactly the same number the detector stored, so the physics stays bit-identical.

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


## Local and Kubernetes
Same check, two ways. **Local** = `just lab` (processes on your laptop, Redpanda in Docker). **Kubernetes** = `just lab-k8s` (pods in k3d; from your laptop only NodePorts work: `<node-ip>` from `kubectl get nodes -o wide`). Ports: see page 00.

| what | local | Kubernetes |
|---|---|---|
| see real events | `cd detector-sim && uv run sim.py --rate 0 --limit 3` | same (the sim always runs on your laptop) |
| see an event as stored in Kafka | `docker exec redpanda rpk topic consume raw-events -n 1` | `kubectl -n tier0 exec redpanda-0 -- rpk topic consume raw-events -n 1` |
| a bad event is refused | `curl -s -w ' %{http_code}\n' -XPOST localhost:8090/events -d '{"v":2}'` → 400 | same with `http://<node-ip>:30090/events` |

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

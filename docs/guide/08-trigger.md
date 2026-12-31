# 08 · The trigger: the live histogram, exactly once

## Slowly, step by step

```mermaid
sequenceDiagram
    autonumber
    participant R as Redpanda
    participant T as trigger (RAM)
    participant D as disk
    loop all the time
        R->>T: next batch (up to 5000 messages)
        T->>T: per event: seen before? skip. else mark seen
        T->>T: 2 muons, opposite charge? mass → bar + 1
    end
    rect rgb(255,244,214)
    Note over T,D: every 5 seconds: the checkpoint
    T->>D: write checkpoint.tmp (histogram + seen list + bookmarks)
    T->>D: fsync (really on disk)
    T->>D: rename over checkpoint.npz (atomic)
    T->>R: commit bookmarks (only for the lag display)
    end
```

```mermaid
flowchart LR
    K["💥 crash"]:::bad --> L["restart: load checkpoint<br/>(histogram + bookmarks<br/>from the SAME moment)"]:::trg
    L --> RR["re-read the events<br/>after the bookmarks"]:::kaf
    RR --> OK["each counted exactly once:<br/>they were not in the<br/>saved histogram"]:::ok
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

1. **Reading:** the trigger asks Redpanda for messages in batches and remembers, per partition, the next offset to read (its bookmarks).
2. **Dedupe:** it keeps a yes/no box for each of the 61.5M event_ids. Already "yes"? The event was counted before (a replay, a retry): skip it.
3. **Physics:** for new events with exactly 2 opposite-charge muons, compute the mass with the same code as step 1 and add 1 to its bar.
4. **The danger:** all of that lives in RAM. A crash erases it.
5. **The checkpoint:** every 5 s, the histogram, the seen list **and** the bookmarks are written into one file, at the same instant. Write a temporary file, force it onto the disk, then rename it in one step: you always have a complete file.
6. **After a crash:** load the file, continue from its bookmarks. A few events get read again, but the saved histogram didn't contain them yet, so each is counted exactly once.
7. **The 45 s pause:** after a kill -9, Redpanda waits for the dead trigger's session to expire before giving its partitions to the new one. A polite stop says goodbye and avoids it.
8. **The proof:** `compare.py` recomputes the offline histogram over the same event_ids and compares every bar: 0 differences.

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


## Local and Kubernetes
Same check, two ways. **Local** = `just lab` (processes on your laptop, Redpanda in Docker). **Kubernetes** = `just lab-k8s` (pods in k3d; from your laptop only NodePorts work: `<node-ip>` from `kubectl get nodes -o wide`). Ports: see page 00.

| what | local | Kubernetes |
|---|---|---|
| counters | `curl -s localhost:8092/stats` | `curl -s http://<node-ip>:30092/stats` |
| live histogram (JSON) | `curl -s localhost:8092/histogram` | `curl -s http://<node-ip>:30092/histogram` |
| live == offline, bin for bin | `cd trigger && uv run compare.py` (reads the local checkpoint) | `just compare-k8s` (copies the pod's checkpoint out first) |
| kill -9 | lab "☠ kill -9" on the trigger card | same button (it SIGKILLs the container via crictl), or `kubectl -n tier0 delete pod trigger-0` (that one is a SIGTERM) |
| logs | the lab's log panel | `kubectl -n tier0 logs trigger-0 -c trigger -f` |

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

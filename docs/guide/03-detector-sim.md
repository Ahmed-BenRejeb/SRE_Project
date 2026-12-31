# 03 · detector-sim: replaying collisions as a live stream

## Slowly, step by step

```mermaid
sequenceDiagram
    autonumber
    participant C as Clock (monotonic)
    participant S as detector-sim
    participant O as Pipe or ingest
    S->>C: t0 = now (first send)
    loop for event n = 0, 1, 2 ...
        S->>C: what time is it?
        alt earlier than t0 + n/rate
            S->>S: sleep until then
        else already late
            S->>S: send right away, remember the lag
        end
        S->>O: event n (sent_at_ns = wall clock now)
    end
    Note over S,O: if O is full or slow, the send blocks: backpressure
```

1. **The job:** turn a file into a stream that looks like a detector: events arriving one by one, at a steady rate.
2. **Reading:** the file is read in chunks; each event's JSON is built only when it's about to leave, so there's no long pause at the start.
3. **The schedule:** event number *n* should leave at exactly `t0 + n / rate`. Before sending, the sim checks the clock and sleeps until that moment.
4. **When it's late** (the computer was busy), it doesn't wait: it sends immediately and catches up. That keeps the *average* rate exact. Naive "sleep a bit after each send" drifts: asked for 10k/s, it gave 4,989/s.
5. **Two clocks:** the schedule uses the monotonic clock (never jumps). The timestamp inside the message uses the wall clock (comparable across programs).
6. **Backpressure:** if whoever receives is slower (a full pipe, a busy ingest), the send call blocks, so the sim automatically slows down instead of piling events up in memory.

## What we built
`detector-sim/sim.py` reads the ROOT file and emits one JSON event per line, **at a chosen rate**,
either to stdout (a pipe) or by HTTP POST to ingest (`--url`). Progress goes to stderr every second.

## How it works
1. Read the file in chunks (uproot), turn each event into JSON only when it's about to be sent
   (a generator), so there's no stall at startup.
2. **Deadline pacing**: event *n* is due at `t0 + n/rate` on the monotonic clock. Sleep until then;
   if late, send immediately (catch up) and report `max_lag`. Errors never accumulate.
3. Stamp `sent_at_ns` (wall clock) right when sending.

## Decisions
| decision | why | alternative and its problem |
|---|---|---|
| deadline pacing | exact average rate even with jitter | "sleep 1/rate after each send" drifts: measured 4,989/s when asked for 10k/s |
| monotonic clock for the schedule | immune to clock changes (NTP) | wall clock can jump backwards |
| `HttpSink`: one keep-alive connection, **no retries** | a failure is counted, never hidden | retries create duplicates (handled later by dedupe) |
| stdout block-buffered when unpaced, line-buffered when paced | throughput vs "visible the moment it's sent" | |

## Try it
```bash
cd detector-sim
uv run sim.py --rate 5 --limit 10                    # watch 5 events/s arrive
uv run sim.py --rate 0 --limit 200000 > /dev/null    # max speed: ~74k events/s (stderr shows the rate)
uv run sim.py --start 5000 --limit 3                 # event_ids 5000..5002, same output every time
```


## Local and Kubernetes
Same check, two ways. **Local** = `just lab` (processes on your laptop, Redpanda in Docker). **Kubernetes** = `just lab-k8s` (pods in k3d; from your laptop only NodePorts work: `<node-ip>` from `kubectl get nodes -o wide`). Ports: see page 00.

| what | local | Kubernetes |
|---|---|---|
| print events | `uv run sim.py --rate 5 --limit 10` | same: the sim runs on your laptop in both cases |
| send to ingest | `uv run sim.py --rate 2000 --limit 20000 --url http://localhost:8090/events` | `... --url http://<node-ip>:30090/events` (or `:31090` for the tier0-load copy) |
| replay a range | `--start 5000 --limit 3` | same; in k8s, re-sending ids already in the topic only adds duplicates (skipped by the trigger) |

## Break it
| do this | expect | see it |
|---|---|---|
| `uv run sim.py --rate 5000 \| (sleep 5; cat > /dev/null)` | the pipe's 64 KB buffer fills (~300 events), then the sim **blocks**: `max_lag` climbs | stderr: lag grows — this is **backpressure** |
| `uv run sim.py --rate 0 --limit 1000 --url http://localhost:9999/events` (nothing listening) | `failed=1000`, `accepted=0`: no retries, nothing hidden | stderr summary |
| run the same `--start 5000 --limit 3` twice and compare (ignoring `sent_at_ns`) | identical: the replay is deterministic | `diff` |

## Measured
~73,800 events/s unpaced to stdout · `--rate 5000` exact (lines counted = sent) · deadline pacing
exact at 10k/s and 500/s where naive pacing gave 4,989/s and 449/s.

## Check
1. What is backpressure, and where exactly does it come from when the sim writes to a pipe?
2. Why does the sim stamp `sent_at_ns` with the wall clock but schedule with the monotonic clock?

## Files
`detector-sim/sim.py`

# 05 · d2: a Go worker pool (the faster sender)

## Slowly, step by step

```mermaid
flowchart LR
    S["sim<br/>(stdout)"]:::sim -->|pipe| P["producer goroutine<br/>reads lines, copies each"]:::ing
    P -->|"send (blocks when full)"| Q[["jobs channel<br/>capacity 100"]]:::kaf
    Q --> W1["worker 1"]:::ing
    Q --> W2["worker 2"]:::ing
    Q --> W3["worker … N"]:::ing
    W1 -->|"HTTP POST,<br/>shared connection pool"| I["ingest"]:::ing
    W2 --> I
    W3 --> I
    W3 -.->|"atomic counters"| R["reporter<br/>prints every second"]:::trg
    W1 -.-> R
    W2 -.-> R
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

1. **The problem:** the Python sender waits for each answer before sending the next. One request at a time, so the speed is limited by the round trip.
2. **The idea:** keep many requests in flight. N workers each send, wait, send again: N times the throughput, until something else is the limit.
3. **The channel** is a queue between the reader and the workers, with room for 100 lines. When it's full, the reader waits: backpressure flows back to the sim.
4. **Copy each line:** the line reader reuses its buffer for the next line; without a copy, a worker might send a half-overwritten line (we measured 44% corrupted).
5. **Connection pool:** all workers share one HTTP client. Go keeps only 2 idle connections per host by default: with 16 workers, the rest are closed and reopened every time (thousands of sockets in TIME_WAIT, half the speed). We raised it to N.
6. **Finish cleanly:** a WaitGroup waits for every worker; a context stops everyone on Ctrl-C.
7. **The knee:** speed grows with workers until the laptop's 8 cores are busy (~16 workers); beyond that, more workers just queue.

## What we built
`drills/d2` reads events from stdin (piped from the sim) and POSTs them with **N goroutines in
parallel**. The Python sender does one request at a time; d2 keeps many in flight.

```
sim stdout ──pipe──► producer goroutine ──► jobs channel (cap 100) ──► N workers ──HTTP──► ingest
                                                                         └─ atomic counters, reporter every 1 s
```

## How it works
- **Channel** `jobs` = a thread-safe queue. Full → the producer blocks (backpressure up to the sim).
- **Workers** loop `select { case <-ctx.Done(): return; case line, ok := <-jobs: send }`.
- **WaitGroup**: `wg.Add(1)` before each `go`, `defer wg.Done()` inside, `wg.Wait()` at the end.
- **context** cancels everything on Ctrl-C or `-timeout`.
- One shared `http.Client` = one connection pool.

## Decisions
| decision | why | what goes wrong otherwise |
|---|---|---|
| bounded channel (100) | memory stays bounded; the sim slows down instead | unbounded queue = memory grows until OOM |
| copy each line before sending it to a worker | `bufio.Scanner` reuses its buffer | measured: 44,146 of 100,000 events corrupted (rejected) |
| `MaxIdleConnsPerHost = workers` | Go's default is **2**: extra connections are closed after each request | measured: 20.7k/s and 14,113 sockets in TIME_WAIT instead of 38.8k/s |

## Try it
```bash
cd drills/d2 && go build -o bin/d2 .
(cd ../../detector-sim && uv run sim.py --rate 0 --limit 200000 2>/dev/null) | ./bin/d2 -workers 16 -url http://localhost:8090/events
```
Try `-workers 1, 4, 16, 64` and note the `/s` in the `done:` line. In the lab: sender = "d2 worker pool".


## Local and Kubernetes
Same check, two ways. **Local** = `just lab` (processes on your laptop, Redpanda in Docker). **Kubernetes** = `just lab-k8s` (pods in k3d; from your laptop only NodePorts work: `<node-ip>` from `kubectl get nodes -o wide`). Ports: see page 00.

| what | local | Kubernetes |
|---|---|---|
| d2 → ingest | `... \| ./bin/d2 -workers 16 -url http://localhost:8090/events` | `... \| ./bin/d2 -workers 16 -url http://<node-ip>:30090/events` |
| with retries (T01) | add `-retries 30` | same; for load tests use the tier0-load copy: `http://<node-ip>:31090/events` |

## Break it
| do this | expect | see it |
|---|---|---|
| `go run -race . -racy` (with input piped in) | the race detector reports a DATA RACE on the plain counter; the final line shows lost increments | stderr |
| `-idle-per-host 2` with 16 workers, and during the run `ss -tan state time-wait \| wc -l` | throughput roughly halves; thousands of TIME_WAIT sockets | `done:` line, `ss` |
| `-timeout 1s` on a large input | `abandoned=` > 0: events read but never sent when the context was cancelled | `done:` line |

## Measured
1 → 2 → 4 → 8 → 16 workers: 9.9k → 19.1k → 31k → 37k → 38.8k/s, then flat (32: 31k, 64: 36.7k).
The knee: once the laptop's 8 cores are busy, more workers only lengthen the run queue (see the
lab's "Under the hood" model and Little's Law: throughput = concurrency / latency).

## Check
1. Why must `wg.Add(1)` happen before `go func()` and not inside it?
2. Why does throughput stop growing after ~8–16 workers on this laptop?

## Files
`drills/d2/main.go`

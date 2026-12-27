# 05 · d2: a Go worker pool (the faster sender)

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

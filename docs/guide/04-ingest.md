# 04 · ingest: the front door (Go HTTP service)

## Slowly, step by step

```mermaid
sequenceDiagram
    autonumber
    box rgb(219,234,254) your laptop
    participant S as sender (sim)
    end
    box rgb(255,232,217) ingest (Go)
    participant H as HTTP server
    participant G as goroutine for this request
    end
    S->>H: POST /events (one JSON event)
    H->>G: start a goroutine
    G->>G: read body (max 1 MiB)
    G->>G: JSON to Event (pointers: missing ≠ zero)
    G->>G: Validate()
    alt valid
        G->>G: accepted + 1 (atomic)
        G-->>S: 202 Accepted
    else invalid
        G->>G: rejected + 1 (atomic)
        G-->>S: 400 + the reason
    end
```

1. **What ingest is:** a small web server written in Go. Its only door is `POST /events`.
2. **One goroutine per request:** Go handles each request in its own lightweight thread. Hundreds can run at once cheaply.
3. **Read safely:** the body is read with a 1 MiB cap, so nobody can exhaust memory with a giant request.
4. **Parse with pointers:** each required field is a pointer. "Field missing" is then `nil`, different from "field equals 0" (event 0 is real).
5. **Validate:** version known? charges ±1? `pt` positive? If not: 400 with the reason. Physics choices are *not* made here.
6. **Count atomically:** many goroutines add to the same counters at the same moment; atomic counters make each `+1` indivisible. A plain `+1` would lose some.
7. **Answer:** 202 or 400. In step 7, a Kafka write is added between "valid" and "202".

## What we built
`ingest/` is a Go HTTP server. `POST /events` reads one event, validates it against schema v1, and
answers **202** (accepted) or **400** (invalid) or **413** (too large). `GET /stats` returns its
counters as JSON (the lab reads it). In step 4 it only counted; step 7 adds Kafka.

## How a request flows
1. Go's HTTP server runs each request in its own **goroutine** (a lightweight thread).
2. `io.ReadAll(http.MaxBytesReader(..., 1 MiB))` reads the body, capped at 1 MiB.
3. `json.Unmarshal` into `Event`, whose required fields are **pointers**, so "missing" (nil) can be
   told apart from a real zero (`event_id: 0` is valid).
4. `Validate()` checks shape and physical sanity; the answer goes back.

## Decisions
| decision | why |
|---|---|
| counters are `atomic.Int64` | many goroutines add at once; a plain `n++` loses increments (a data race) |
| pointers in `Event` | a plain `int64` is 0 both for `"event_id":0` and for a missing field |
| validation = shape only, no physics | dropping "uninteresting" events at ingest looks exactly like losing them; physics is the trigger's job |
| `ReadHeaderTimeout: 5s` | a client that never finishes its headers can't hold a goroutine forever |
| graceful shutdown on SIGTERM | finish in-flight requests, print an exact `final:` count |

## Try it
```bash
cd ingest && go run . -brokers ""          # count-only mode (no Kafka), listens on :8090
# in another terminal:
curl -s -w ' %{http_code}\n' -XPOST localhost:8090/events \
  -d '{"v":1,"dataset":"t","event_id":1,"sent_at_ns":1,"muons":[]}'
curl -s localhost:8090/stats
cd detector-sim && uv run sim.py --rate 2000 --limit 20000 --url http://localhost:8090/events
```
The sim's final `accepted=` must equal ingest's `accepted` in `/stats`.


## Local and Kubernetes
Same check, two ways. **Local** = `just lab` (processes on your laptop, Redpanda in Docker). **Kubernetes** = `just lab-k8s` (pods in k3d; from your laptop only NodePorts work: `<node-ip>` from `kubectl get nodes -o wide`). Ports: see page 00.

| what | local | Kubernetes |
|---|---|---|
| start ingest | `cd ingest && go run . -brokers ""` (count-only) or the lab's ingest panel | already running: `kubectl -n tier0 get pods -l app=ingest` |
| send one event | `curl -s -w ' %{http_code}\n' -XPOST localhost:8090/events -d '{"v":1,"dataset":"t","event_id":1,"sent_at_ns":1,"muons":[]}'` | same with `http://<node-ip>:30090/events` |
| counters | `curl -s localhost:8090/stats` | `curl -s http://<node-ip>:30090/stats` |
| logs | the terminal running `go run` | `kubectl -n tier0 logs deploy/ingest -f` |

## Break it
| do this | expect | see it |
|---|---|---|
| `oha -z 5s -c 16 -m POST -H 'Content-Type: application/json' -d '<an event>' http://localhost:8090/events` with the literal text `<an event>` | **100% 400s** at high speed: a load test that only measures errors (the trap you hit once) | oha's status-code table |
| `head -c 2000000 /dev/zero \| curl -s -w ' %{http_code}\n' -XPOST --data-binary @- localhost:8090/events` | **413**: body over 1 MiB | curl |
| send events, then `kill -9` the ingest process, then compare with the sim's count | ingest prints no `final:`; the lab marks the run "not exact" | lab runs table |
| in the lab: ☠ kill -9 vs Stop (SIGTERM) on ingest during a run | SIGTERM: exact final count; kill -9: only the last scrape is known | lab log |

## Measured
220,000 sent = 220,000 received · python sender 4,770/s (1 connection, synchronous) · oha:
1 connection 14.3k/s, 50 connections 76.7k/s (count-only).

## Check
1. Why would `accepted++` on a plain int be wrong here, and how would you prove it? (`go run -race`)
2. Why does ingest not drop events that have fewer than 2 muons?

## Files
`ingest/main.go` · `ingest/event.go` · `ingest/metrics.go` (step 12)

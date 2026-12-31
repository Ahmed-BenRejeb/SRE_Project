# 20 · T01: beam fill, overload, and refusing fast

## Slowly, step by step

```mermaid
flowchart LR
    subgraph B["BEFORE: unlimited waiting"]
      direction LR
      S1["sender<br/>no retries"]:::sim --> I1["ingest<br/>every request waits"]:::bad --> R1[("Redpanda<br/>stalls 2-5 s")]:::kaf
    end
    subgraph A["AFTER: refuse fast, retry later"]
      direction LR
      S2["sender<br/>buffer + retries<br/>full jitter"]:::sim -->|"≤ 256 inside"| I2["ingest<br/>256 slots"]:::ing --> R2[("Redpanda")]:::kaf
      I2 -->|"503 + Retry-After<br/>at once"| S2
    end
    classDef sim fill:#dbeafe,stroke:#257de0,stroke-width:2px,color:#0b2a55
    classDef ing fill:#ffe8d9,stroke:#f47230,stroke-width:2px,color:#5a2300
    classDef kaf fill:#d5f5ec,stroke:#00a383,stroke-width:2px,color:#00392c
    classDef bad fill:#fde2e2,stroke:#dc3c3d,stroke-width:2px,color:#5c0c0c
```

1. **The scenario.** An LHC fill isn't a steady stream: quiet, then a burst. The ticket: a burst at
   3× what ingest sustains, for 90 s, every 10 minutes, with 0 events lost.
2. **Measure capacity first.** One ingest pod sustained ~16k events/s inside the 50 ms latency SLO
   (512 connections, p99 49 ms). So the burst was 48k/s.
3. **Before: 95 % lost.** Ingest was OOM-killed 6 times, *before the burst even started*: a
   Redpanda stall made acks take 2–5 s, and ingest let every request wait. By **Little's law**
   (in flight = rate × time per request), 2,000/s × 2 s ≈ 4,000 requests waiting, each holding
   memory, until the kernel killed it. A slow dependency became a dead service.
4. **Fix, server side: load shedding.** At most 256 requests inside ingest. The next one gets
   `503` + `Retry-After` **immediately**: not stored, safe to retry. Memory is bounded by design.
5. **Fix, client side: retries with full jitter.** The sender retries 503s and timeouts after a
   random wait in [0, min(cap, base·2ⁿ)]. Random, so refused senders don't all come back at once.
6. **Where the overload goes now:** it waits at the sender (its buffer), like a detector's
   front-end buffer, instead of inside ingest. Shedding doesn't add capacity; it puts the queue
   where waiting is safe.
7. **The bottleneck hunt.** A 2nd ingest pod added nothing (and doubled latency); Redpanda on 2
   cores improved latency but not throughput; neither was saturated; `oha` showed the pipeline
   accepts 26k/s. The ~15k/s ceiling was the load generator. Measure saturation before scaling.

## What we built
- `detector-sim/sim.py --fill BASE,BURST,BURST_S,PERIOD_S`: the beam-fill pattern (deadline pacing
  with a time-varying rate).
- `ingest`: `-max-inflight` (a semaphore tried without waiting), `503` + `Retry-After`,
  `IdleTimeout`, metrics `ingest_shed_total` and `ingest_inflight_requests`, `GOMEMLIMIT=200MiB`
  in the manifest; `-max-inflight 256` in both namespaces.
- `drills/d2`: `-retries`, `-backoff-base`, `-backoff-cap`: full-jitter backoff honouring `Retry-After`.
- `deploy/load/`: namespace **tier0-load**, a kustomize overlay of tier0 (own topic, NodePorts
  31090/31092/31093, no lake), its own ArgoCD app, so load tests use fresh event_ids.
- Redpanda `--smp=2`.
- `drills/t01/fill.sh` (the experiment, same for before/after), `tools/promhist.py` (quantiles of
  one window from /metrics), `tools/t01_graph.py` (the graphs).
- `design/t01-consumer-scaling.md`; lab deck **T01 · beam fill**; incident **005**.

## Decisions
| decision | why | alternative (rejected) |
|---|---|---|
| refuse at once (503) instead of queueing | bounded memory; the client learns immediately to back off | a bigger queue: same OOM, later |
| semaphore with `select … default` | never blocks: a full ingest answers in microseconds | a blocking semaphore: requests wait (= the original bug) |
| limit 256, from the measured capacity curve | the knee: 14.4k/s at p99 38.5 ms; 1,024 kept memory safe but admitted requests queued ~0.4 s | a guess; or adaptive limits (better at scale, more complex) |
| `Retry-After: 1` | well-behaved clients wait at least that long; spreads the retry wave | no hint: clients retry instantly |
| full jitter in the sender | no synchronised retry waves (thundering herd) | fixed backoff: everyone retries together |
| retry only network errors, timeouts, 5xx | a 4xx is the event's fault; retrying it changes nothing | retry everything: poison events forever |
| a separate namespace for load tests | fresh ids; the proven full-replay state untouched | reuse tier0: every lost fill event hidden behind an existing copy |
| don't autoscale ingest | measured: a 2nd pod made latency worse, throughput unchanged | KEDA on CPU: scales the wrong tier on the wrong signal |
| consumers: explained, not built | the trigger has ~1.7× the capacity of anything feeding it (design/t01-consumer-scaling.md) | build partitioned triggers now: real work, no measured need yet |

## The mechanism underneath
- **Little's law** (L = λ·W): for any stable system, the average number inside equals arrival
  rate × time each spends inside. It's why a downstream slowdown *multiplies* the memory of the
  service in front of it, and why limiting L (the semaphore) bounds memory no matter how slow W gets.
- **Load shedding vs. backpressure.** Backpressure slows the producer (TCP windows, a paused
  consumer). Shedding refuses work explicitly. Across an HTTP boundary to independent clients,
  shedding with `Retry-After` is the backpressure signal.
- **Full jitter** (AWS Builders' Library, "Timeouts, retries, and backoff with jitter"): of the
  backoff variants, full jitter keeps total work and completion time low under contention.
  <https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/>
- **Overload handling** (Google SRE book, "Handling Overload", "Addressing Cascading Failures"):
  <https://sre.google/sre-book/handling-overload/> · <https://sre.google/sre-book/addressing-cascading-failures/>

## Try it
```bash
# one fill, 4-minute period, retries on (the "after"); ids must be fresh in tier0-load
START_A=0 START_B=30000000 D2_ARGS="-retries 30" drills/t01/fill.sh 1 240 90 24000 1000 2048 /tmp/t01
cd trigger && uv run ledger.py report --url http://<node-ip>:31093 --start 30000000 --count 2370000
curl -s http://<node-ip>:31090/stats          # accepted, shed, produce_failed
# Grafana: ingest goroutines / 503s; Prometheus: ingest_inflight_requests, ingest_shed_total
cd trigger && uv run ../tools/t01_graph.py --start <ISO time> --end <ISO time> --out /tmp/t01.png
```


## Local and Kubernetes
Same check, two ways. **Local** = `just lab` (processes on your laptop, Redpanda in Docker). **Kubernetes** = `just lab-k8s` (pods in k3d; from your laptop only NodePorts work: `<node-ip>` from `kubectl get nodes -o wide`). Ports: see page 00.

| what | local | Kubernetes |
|---|---|---|
| the real experiment | not available: needs the tier0-load copy (own topic, fresh ids, Prometheus) | `drills/t01/fill.sh ...` against `<node-ip>:31090` |
| a small demo of shedding + retries | `cd ingest && go run . -max-inflight 8`, then `uv run sim.py --fill 200,4000,10,30 --limit 20000 \| drills/d2/bin/d2 -workers 64 -retries 30 -url http://localhost:8090/events` and watch `shed` in `curl localhost:8090/stats` | the same `-retries` flags against `:31090` |
| ledger of a fill | n/a | `uv run ledger.py report --url http://<node-ip>:31093 --start <first id> --count <n>` |

## Break it
| do this | expect |
|---|---|
| run the fill with `D2_ARGS=""` (no retries) | the ledger shows losses: every 503 is a dropped event |
| `-max-inflight 0` (no limit) in deploy/load, then a fill | memory climbs with waiting requests; OOMKilled when Redpanda stalls |
| `-max-inflight 1024` | 0 lost, but accepted p99 ~0.4 s (Little's law) |
| scale ingest to 2 replicas during a fill | no more throughput, higher latency (measured) |
| d2 with `-backoff-base 1ms -backoff-cap 10ms` | a retry storm: many more 503s per accepted event |

## Measured
See incident 005 for every number. Before: 95 % lost (clean range: 4,386,585 of 4,620,000), 6 OOM
kills. After round 1: 0 lost, 0 restarts, p99 ~0.4 s. Round 2: p99 77 ms. Step tests with Redpanda
on 2 cores: p99 ~29 ms. Proof run: below.

### Proof run (6 fills, 90 s at 48k/s every 10 min)
![T01 after](../img/t01-after.png)

- **0 lost** over 32,040,000 events (ledger, settled), **0 failed** at the senders, **0 restarts**,
  ingest memory ≤ 97 Mi. Before: 95 % lost, 6 OOM kills.
- Accepted p99 per minute: median 80.8 ms, **41 of 67 minutes above the 50 ms SLO** (not met).
- Drain per fill (target ≤ 300 s, set before the run): 177, 197, 204, 209, 357, ~347 s. Accepted
  throughput fell fill after fill (14.7k → 8.2k/s mean): the open question for the next round.
- Verdict and next steps: incident 005, "Evidence".

## Check
1. Using Little's law, explain why ingest died at 2,000 events/s although it handles 16,000.
2. Why does a *smaller* in-flight limit make accepted requests faster but the fill take longer?
3. Why is "add a second ingest pod" wrong here, and how did we find out?
4. Why can dedupe stay exact if the trigger is split per partition?

## Files
`ingest/main.go` (`admit`) · `drills/d2/main.go` (`backoff`) · `detector-sim/sim.py` (`--fill`) ·
`deploy/load/` · `deploy/redpanda/statefulset.yaml` · `drills/t01/fill.sh` · `tools/promhist.py` ·
`tools/t01_graph.py` · `design/t01-consumer-scaling.md` · `incidents/005-beam-fill-overload.md`

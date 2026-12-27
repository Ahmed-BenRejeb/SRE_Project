# 09 · Containers: Dockerfiles and compose

## What we built
A Dockerfile for each service and `compose.yaml` that runs Redpanda, a one-shot `topics` job,
ingest, trigger, ledger (and the sim on demand) on one Docker network. `just lab-containers` makes
the lab drive the containers. Slides: lab → **Step 9 · containers**.

| image | how | size |
|---|---|---|
| ingest | multi-stage: compile in `golang:1.26`, ship only the static binary on `distroless/static:nonroot` | 20.6 MB |
| trigger (also runs the ledger) | `python:3.12-slim` + `uv sync --frozen` | ~570 MB |
| sim | `python:3.13-slim` + uv; the 2.2 GB ROOT file is **mounted**, not baked in | ~400 MB |

## Decisions
| decision | why |
|---|---|
| dependencies copied before code | Docker reuses unchanged layers: editing code rebuilds in seconds |
| `CGO_ENABLED=0` + distroless | no libc needed, no shell, no package manager: tiny, less to attack |
| exec-form `ENTRYPOINT ["/ingest"]` | the program is PID 1 and receives SIGTERM directly (graceful stop) |
| two advertised addresses for Redpanda | containers connect to `redpanda:9092`, your laptop to `localhost:19092` |
| trigger checkpoint on a bind mount | the container is disposable, the state is not |
| `topics` job before ingest/trigger | otherwise the first produce auto-creates the topic with 1 partition |

## Try it
```bash
docker compose up -d                          # redpanda → topics → ingest, trigger, ledger
docker compose ps -a
docker compose run --rm -T sim --rate 2000 --limit 20000 --url http://ingest:8090/events
curl -s localhost:8090/stats; curl -s localhost:8092/stats
docker compose logs -f trigger                # Ctrl-C to stop following
docker compose down                           # NOT -v: that deletes the Redpanda data
```

## Break it
| do this | expect | see it |
|---|---|---|
| `docker compose stop trigger && docker compose rm -f trigger && docker compose up -d trigger` | new container logs `restored checkpoint`: the state lived in the volume | `docker compose logs trigger` |
| in `compose.yaml` set the internal advertised address to `internal://localhost:9092`, `up -d redpanda`, restart the trigger | the trigger connects to the seed fine, then fails: the metadata sends it to *its own* localhost | trigger logs (connection refused) |
| change ingest's Dockerfile to shell form `ENTRYPOINT /ingest -addr :8090`, rebuild, `docker compose stop ingest` | stop takes ~15 s (the grace period), no `final:` line, exit 137: `sh` is PID 1 and doesn't forward SIGTERM | `docker compose ps -a`, logs |
| in the lab (`just lab-containers`) ☠ kill -9 ingest during a d2 run | Kafka ends with **more** events than the sender's 202 count: acked by Redpanda, reply lost with the process | runs table: "in Kafka" > "got 202" |
Undo edits with `git checkout compose.yaml ingest/Dockerfile`.

## Measured
Containerised 100k events: 100,000 = 100,000 = 100,000, compare MATCH · kill -9 of the ingest
container: sender got 202 for 18,677, Kafka held 18,689 (12 reply-lost).

## Check
1. What happens on `docker stop` if PID 1 is `sh` instead of your program?
2. Why does Redpanda need two advertised addresses?

## Files
`ingest/Dockerfile` · `trigger/Dockerfile` · `detector-sim/Dockerfile` · `compose.yaml`

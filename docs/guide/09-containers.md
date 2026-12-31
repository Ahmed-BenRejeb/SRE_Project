# 09 · Containers: Dockerfiles and compose

## Slowly, step by step

```mermaid
flowchart TB
    subgraph IMG["image tier0-trigger (read-only layers)"]
      direction TB
      L1["python 3.12 slim"]:::file --> L2["libraries (uv sync)"]:::sim --> L3["our code"]:::trg
    end
    IMG --> C1["container trigger<br/>PID 1: python trigger.py<br/>+ thin writable layer"]:::trg
    IMG --> C2["container ledger<br/>PID 1: python ledger.py"]:::led
    V[("volume trigger/state<br/>checkpoint survives")]:::ok --- C1
    subgraph NET["compose network: names resolve by DNS"]
      I2["ingest"]:::ing -->|"redpanda:9092"| R2[("redpanda")]:::kaf
      C1 -->|"redpanda:9092"| R2
    end
    LAP["your laptop"]:::file -->|"localhost:8090"| I2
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

1. **An image** is a packed recipe: an OS base, Python, the libraries and our code, stacked in layers. It never changes once built.
2. **A container** is that image running. It's a normal Linux process, but it sees its own files, its own network, and its own process numbers (our program is number 1).
3. **Layers are cached.** Rebuilding only redoes the layers whose inputs changed, which is why the code is copied last: a code edit rebuilds in seconds.
4. **Data must live outside.** A container's own files vanish when it's deleted. The trigger's checkpoint lives in a **volume** (a folder of your laptop mounted inside), so a brand-new container continues where the old one stopped.
5. **Containers find each other by name.** Compose gives them a private network with DNS: `redpanda` means the Redpanda container. Your laptop reaches them through published ports.
6. **The advertised-address trap.** Kafka clients ask "where is the leader?" and connect to the answer. Containers must be told `redpanda:9092`; told `localhost`, they'd connect to themselves.
7. **Stopping politely.** `docker stop` sends SIGTERM to process 1. If process 1 is our program, it saves and exits. If it were `sh`, the signal would never reach us.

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


## Local and Kubernetes
Same check, two ways. **Local** = `just lab` (processes on your laptop, Redpanda in Docker). **Kubernetes** = `just lab-k8s` (pods in k3d; from your laptop only NodePorts work: `<node-ip>` from `kubectl get nodes -o wide`). Ports: see page 00.

| docker compose (local containers) | Kubernetes equivalent |
|---|---|
| `docker compose up -d` | `git push` → ArgoCD syncs `deploy/` (or `kubectl apply -k deploy/tier0`) |
| `docker compose ps -a` | `kubectl -n tier0 get pods -o wide` |
| `docker compose logs -f trigger` | `kubectl -n tier0 logs trigger-0 -c trigger -f` |
| `docker compose stop trigger` | `kubectl -n tier0 scale sts/trigger --replicas=0` |
| `docker compose kill -s SIGKILL trigger` | lab "☠ kill -9" (crictl), not `kubectl delete pod` (SIGTERM first) |
| a named volume (`tier0-redpanda`) | a PersistentVolumeClaim (`data-redpanda-0`) |
| service name `redpanda:9092` on the compose network | Service DNS `redpanda.tier0.svc.cluster.local:9092` |
| `localhost:8090` (published port) | `<node-ip>:30090` (NodePort) |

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

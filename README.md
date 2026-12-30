# Tier-0: a miniature LHC data pipeline

A streaming pipeline that replays **61.5 million real CMS collisions** (CERN Open Data, 2012) through
Go, Redpanda (Kafka API) and Python on Kubernetes, and builds the dimuon mass spectrum **live**,
then proves the live result equals the offline analysis **bin for bin**. It is a learning project
built to break things on purpose and measure them: every claim below is a number I measured.

![Offline dimuon spectrum: J/ψ, ψ′, Υ, Z peaks](docs/img/dimuon_offline.png)

## The proof

| check | result |
|---|---|
| Offline analysis (uproot, step 1) | 61,540,413 events → **24,067,843** opposite-charge muon pairs |
| Live histogram (Kafka → trigger) vs offline, same event_ids | **0 of 2,999 bins differ** (300k–500k events, laptop and Kubernetes, also after `kill -9`) |
| Full 61.5M replay through the cluster (k3d, resumed over 3 sessions) | **61,540,413 of 61,540,413 events counted, 24,067,843 pairs, 0 of 2,999 bins differ** from offline. Ledger, settled: **0 lost end to end**, 319,547 duplicate copies in Kafka (replay overlap), all removed by the trigger. On the way: 129 + 26 events lost before Kafka (an ingest rollout; two Redpanda write stalls of ~1 s and ~6 s), found by the ledger by event_id and resent with `just replay-gaps` |
| Lake (steps 13–15): every selected pair as a Parquet row in MinIO, one catalog row per file in Postgres, served by a query API | **159 files, 24,067,843 rows = the offline count**; 8 checks (no gap, no event_id twice, files = checkpoint, files + pending = live histogram in every bin, catalog = objects, API = files): **all pass**, also after a laptop reboot. Crash between PUT and checkpoint: 0 duplicates. The bin-by-bin check caught a float32 rounding bug (187 bins) |
| Ledger self-test: ingest drops exactly 1 %, duplicates exactly 0.5 % of 100,000 events | ledger reports **exactly 1,000 lost before Kafka, 500 duplicated, 0 lost after Kafka**; the trigger removed exactly those 500 copies |

## Architecture

```mermaid
flowchart LR
  F[(CMS ROOT file<br/>61.5M events)] --> S[detector-sim<br/>Python, paced replay]
  S -- "HTTP POST /events" --> I[ingest<br/>Go: validate, produce,<br/>202 only after acks=all]
  I -- "key = dataset/event_id" --> R[(Redpanda<br/>topic raw-events<br/>3 partitions)]
  R -- "group trigger" --> T[trigger<br/>Python: dedupe by event_id,<br/>invariant mass → histogram,<br/>atomic checkpoint]
  R -- "group ledger" --> L[ledger<br/>per-event_id accounting:<br/>lost / duplicated per hop]
  T -. "GET /seen" .-> L
  I & T & L & R -. "/metrics" .-> P[Prometheus → Grafana]
```

Everything runs on a local **k3d** cluster (1 server + 3 agents), deployed by **ArgoCD** from this
repo (`deploy/`): Redpanda and the trigger as StatefulSets with their own volumes, ingest as a
Deployment, kube-prometheus-stack for monitoring.

## What I measured

| | result |
|---|---|
| Cost of durability (ingest, acks=all vs count-only, oha) | 1 connection: 13.4k → 2.0k req/s · 16 connections: 50.0k → 16.1k req/s (one Redpanda round trip per request, ~0.4 ms) |
| Go worker pool sender (d2) | 1 → 16 workers: 9.9k → 38.8k req/s; `MaxIdleConnsPerHost=2` (Go's default) halves it and leaves 14k sockets in TIME_WAIT |
| Laptop → cluster (NodePort, d2 × 16) | 9,971 events/s (13,188 locally): the extra network hops cost ~25 % |
| Trigger consume rate | ~56k messages/s on one core (4× what ingest can produce) |
| End-to-end latency (sim → trigger), full-speed replay | p50 **0.43 s** |
| Pod recovery | ingest pod deleted → new pod ready in **2.7 s**; trigger-0 deleted → same name, same node (its volume), resumed from checkpoint in 4.7 s |

## Failures I caused, and what they showed

| failure | what happened | lesson |
|---|---|---|
| Redpanda frozen 8 s (`docker pause`) mid-run | the sender (5 s timeout) counted 1 failure, but that event *was* stored: ingest kept waiting for the ack | layered timeouts: a client must wait longer than the server's worst case; "failed" ≠ "not stored" |
| `kill -9` of ingest mid-run (container and pod) | Kafka held 12 more events than the sender's 202 count | acked by Redpanda, reply lost with the process: at-least-once, so the trigger dedupes by event_id |
| `kill -9` of the trigger | re-read ~50k messages after restart, counted none twice; partitions reassigned only after the **45 s** session timeout | state + offsets checkpointed atomically together; SIGTERM → LeaveGroup is instant, SIGKILL waits for the timeout |
| `kubectl delete --force --grace-period=0` | still sent SIGTERM (no 45 s wait) | a force delete is not a crash; a real SIGKILL needs the container runtime (`crictl`) |
| ingest rolling update under ~10k events/s | **23 requests failed** | the "before" number for zero-error deploys (T08) |
| checkpoint `fsync` during heavy Redpanda writes | most checkpoints ~40 ms, 5 of 83 took > 2.5 s | tail latency from a shared disk (hypothesis, to verify) |

## Screenshots

**The lab** (`just lab-k8s`): start, stop and `kill -9` any component, live event flow, Kafka partitions
and consumer-group positions, pods per node, control-plane events, ledger report, and slide decks that
explain each step with the code behind it.

![Tier-0 lab in Kubernetes mode](docs/img/lab-k8s.png)

**Grafana** (deployed by ArgoCD): events/s at each hop, consumer lag, ingest latency, CPU and memory per pod, checkpoints, end-to-end latency.

![Tier-0 Grafana dashboard](docs/img/grafana-tier0.png)

## Run it

```bash
just up && just bootstrap          # k3d cluster + ArgoCD; ArgoCD then deploys everything in deploy/apps/
just push                          # build images, push to the cluster registry, set the tags (commit + push to deploy)
just lab-k8s                       # the lab on http://localhost:8800
just compare-k8s                   # live histogram vs offline, bin for bin
cd trigger && uv run ledger.py report --url http://<node-ip>:30093 --start 0 --count 100000
```
Without Kubernetes: `docker compose up -d` (step 9), or `just lab` to run everything as local processes.

## Project guide

[`docs/guide/`](docs/guide/00-overview.md): one page per step, with the decisions, the mechanism, commands to
try it, and commands to **break it** with what to expect. Also readable inside the lab ("Project guide" panel).

## Repository map

| path | what |
|---|---|
| `detector-sim/` | replays the ROOT file as v1 JSON events (schema: `docs/event-schema.md`) |
| `ingest/` | Go HTTP service: validation, Kafka producer (franz-go), Prometheus metrics, fault injection for tests |
| `trigger/` | consumer: dedupe, physics, histogram, checkpoint (`trigger.py`); `ledger.py`; `compare.py`; offline analysis |
| `deploy/` | ArgoCD apps, Kubernetes manifests, monitoring, Grafana dashboard |
| `tools/lab/` | the lab (Python standard library + one HTML page) |
| `design/` | SLOs, delivery guarantees, scale notes · `incidents/`: failure journals |
| `NOW.md`, `tickets/` | the build plan and the failure tickets that come next |

## Next

Incident journals for the failures above · T02 (50 scripted `kill -9`s, ledger shows 0 lost) ·
T08 zero-error deploys (from 23 failed requests to 0) · T07 node death · then MinIO/Parquet storage,
a Postgres catalog, a query API, and a cloud-burst reprocessing run on AWS.

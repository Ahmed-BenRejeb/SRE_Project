# 00 · Start here: the whole project on one page

Tier-0 replays **61.5 million real CMS collisions** through a small streaming pipeline and builds the
dimuon mass spectrum live, then proves the live result equals the offline analysis bin for bin.
Each page of this guide is one step: what was built, why, what happens underneath, how to run it,
and **how to break it on purpose** and what you should see.

```
ROOT file ──► detector-sim ──HTTP──► ingest (Go) ──acks=all──► Redpanda ──► trigger ──► live histogram
 61.5M CMS    paced replay   POST     validate,       key =       topic       dedupe,      (= offline
 collisions                           202 after ack   dataset/id  raw-events  mass, ckpt    plot, bin
                                                                  3 parts.        │         for bin)
                                                                      └──► ledger: every event_id, every hop
              Prometheus scrapes /metrics everywhere ──► Grafana
```

## Slowly, step by step: the life of one collision

```mermaid
flowchart LR
    F[("CMS ROOT file<br/>61.5M collisions")]:::file --> S["detector-sim<br/>reads one event,<br/>sends it on time"]:::sim
    S -->|"HTTP POST"| I["ingest<br/>checks it,<br/>stores it in Kafka"]:::ing
    I -->|"waits for the ack,<br/>then answers 202"| R[("Redpanda<br/>topic raw-events")]:::kaf
    R --> T["trigger<br/>2 muons, opposite charge?<br/>mass → histogram"]:::trg
    R --> L["ledger<br/>was every event<br/>stored and counted once?"]:::led
    T --> H["live plot =<br/>offline plot"]:::ok
    P["Prometheus + Grafana<br/>watch every step"]:::k8s -.-> I & T & L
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

1. **A collision happened in 2012.** CMS recorded it. It sits as one row (an "entry") in a big ROOT file on your disk.
2. **The detector-sim pretends to be the detector.** It reads that row, turns it into a small JSON message (step 2), and sends it at a chosen speed, like data coming out of a real detector.
3. **ingest is the front door.** It checks the message is well-formed, writes it into Redpanda, **waits until Redpanda confirms it is stored**, and only then answers "202, got it".
4. **Redpanda is a log.** It keeps every message in order, like pages in a notebook nobody erases. Several readers can read it at their own pace.
5. **The trigger is the physics reader.** For each event: exactly 2 muons? opposite charges? Then it computes their mass and adds 1 to the right bar of the histogram. It never counts the same event twice.
6. **The ledger is the accountant.** It checks, event by event, that nothing was lost or doubled anywhere.
7. **The proof:** the live histogram is compared with the one computed directly from the file (step 1). They must be identical, bar for bar.
8. **Around all of it**, Kubernetes runs the programs and restarts them when they die, ArgoCD keeps the cluster equal to what's in git, and Prometheus/Grafana measure everything.

## Three ways to run it (the lab shows which one under its title)

| mode | command | ingest / trigger / ledger run as | Redpanda |
|---|---|---|---|
| local processes | `just lab` | processes on your laptop | Docker container (via compose) |
| containers (step 9) | `just lab-containers` | Docker containers (compose.yaml) | same container |
| Kubernetes (steps 10–12) | `just lab-k8s` | pods on k3d, deployed by ArgoCD | StatefulSet pod |

Open the lab at <http://localhost:8800>. Only run one lab at a time.

## Addresses you'll use

```bash
kubectl --context k3d-dev get nodes -o wide        # node IPs (172.28.0.x); any node works for a NodePort
# NodePorts on any node IP:  ingest 30090 · trigger 30092 · ledger 30093 · Redpanda admin 30644
#                            Grafana 30300 · Prometheus 30900
```

## The safety rules (learned the hard way)

- **Never `just push` or roll ingest during a replay**: the sender doesn't retry, so in-flight
  requests are lost (we lost 23 that way; see step 12 and T00.5).
- `docker compose down -v` deletes the Redpanda volume (all data). Use `down` without `-v`.
- Manual changes in the cluster are reverted by ArgoCD within ~1 s, except replica counts. To change
  a field, commit and push it.
- Re-sending events is always safe: the trigger skips duplicate event_ids. `just replay-gaps`
  re-sends only what's missing.

## How to read each page

Every page has the same sections. **Try it** = commands that show the step working. **Break it** =
commands that cause a failure, with what to expect and where to look (lab panel, log, Grafana,
ledger). Do them, then answer the **Check** questions without looking.

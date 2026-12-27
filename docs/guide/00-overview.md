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

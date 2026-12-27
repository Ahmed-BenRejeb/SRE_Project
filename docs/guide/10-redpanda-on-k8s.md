# 10 · Redpanda on Kubernetes, through ArgoCD

## Slowly, step by step

```mermaid
flowchart LR
    G[("git: deploy/<br/>on GitHub")]:::file -->|"watched by"| A["ArgoCD"]:::k8s
    A -->|"applies"| API["Kubernetes API server"]:::k8s
    API --> SS["StatefulSet redpanda<br/>replicas: 1"]:::k8s
    SS --> P["pod redpanda-0"]:::kaf
    SS --> PVC[("PVC data-redpanda-0<br/>its own disk")]:::ok
    P --- PVC
    HS["headless Service redpanda<br/>DNS: redpanda-0.redpanda…"]:::k8s -.-> P
    CL["ingest / trigger"]:::ing -->|"seed redpanda:9092,<br/>then redpanda-0.redpanda…"| HS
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

1. **We stop starting things by hand.** In Kubernetes you write down what you want ("one Redpanda, with a disk") and the cluster makes it so, and keeps it so.
2. **GitOps:** that description lives in git. ArgoCD, running inside the cluster, compares git with reality and applies the difference. Deploying = committing.
3. **StatefulSet, not Deployment:** a broker needs a fixed name (`redpanda-0`) and its own disk that comes back with it. A StatefulSet gives both, and never runs two copies of `redpanda-0` at once.
4. **The PVC** is the disk claim. When `redpanda-0` is recreated, it gets the same disk back, with all the data.
5. **The headless Service** gives each pod a DNS name. Kafka clients must talk to the specific broker that leads a partition, so they need that name, not a load-balanced "any broker" address.
6. **Self-healing:** change something by hand and ArgoCD puts git's version back (we measured ~1 s), except the replica count, which we let the lab control.

## What we built
`deploy/redpanda/`: one Redpanda broker as a **StatefulSet** with a **headless Service**, and
`deploy/apps/redpanda.yaml`, an ArgoCD Application. ArgoCD (already installed by `just bootstrap`)
watches `main` on GitHub and applies `deploy/` to the cluster. Slides: lab → **Steps 10–11**.

## Why a StatefulSet (not a Deployment)
| a broker needs | the StatefulSet gives |
|---|---|
| a **stable name** to advertise | the pod is always `redpanda-0`, DNS `redpanda-0.redpanda.tier0.svc.cluster.local` |
| **its own disk** that follows it | `volumeClaimTemplates` → PVC `data-redpanda-0`, reattached to the next `redpanda-0` |
| **at most one** copy | a new `redpanda-0` never starts while the old one may still be running |

**Headless Service** (`clusterIP: None`): DNS returns the pod's own IP, because a Kafka client must
reach the specific broker that leads a partition, not "any" broker. Clients use `redpanda:9092`
only as a **seed**, then the advertised pod name.

## GitOps in one paragraph
The desired state is in git. ArgoCD compares git with the cluster and fixes differences:
`selfHeal` reverts manual edits (measured: ~1 s), `prune` deletes what git no longer has. We told
it to **ignore `/spec/replicas`**, so the lab (and later an autoscaler) can scale without a fight.
A deploy = a commit.

## Try it
```bash
kubectl --context k3d-dev -n tier0 get sts,pods,pvc,svc
kubectl -n tier0 exec redpanda-0 -- rpk topic describe raw-events -p
kubectl -n tier0 exec redpanda-0 -- rpk group describe trigger
just argocd-ui      # prints the admin password, then opens http://localhost:8080 (user admin)
```

## Break it
| do this | expect | see it |
|---|---|---|
| lab (`just lab-k8s`): click `redpanda-0` to delete it | same name comes back, same PVC, data intact; ingest answers 503 meanwhile | lab pod card, events (Killing, Scheduled, Started), Grafana 503s |
| ☠ kill -9 Redpanda (crictl) | the pod stays, container restarts in place: ↻ +1, exit 137 | lab pod card |
| `kubectl -n tier0 set image sts/redpanda redpanda=busybox` | reverted by ArgoCD within seconds (selfHeal) | `kubectl -n tier0 get sts redpanda -o wide`, ArgoCD UI |
| lab: statefulset/redpanda **−** to 0, wait, **+** to 1 | topic unavailable (503s), then back with all data | lab, Grafana |

## Check
1. Why a headless Service for Redpanda? What breaks with a normal (virtual IP) Service?
2. ArgoCD reverts an image change but not a replica change. What makes the difference?

## Files
`deploy/redpanda/statefulset.yaml` · `deploy/redpanda/services.yaml` · `deploy/apps/redpanda.yaml` · `deploy/root-app.yaml`

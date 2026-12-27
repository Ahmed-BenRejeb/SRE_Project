# 10 · Redpanda on Kubernetes, through ArgoCD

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

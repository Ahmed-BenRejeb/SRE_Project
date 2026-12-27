# 11 · ingest, trigger (and ledger) on Kubernetes

## What we built
`deploy/tier0/`: ingest as a **Deployment** (stateless), trigger and ledger as **StatefulSets**
(each with its own PVC for its checkpoint), NodePort Services so your laptop can reach them, and
`just push` to build images, tag them with the git commit and push them to the cluster's registry.
The sim stays on your laptop: a detector sits outside the computing centre.

## How a deploy works
`git commit` → `just push [ingest|trigger]` (builds, tags `<commit>`, pushes to `127.0.0.1:5005`,
writes the tag into `kustomization.yaml`) → commit that file → `git push` → ArgoCD applies it →
Kubernetes rolls the pods. Inside the cluster the same registry is `ctlptl-registry:5000`.

## What happens when a pod is created (lab: "Inside Kubernetes", control-plane events)
API server stores it → **scheduler** picks a node (enough requested CPU/memory; for a pod with a
local-path disk, the node where the disk is) → **kubelet** pulls the image, creates the network
(IP 10.42.x.y), runs the **init container** (waits for Redpanda, creates the topic: Kubernetes has
no `depends_on`), then the main container → **readiness probe** passes → added to the Service.

## Decisions
| decision | why |
|---|---|
| no liveness probe on ingest | a liveness check that depends on Redpanda would restart every ingest pod whenever Redpanda hiccups |
| memory limits | above them the kernel OOM-kills the container (exit 137, OOMKilled): see incident 001 |
| image tag = git commit, never `latest` | the tag in git *is* the deploy; rollback = `git revert` |
| trigger `replicas: 1` | two triggers would split the partitions and keep two half-histograms |

## Try it
```bash
just lab-k8s
kubectl -n tier0 get pods -o wide                      # which node runs what
curl -s http://172.28.0.5:30090/stats                  # ingest through its NodePort (any node IP)
(cd detector-sim && uv run sim.py --rate 0 --limit 100000 2>/dev/null) | drills/d2/bin/d2 -workers 16 -url http://172.28.0.5:30090/events
just compare-k8s                                       # copies the trigger's checkpoint out, compares
```

## Break it (watch the lab's pod cards and event list)
| do this | expect |
|---|---|
| click the ingest pod (delete) | a **new name**, any node, ready in ~2.7 s (ReplicaSet controller) |
| click `trigger-0` (delete) | **same name, same node** (its disk lives there), resumes from checkpoint, partitions back immediately (SIGTERM was sent) |
| ☠ kill -9 the trigger | same pod, ↻ +1, exit 137, ~45 s before consuming (no LeaveGroup) |
| ☠ kill -9 ingest 4 times, ~5 s apart | **CrashLoopBackOff**: the restart delay grows 10 s, 20 s, 40 s… |
| statefulset/trigger **+** (2 replicas) | `trigger-1` gets its own new PVC and some partitions; each pod's `/stats` has part of the events. Scale back: `state-trigger-1` is **not deleted** (stale state if you scale up later) |
| `docker stop k3d-dev-agent-1` (the node with trigger-0), later `docker start k3d-dev-agent-1` | node NotReady after ~40 s; trigger-0 is **stuck**: its disk is on that node and a StatefulSet never runs two copies (T07 preview) |
| commit `limits: {memory: 100Mi}` for the trigger, push | OOMKilled, exit 137, CrashLoopBackOff. Revert with `git revert` |
| `kubectl -n tier0 delete pod -l app=ingest --force --grace-period=0` | not a crash: the kubelet still sends SIGTERM (no 45 s effect on consumers) |

## Measured
250k events laptop → cluster: sender = ingest = Kafka = trigger, compare MATCH · d2 × 16 through
the NodePort 9,971/s (13,188 locally) · ingest pod delete → ready 2.7 s · trigger-0 delete → 4.7 s.

## Check
1. Deleting the ingest pod vs killing its container: who repairs each, and what's different afterwards?
2. Why can't trigger-0 move to another node when its node dies?

## Files
`deploy/tier0/*.yaml` · `deploy/apps/tier0.yaml` · `justfile` (`push`) · `tools/lab/lab.py` (`cri_kill`)

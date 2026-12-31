# 11 · ingest, trigger (and ledger) on Kubernetes

## Slowly, step by step

```mermaid
sequenceDiagram
    autonumber
    participant A as ArgoCD
    participant API as API server
    participant SC as scheduler
    participant K as kubelet (on the node)
    participant P as pod trigger-0
    A->>API: apply StatefulSet trigger
    API->>SC: a pod with no node yet
    SC->>API: put it on k3d-dev-agent-1 (where its disk is)
    API->>K: run trigger-0 here
    K->>K: pull image, create network (10.42.x.y)
    K->>P: init container: wait for Redpanda, create topic
    K->>P: start trigger
    P-->>K: readiness probe OK
    K->>API: ready → added to Service trigger
```

```mermaid
flowchart LR
    D["delete the pod"]:::bad --> RC["controller makes<br/>a replacement pod"]:::k8s
    X["container crashes<br/>(kill -9, OOM)"]:::bad --> KL["kubelet restarts it<br/>in the same pod<br/>↻ +1, exit 137"]:::k8s
    X2["keeps crashing"]:::bad --> BO["CrashLoopBackOff<br/>wait 10 s, 20 s, 40 s…"]:::k8s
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

1. **Three programs, two kinds of objects.** ingest has no state: a **Deployment** (any copy is as good as another). trigger and ledger have checkpoints: **StatefulSets** with their own disks.
2. **Images go through a registry.** `just push` builds them, tags them with the git commit, and pushes them where the cluster can pull them. Committing the new tag is the deploy.
3. **What happens when a pod starts:** the scheduler picks a node, the kubelet on that node downloads the image, gives the pod an IP, runs the init container, then the program; once the readiness check passes, the pod receives traffic.
4. **No `depends_on`:** the init container simply waits until Redpanda answers and creates the topic. Kubernetes starts everything at once; each piece must cope.
5. **Repair, three ways:** a deleted pod is replaced by its controller (new name for ingest, same name for trigger-0); a crashed container is restarted in place by the kubelet; repeated crashes get growing delays.
6. **Disks pin pods:** trigger-0's disk is a folder on one node, so it always comes back on that node, and is stuck if that node dies (T07).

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
**Finding `<node-ip>`:** any node's address works for a NodePort: `kubectl get nodes -o wide`. They can change after a reboot (Docker hands the k3d nodes new addresses); the lab and the `just` recipes look it up each time.

```bash
just lab-k8s
kubectl -n tier0 get pods -o wide                      # which node runs what
curl -s http://<node-ip>:30090/stats                  # ingest through its NodePort (any node IP)
(cd detector-sim && uv run sim.py --rate 0 --limit 100000 2>/dev/null) | drills/d2/bin/d2 -workers 16 -url http://<node-ip>:30090/events
just compare-k8s                                       # copies the trigger's checkpoint out, compares
```


## Local and Kubernetes
Same check, two ways. **Local** = `just lab` (processes on your laptop, Redpanda in Docker). **Kubernetes** = `just lab-k8s` (pods in k3d; from your laptop only NodePorts work: `<node-ip>` from `kubectl get nodes -o wide`). Ports: see page 00.

| what | local | Kubernetes |
|---|---|---|
| where things run | processes on your laptop (`just lab`) | pods on 4 nodes: `kubectl -n tier0 get pods -o wide` |
| ingest counters | `curl -s localhost:8090/stats` | `curl -s http://<node-ip>:30090/stats` |
| send 100k events | `... \| drills/d2/bin/d2 -workers 16 -url http://localhost:8090/events` | `... -url http://<node-ip>:30090/events` |
| live == offline | `cd trigger && uv run compare.py` | `just compare-k8s` |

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

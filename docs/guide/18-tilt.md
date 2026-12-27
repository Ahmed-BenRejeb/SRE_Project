# 18 · Step 16: Tilt, seconds from "save" to "running in the cluster"

## Slowly, step by step

```mermaid
flowchart LR
    subgraph G["GitOps loop (tier0): minutes"]
      direction LR
      B["docker build"]:::k8s --> P["push"]:::k8s --> TG["tag in git<br/>commit + push"]:::k8s --> A["ArgoCD<br/>sync ≤ 3 min"]:::k8s --> R["rolling<br/>update"]:::k8s
    end
    subgraph T["Tilt loop (tier0-dev): seconds"]
      direction LR
      S["save a .py file"]:::trg --> SY["sync the file<br/>into the container"]:::trg --> RS["restart<br/>the process"]:::trg
    end
    classDef k8s fill:#e9e3ff,stroke:#6a4ce2,stroke-width:2px,color:#24135c
    classDef trg fill:#dcf5dc,stroke:#008a17,stroke-width:2px,color:#063d0c
```

1. **The problem:** since step 11, every change to the cluster goes through git. That's right for
   the real pipeline (reviewed, versioned, reproducible), and painful while you're experimenting:
   minutes per try and a commit per typo.
2. **Tilt watches your files.** When you save `trigger/api.py`, it doesn't build an image: it
   copies that one file into the running container (`live_update` → `sync`) and restarts the
   process inside it.
3. **A dependency change** (`pyproject.toml`, `uv.lock`, the Dockerfile) can't be synced: Tilt
   falls back to a full image build. **Go** (ingest) always rebuilds: it's a compiled binary.
4. **Where it runs:** a dev copy in namespace **tier0-dev** (`deploy/dev/`), which no ArgoCD app
   watches. ArgoCD's selfHeal never undoes Tilt, and Tilt never touches tier0.
5. **What it shares:** the heavy infrastructure (Redpanda, MinIO, the catalog, Redis), each with
   its own names, so dev data can't mix with real data.

```mermaid
flowchart TB
    subgraph P["namespace tier0 (ArgoCD)"]
      T0["trigger · api · ingest"]:::trg
    end
    subgraph D["namespace tier0-dev (Tilt)"]
      T1["trigger-dev · api-dev · ingest-dev"]:::dev
    end
    T0 -->|"raw-events · dimuons/ · lake_files · h1:lake_files:…"| SH[("shared: Redpanda · MinIO<br/>catalog (CNPG) · Redis")]:::kaf
    T1 -->|"raw-events-dev · dev-dimuons/ · lake_files_dev · h1:lake_files_dev:…"| SH
    classDef trg fill:#dcf5dc,stroke:#008a17,stroke-width:2px,color:#063d0c
    classDef dev fill:#fff4d6,stroke:#c98a00,stroke-width:2px,color:#3d2a00
    classDef kaf fill:#d5f5ec,stroke:#00a383,stroke-width:2px,color:#00392c
```

## What we built
- `Tiltfile`: builds `tier0-trigger-dev` and `tier0-api-dev` (same `trigger/` folder, different
  entrypoints) with live_update, `tier0-ingest-dev` with a normal build; port forwards
  18090/18092/18094; buttons **send-20k-events**, **lake-check-dev**, **api-query-dev**; copies
  the two Secrets into tier0-dev.
- `deploy/dev/dev.yaml`: namespace, ingest-dev (creates topic `raw-events-dev`), trigger-dev
  (StatefulSet, own PVC, prefix `dev-dimuons`, table `lake_files_dev`), api-dev.
- Code: the catalog **table** and the S3 **prefix** are now settings (`--catalog-table` /
  `CATALOG_TABLE`, `--s3-prefix` / `S3_PREFIX`) in trigger, api and lake_check; the API's Redis keys
  include the table name.
- `just dev` / `just dev-down` / `just dev-reset` / `just lake-check-dev`. Tilt 0.38.0 in `~/.local/bin`.
- Lab: deck **Step 16 · Tilt**, two experiments.

## Decisions
| decision | why | alternative (rejected) |
|---|---|---|
| own namespace, shared infra (your choice) | never fights ArgoCD, never touches the proven data; no second Redpanda (1 GB) | pause ArgoCD and let Tilt replace the real pods: simpler, but a dev bug writes into the real lake |
| separate names everywhere (topic, group, prefix, table, Redis key) | the shared systems can't mix dev and prod data | one shared lake: a dev run would add rows the checks then count |
| `deploy/dev/` outside `deploy/apps/` | ArgoCD only follows apps; no app → no reconcile | an ArgoCD app with auto-sync off: still shows OutOfSync noise |
| copy Secrets in the Tiltfile | a pod can only mount Secrets from its own namespace | put credentials in dev.yaml: a second copy of a secret in git |
| `allow_k8s_contexts('k3d-dev')` | Tilt refuses any other cluster: no "oops, I deployed to the real one" | none: Tilt's default already refuses non-local clusters, this makes it explicit |
| restart_process extension | containerd (k3d) can't restart a container in place the way Docker can; the wrapper restarts the process inside it | `restart_container()`: Docker-only |
| port forwards, not NodePorts | the dev copy is only for you, on localhost; NodePorts 30090… stay the real ones | NodePorts: more ports open on every node |
| small dev files (`--lake-rows 20000 --lake-age 15`) | dev runs send ~20k events: you want to see files within seconds | prod defaults: one file per 100k rows, you'd wait |

## The mechanism underneath
- **live_update** copies changed files with the Kubernetes API (an exec into the container,
  like `kubectl cp`), then runs the update steps. No registry round trip, no new pod: the pod's
  IP, its PVC and its consumer-group membership barely notice.
  Docs: <https://docs.tilt.dev/live_update_reference.html>.
- **The restart is abrupt.** Measured: after an edit, trigger-dev's log shows "restored
  checkpoint" with no "stopping: final checkpoint" before it. Every Tilt restart behaves like a
  kill -9. It's harmless because of step 8: the checkpoint + Kafka offsets make a restart cost at
  most a few seconds of re-reading, and the seen list drops the re-read events.
- **Registry discovery (KEP-1755).** The cluster publishes `kube-public/local-registry-hosting`:
  push to `127.0.0.1:5005`, pull as `ctlptl-registry:5000`. Tilt reads it and rewrites the image
  names in the YAML to what it pushed. Docs: <https://docs.tilt.dev/choosing_clusters.html>.

## Try it
```bash
just dev                          # then open http://localhost:10350
# click send-20k-events, wait ~20 s, click lake-check-dev  → 8 checks, MATCH
# edit trigger/api.py: change the /healthz answer, save, then:
curl localhost:18094/healthz      # the new answer in ~3 s
just dev-down                     # stop; `just dev-reset` also empties the dev lake and topic
```

## Break it
| do this | expect |
|---|---|
| save a syntax error in `api.py` | api-dev goes red in the Tilt UI with the Python traceback; fix it and save: green again, no rebuild |
| add a package to `trigger/pyproject.toml` | "fall back to full build": an image build instead of a sync |
| point `CATALOG_TABLE` of trigger-dev at `lake_files` (in dev.yaml) | the dev trigger writes rows into the **real** catalog: `just lake-check-k8s` fails ⑤/⑦. That's why the names exist. Put it back |
| `kubectl -n tier0 edit deploy api` while Tilt runs | ArgoCD reverts it (tier0 is ArgoCD's); `kubectl -n tier0-dev edit deploy api-dev`: nobody reverts it (but Tilt re-applies on its next update) |
| `just dev` with your kube context set to another cluster | Tilt refuses to start (allow_k8s_contexts) |

## Measured (27 Dec 2026)
- First `tilt up`: ~220 s until all three dev services were ready (3 images built from scratch).
- Edit `api.py` → new code answering: **2.6 s**. Edit `trigger.py` → trigger-dev restarted from its
  checkpoint: **~10 s** (most of it importing numpy, pyarrow, matplotlib).
- 20,000 events through the dev copy → 7,919 pairs, 2 files; `lake-check-dev`: 8/8, MATCH, while
  the real lake was being rebuilt next to it.

## Check
1. Why can't the dev copy simply run in `tier0` next to the real pods? Name two different things
   that would go wrong.
2. A live update restarts the trigger without SIGTERM. Walk through what's lost and why the
   histogram is still exactly right afterwards.
3. When is the GitOps loop the right one even for a one-line change?

## Files
`Tiltfile` · `deploy/dev/dev.yaml` · `trigger/catalog.py` (table setting) · `trigger/api.py` /
`trigger/trigger.py` / `trigger/lake_check.py` (`--s3-prefix`, `--catalog-table`) · `justfile` (dev*)

# Memory budget

Target: whole cluster ≤ ~11 GB on a 16 GB laptop.
Measured with `docker stats --no-stream` (MEM USAGE column) and `free -h`.

## Host baseline (no cluster)

| Date | `free -h` used | available | What else was running |
|---|---|---|---|
| | | | |

Why the baseline moves between measurements:

>

## Idle cluster (k3d: 1 server + 3 agents, Traefik + ServiceLB disabled)

| Container | MiB |
|---|---|
| k3d-dev-server-0 | 32.25MiB|
| k3d-dev-agent-0 | 110.4MiB|
| k3d-dev-agent-1 |155.6MiB |
| k3d-dev-agent-2 | 182|
| k3d-dev-serverlb | 534.2|
| ctlptl-registry |15.48 |
| **Total** | |

Idle CPU per agent: ___ %. What is using it (checked with k9s / `kubectl top`):

>

## What `docker stats` does and doesn't count

>

## Components (add one row after each install, T00 step 3)

| Component | Chart + version | MiB after install | Key values that cut memory | Running total |
|---|---|---|---|---|
| ArgoCD | | | | |
| Redpanda | | | | |
| MinIO | | | | |
| CNPG + Postgres | | | | |
| kube-prometheus-stack | | | | |

## Headroom

Remaining vs the ~11 GB target: ___
What I'd cut first if over budget:

>

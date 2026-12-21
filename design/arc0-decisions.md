# Arc 0 decisions log

Short entries, written when the decision is made. Feeds `arc0-architecture.md` at the end of T00.
Format: decision · why · alternative rejected · what would make me change it.

## Cluster

- Topology (1 server + 3 agents):
- Traefik / ServiceLB disabled:
- `down` keeps the registry:
- State across `just down && just up` (what survives, what's wiped, why):

## GitOps

- ArgoCD bootstrap (how, what it contains):
- Repo credentials (where the key lives, why):
- App-of-apps layout:

## ingest (from drill D1)

### Validation rules
| Rule | Why | What it protects against |
|---|---|---|
| | | |

Not checked (yet), suspected gaps:

### Status codes
| Code | When | What it promises the client |
|---|---|---|
| 202 | | |
| 400 | | |
| 405 | | |
| 413 | | |

When is 202 honest once Redpanda is involved?

>

### Body limit
- Value + why:
- What happens without it:

### Unknown fields (`DisallowUnknownFields`)
-

### Graceful shutdown
- Shutdown timeout vs `terminationGracePeriodSeconds`:
- What happens to requests arriving after SIGTERM (measured):

## Measurements

### EMFILE under load (oha)
- Command:
- `-c 1` result:
- `-c 50000` result:
- Cause:
- How confirmed (`ulimit -n`, `/proc/<pid>/limits`):
- Which process hit it:

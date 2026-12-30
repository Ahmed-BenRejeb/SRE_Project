# 16 · Step 14: the catalog, a Postgres table that decides which files are real

## Slowly, step by step

```mermaid
flowchart LR
    T["trigger<br/>flush part-N"]:::trg -->|"① PUT"| M[("MinIO<br/>part-N.parquet")]:::lake
    T -->|"② UPSERT row N<br/>(the commit)"| PG[("catalog<br/>lake_files")]:::cat
    T -->|"③ checkpoint<br/>seq = N+1"| C[("checkpoint.npz")]:::file
    R["reader<br/>(step 15 API)"]:::ing -->|"which files?"| PG
    R -->|"read only those"| M
    classDef trg fill:#dcf5dc,stroke:#008a17,stroke-width:2px,color:#063d0c
    classDef lake fill:#fbe0ec,stroke:#b8326f,stroke-width:2px,color:#4d0f2b
    classDef cat fill:#dde9f6,stroke:#2f6fb0,stroke-width:2px,color:#0d2a4a
    classDef file fill:#e6e9f1,stroke:#5b6b8c,stroke-width:2px,color:#1d2433
    classDef ing fill:#ffe8d9,stroke:#f47230,stroke-width:2px,color:#5a2300
```

1. **The problem step 13 left:** a reader that lists the bucket sees *every* file, including an
   orphan (a file PUT just before a crash, whose checkpoint never happened). It can't tell
   the two apart.
2. **The fix:** a small table, `lake_files`, with one row per file: its seq, key, row count, size,
   min/max event_id, min/max mass, and the Kafka offsets it came from.
3. **The rule:** a file exists for readers **only if its row is committed**. Readers ask the
   catalog, never the bucket listing.
4. **Each flush now has three steps:** ① PUT the file → ② UPSERT its row (the transaction
   COMMIT is the moment the file becomes real) → ③ checkpoint.
5. **Crash after ①:** file, no row. Invisible. The restart overwrites it.
6. **Crash after ②:** file and row exist, but the checkpoint still says N. The restart writes
   file N again and UPSERTs row N again: `writes` goes to 2. Same name, same primary key, so
   still no duplicate.
7. **Postgres down at ②:** the commit fails, the file is left as an orphan, the rows stay
   pending, and the next flush retries both steps.
8. **In Kubernetes** the database is a **CloudNativePG** cluster: a primary and a streaming
   replica on different nodes, managed by an operator that can promote the replica.

```mermaid
flowchart TB
    CL["Cluster 'catalog'<br/>instances: 2"]:::k8s --> OP{{"CNPG operator<br/>reconcile loop"}}:::k8s
    OP --> P1[("catalog-1<br/>PRIMARY<br/>own PVC")]:::cat
    OP --> P2[("catalog-2<br/>replica<br/>own PVC")]:::cat
    P1 -->|"WAL stream<br/>(async)"| P2
    RW["Service catalog-rw"]:::trg --> P1
    RO["Service catalog-ro"]:::ing --> P2
    S["Secret catalog-app<br/>user · password · uri"]:::file -.-> TR["trigger<br/>CATALOG_DSN"]:::trg
    TR --> RW
    classDef k8s fill:#e9e3ff,stroke:#6a4ce2,stroke-width:2px,color:#24135c
    classDef cat fill:#dde9f6,stroke:#2f6fb0,stroke-width:2px,color:#0d2a4a
    classDef trg fill:#dcf5dc,stroke:#008a17,stroke-width:2px,color:#063d0c
    classDef ing fill:#ffe8d9,stroke:#f47230,stroke-width:2px,color:#5a2300
    classDef file fill:#e6e9f1,stroke:#5b6b8c,stroke-width:2px,color:#1d2433
```

## What we built
- `trigger/catalog.py`: the `lake_files` table (created by the trigger, `IF NOT EXISTS`), the
  UPSERT, and `describe()` (the row for a file: counts, ranges, offsets per partition).
- `trigger/trigger.py`: in `flush_lake()`, ② between the PUT and the checkpoint; metrics
  `trigger_catalog_commit_duration_seconds` and `trigger_catalog_errors_total`; `/lake` shows
  `committed`, `catalog_errors`, `catalog_ms`, `catalog_rewrites`; drill flag
  `--fault-crash-after-commit SEQ`.
- `trigger/lake_check.py --catalog-dsn`: checks ⑤ ⑥ ⑦ (below).
- `deploy/apps/cnpg-operator.yaml` (the operator, Helm chart 0.30.0 = CNPG 1.31.0),
  `deploy/apps/catalog.yaml` + `deploy/catalog/cluster.yaml` (the 2-instance cluster, NodePort
  30543 to the primary), a PodMonitor for Postgres metrics, and `CATALOG_DSN` for the trigger
  from the CNPG-generated Secret.
- `compose.yaml`: a plain `postgres:17-alpine` for the local lab.
- Lab: **catalog · Postgres** node (files committed); Start/Stop in k8s = CNPG *hibernation*;
  kill -9 = SIGKILL the current primary. Deck **Step 14 · catalog**. `just catalog-psql`.

## Decisions
| decision | why | alternative (rejected) |
|---|---|---|
| catalog = commit point (your choice) | readers can't see orphans; the same model as Iceberg/Delta/Hive Metastore | an index built by listing the bucket: can't tell orphans apart, lags, listing is slow and billed at scale |
| order ① PUT → ② commit → ③ checkpoint | each crash point leaves something the next flush repairs by rewriting the same keys | commit before PUT: a row pointing at a file that doesn't exist (a reader gets 404) |
| UPSERT on `seq` (`ON CONFLICT DO UPDATE`) | the retry after a crash replaces the row instead of failing on the duplicate key | plain INSERT: the restart would fail forever on "duplicate key" |
| `writes` counter | makes "this was rewritten after a crash" visible and countable | silent overwrite: the evidence is gone |
| one connection per flush | survives failover with no reconnect logic (catalog-rw now points elsewhere) | a pool / long-lived connection: faster, but needs to detect and handle the broken connection |
| the trigger creates the table | one source of truth that works for compose and k8s | CNPG `postInitApplicationSQL`: k8s only, and later schema changes need migrations anyway |
| 2 instances (your choice) | T6 needs a replica to fail over to | 1 instance: lighter, no failover |
| anti-affinity | primary and replica on different nodes, so one node dying can't take both | default: both could land on the same node |
| async replication (default) | no write stall when the replica is slow or down | synchronous: no lost commits on failover, but writes wait for the replica (and block if it's down). **T6 measures this trade-off** |
| operator default Postgres image | pinned by the operator version | `imageName`: pin explicitly when you need to control upgrades |

## The mechanism underneath
- **Operators.** A CRD adds a new kind (`Cluster`) to the API server; the operator is a controller
  that watches those objects and makes the world match them, over and over (a *reconcile loop*),
  the same pattern as the Deployment controller. CNPG manages pods directly (no StatefulSet), so
  it can choose which instance to promote. Docs: <https://cloudnative-pg.io/documentation/current/architecture/>.
- **Streaming replication.** Every change is written to the primary's WAL first. The replica
  connects to the primary and replays the WAL as it streams in. With async replication, `COMMIT`
  returns once the WAL is flushed **on the primary**; the replica can be milliseconds (or, under
  load, seconds) behind. On failover, whatever it hadn't received is gone.
  Docs: <https://www.postgresql.org/docs/current/warm-standby.html#STREAMING-REPLICATION>.
- **Failover.** The operator notices the primary is unhealthy, picks the most advanced replica,
  promotes it, and changes the `-rw` Service's selector (via the `cnpg.io/instanceRole` label).
  Clients reconnect to the same DNS name and get the new primary.
  Docs: <https://cloudnative-pg.io/documentation/current/failover/>.
- **Why UPSERT makes the retry safe.** The primary key `seq` means "the row for part-N" can only
  exist once. `INSERT ... ON CONFLICT (seq) DO UPDATE` turns a second write into a replacement,
  inside one transaction: a reader sees the old row or the new one.

## Try it
```bash
just catalog-psql            # prints which pod is primary, then psql
#   select seq, rows, bytes, writes, offsets from lake_files order by seq desc limit 5;
#   select count(*), sum(rows), pg_size_pretty(sum(bytes)) from lake_files;
#   select key from lake_files where max_mass > 80 and min_mass < 100;   -- files that may hold Z bosons
just lake-check-k8s          # now 7 checks
kubectl -n tier0 get cluster catalog            # STATUS "Cluster in healthy state", PRIMARY catalog-1
kubectl -n tier0 get pods -l cnpg.io/cluster=catalog -L cnpg.io/instanceRole -o wide   # who is primary, on which node
```

## Break it
**1. Crash after the commit** (local, scratch topic: same setup as page 15, plus a Postgres):
```bash
docker run -d --name t14-pg -p 25432:5432 -e POSTGRES_USER=tier0 -e POSTGRES_PASSWORD=tier0-lab-only -e POSTGRES_DB=tier0 postgres:17-alpine
export CATALOG_DSN=postgresql://tier0:tier0-lab-only@localhost:25432/tier0
# trigger as on page 15, plus:  --fault-crash-after-commit 2      → it dies after committing row 2
# restart it without the flag, then:
uv run lake_check.py --trigger http://localhost:28092 --s3-endpoint http://localhost:29000 --catalog-dsn $CATALOG_DSN
docker exec t14-pg psql -U tier0 -c "select seq, rows, writes from lake_files order by seq"
```
**Expect:** the restart logs `overwrote part-00000002` and `catalog: row 2 rewritten (writes=2)`;
lake_check 7/7, MATCH; row 2 has `writes = 2`.

**2. Postgres down:** `docker stop t14-pg`, send 10k events, then `docker start t14-pg`.
**Expect:** `catalog: commit of part-0000000N failed, file left as an orphan, rows kept`; after
Postgres is back, the same file is overwritten and committed; MATCH.

| more ways to break it | expect |
|---|---|
| in k8s, ☠ kill -9 on the catalog card (SIGKILL the primary) | the kubelet restarts the container in seconds; maybe no failover at all. Watch `instanceRole`. Then `kubectl -n tier0 delete pod <primary>`: CNPG promotes the replica. Count lost rows with lake_check ⑤ (that's T6) |
| Stop on the catalog card (hibernation) during a replay | `catalog_errors` climbs, pending grows, then the trigger pauses (same backpressure as MinIO down) |
| `delete from lake_files where seq = 3;` in psql | lake_check ⑤ "missing rows: [3]": the file is in MinIO but invisible to readers = **data loss from the reader's view**, though no byte was deleted |
| change UPSERT to plain INSERT, redo drill 1 | the restart fails every flush with "duplicate key", pending grows until the trigger pauses |

## Measured (local drills, 27 Dec 2026)
- 30,000 events → 4 files, 11,525 rows; crash after committing row 2 → restart rewrote file 2
  and row 2 (`writes=2`); **7/7 checks, MATCH**.
- Postgres stopped during a flush → commit failed, orphan left, rows kept → Postgres back → the
  same file rewritten + committed → 5 rows, 14,983 rows of data, MATCH.
- A catalog commit (new connection + UPSERT) took 88.6 ms locally (mostly the connection setup).


**On Kubernetes (30 Dec 2026):** 159 catalog rows for 159 objects, each row's rows/bytes equal to
the object's; catalog rows = checkpoint rows = 24,067,843. Primary on agent-2, replica on agent-0
(anti-affinity). Both survived a laptop reboot. First sync of the `catalog` app failed (the CRD
didn't exist yet) and the configured retry fixed it seconds later.

## Check
1. A reader lists the bucket instead of asking the catalog, right after a crash between ① and ②.
   What does it see that it shouldn't, and what does it get wrong (be specific)?
2. The primary dies 1 ms after the trigger's COMMIT of row 41 returned, and the replica had not
   received it. The trigger then checkpoints seq = 42. What does lake_check say afterwards, and
   what would you change to make that impossible? What does that change cost?
3. Why does CNPG manage pods itself instead of using a StatefulSet?

## Files
`trigger/catalog.py` · `trigger/trigger.py` (`flush_lake`) · `trigger/lake_check.py` ·
`deploy/catalog/cluster.yaml` · `deploy/apps/catalog.yaml` · `deploy/apps/cnpg-operator.yaml` ·
`deploy/tier0/trigger.yaml` (CATALOG_DSN) · `compose.yaml` (postgres)

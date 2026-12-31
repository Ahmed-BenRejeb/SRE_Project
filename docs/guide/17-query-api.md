# 17 · Step 15: the query API, a histogram from the lake (with cuts), cached in Redis

## Slowly, step by step

```mermaid
flowchart LR
    U["GET /histogram<br/>?min_pt=20&max_eta=2.4"]:::ing --> A{{"api (2 replicas)"}}:::ing
    A -->|"① which files?"| RO[("catalog-ro<br/>(the replica)")]:::cat
    A -->|"② MGET, 1 round trip<br/>h1:seq:writes:cut"| R[("Redis<br/>cache only")]:::red
    A -->|"③ misses only:<br/>read needed columns"| M[("MinIO<br/>Parquet")]:::lake
    A -->|"③ SET the new<br/>per-file histograms"| R
    A --> S["④ sum → answer"]:::ok
    classDef ing fill:#ffe8d9,stroke:#f47230,stroke-width:2px,color:#5a2300
    classDef cat fill:#dde9f6,stroke:#2f6fb0,stroke-width:2px,color:#0d2a4a
    classDef red fill:#e9e3ff,stroke:#6a4ce2,stroke-width:2px,color:#24135c
    classDef lake fill:#fbe0ec,stroke:#b8326f,stroke-width:2px,color:#4d0f2b
    classDef ok fill:#dcf5dc,stroke:#0a9a20,stroke-width:2px,color:#063d0c
```

1. **Until now there was one histogram**, the trigger's, in its RAM, with no cuts. If the trigger
   is down, nobody can see the spectrum; and you can't ask "only muons above 20 GeV".
2. **The API answers from the lake.** It asks the catalog which files are committed (the replica,
   through `catalog-ro`, so readers never load the primary the trigger writes to).
3. **One histogram per file in Redis.** Key `h1:<table>:<seq>:<writes>:<cut>`. All keys in one `MGET`.
4. **Only the misses touch MinIO**: read just the columns the cut needs (mass, plus pt1/pt2 or
   eta1/eta2), histogram, store in Redis (8 files in parallel).
5. **Add up and answer.** A new file costs one file read; an old file costs nothing.
6. **Redis down?** Compute everything from MinIO. Slower, same answer.
7. **2 replicas behind a Service**: the API holds no state, so any pod can answer any request.

## What we built
- `trigger/api.py`: `GET /histogram?min_pt=&max_eta=`, `/stats`, `/metrics`, `/healthz`.
  Metrics: `api_requests_total{code}`, `api_request_duration_seconds`, `api_cache_files_total{result}`,
  `api_file_read_duration_seconds`, `api_redis_errors_total`.
- `deploy/tier0/api.yaml` (Deployment ×2, NodePort 30094), `deploy/tier0/redis.yaml` (cache only),
  a ServiceMonitor, two Grafana panels (latency, cache hit ratio).
- `lake_check.py --api`: **check 8**, the API's histogram equals the histogram of the same files
  computed independently, every bin. `just lake-check-k8s` now runs 8 checks. `just api-query`.
- Lab: **query API** and **Redis** nodes; **Query the lake** in the spectrum card overlays the
  API's histogram (with your cut) on the live one; deck **Step 15 · query API**.
- `compose.yaml`: `api` and `redis` for the local lab.

## Decisions
| decision | why | alternative (rejected) |
|---|---|---|
| Python, same image (your choice) | reuses lake.py, catalog.py and `physics.BINS`: one definition of the bins | Go: more Go practice, but a 2nd copy of the bins that could drift |
| cache **per file** | committed files are immutable: their histograms never change; a new file = 1 read | cache the whole answer: every new file (one per ~10 s) invalidates it |
| `writes` in the key | a file rewritten after a crash gets a new key: a stale entry can't be served | key by seq only: after a rewrite, the old histogram would be served forever |
| no TTL needed for correctness (7 days only to age out unused cuts) | invalidation by versioning: stop asking for old keys, LRU evicts them | TTL as the invalidation: stale for up to TTL, or a low hit rate |
| one `MGET` for all files | 160 keys in one round trip instead of 160 | a GET per file: 160 × network latency |
| cuts rounded to 0.1, validated | `min_pt=20.000001` would otherwise create a new key for every file | free-form floats: unbounded cache keys |
| Redis without persistence, 64 MB, allkeys-lru | it's a cache: losing it costs time, not data | AOF/RDB: disk and restart time for data we can recompute |
| 0.5 s Redis timeouts, fall back to MinIO | a hung cache must not hang the API | default timeouts: one sick Redis = every request stuck |
| read the replica (`catalog-ro`) | the trigger's commits never compete with query load | the primary: simpler, but readers and the writer share one instance |
| one catalog connection, lock, reconnect once | cheap queries; survives failover | a new connection per request (the trigger does that: it commits every ~10 s, the API may get many requests per second) |
| mass stored as **float64** (the bug, below) | the file must hold exactly the value that was counted | float32: 4 bytes smaller, wrong bins |

## The mechanism underneath
- **Cache-aside.** The application checks the cache, and on a miss computes and fills it. The
  cache never talks to the source itself. The hard part is invalidation; immutable inputs plus a
  version in the key make it trivial. (AWS Builders' Library, "Caching challenges and strategies":
  <https://aws.amazon.com/builders-library/caching-challenges-and-strategies/>.)
- **Why Parquet makes cuts cheap.** A query with `min_pt` reads 3 of the 10 column chunks of each
  file (mass, pt1, pt2); the rest of the file's bytes are never fetched from MinIO.
- **Why threads are fine here despite Python's GIL.** The misses are I/O: waiting on MinIO
  releases the GIL, and pyarrow's decoding runs in C without holding it.
- **Replica reads are eventually consistent.** `catalog-ro` may be a few ms behind the primary:
  a file committed just now may be missing from this answer and present in the next. That's
  acceptable for a histogram; it would not be for "did my write succeed?".

## Try it
```bash
just api-query                       # cold: every file read from MinIO
just api-query                       # warm: all cache hits, a few ms
just api-query "min_pt=20&max_eta=2.4"
just lake-check-k8s                  # 8 checks (check 8 = API vs files)
kubectl -n tier0 exec deploy/redis -- redis-cli info keyspace     # how many per-file entries
kubectl -n tier0 exec deploy/redis -- redis-cli --scan --pattern 'h1:*:pt20*' | head
```
Lab: spectrum card → **Query the lake** → min pt 20 → Query. The pink curve is the API's answer.


## Local and Kubernetes
Same check, two ways. **Local** = `just lab` (processes on your laptop, Redpanda in Docker). **Kubernetes** = `just lab-k8s` (pods in k3d; from your laptop only NodePorts work: `<node-ip>` from `kubectl get nodes -o wide`). Ports: see page 00.

| what | local | Kubernetes |
|---|---|---|
| start it | `docker compose up -d minio postgres redis api` (plus the trigger with the lake on) | running: `kubectl -n tier0 get pods -l app=api` |
| query | `curl -s 'localhost:8094/histogram?min_pt=20'` | `just api-query "min_pt=20"` (= `curl http://<node-ip>:30094/histogram?...`) |
| the 8 checks | `just lake-check` | `just lake-check-k8s` |
| Redis keys | `docker compose exec redis redis-cli info keyspace` | `kubectl -n tier0 exec deploy/redis -- redis-cli info keyspace` |

## Break it
| do this | expect |
|---|---|
| query twice | the 2nd: `cache {hits: N, misses: 0}`, ms drops ~100× |
| wait 30 s during a reprocess, query | misses = only the files written since (measured: 65 hits, 4 misses, 114 ms) |
| `kubectl -n tier0 scale deploy/redis --replicas=0`, query | `redis: down`, all misses, slower, **same counts** |
| scale redis back to 1, query twice | the 1st is still slow (the cache is empty, no persistence), the 2nd fast |
| `just api-query "min_pt=abc"` / `"min_pt=999"` | HTTP 400 with the reason |
| ☠ kill -9 one API pod while querying every second | the Service routes to the other pod; maybe one failed request while the endpoint is removed |
| hibernate the catalog (lab Stop) and query | 503: the API can't know which files exist. Correct: guessing would be worse |

## The bug this step found (measured)
The first `lake_check` on the real lake **failed check 4**: 187 of 2,999 bins differed, total
difference **exactly 0**. `pair_mass()` returns float64; the trigger histograms that value; the
Parquet schema stored float32. Masses just above a bin edge, rounded to float32, fell just below
it. Reproduced on 2M synthetic pairs (40 bins differ, total 0). Fix: store float64. Cost: +8.6%
per file (5.35 → 5.81 MB for the same 118,067 rows). The 71 float32 files were deleted, the
catalog truncated, the trigger's checkpoint dropped, and the lake rebuilt from Kafka. The local
tests (11k rows) hadn't caught it: no value happened to sit that close to an edge.

## Measured (27 Dec 2026, real lake on k3d, API on the laptop)
- 65 files / 10.6M rows: cold **1,186 ms**, warm **8.4 ms**; `min_pt=20`: cold 871 ms, warm 3.4 ms,
  2,422,124 pairs pass. `min_pt=20&max_eta=2.4`: 2,399,061.
- Redis stopped: 893 ms, same counts. Back, empty: 470 ms, then 8.9 ms.
- Check 8 on 71 files: API == files, 0 bins differ.


**Full lake, API in the cluster (30 Dec 2026):** 159 files: cold 1,467 ms (every file read), warm
**19 ms** (159 Redis hits). `min_pt=20&max_eta=2.4` cold over 159 files: 1,558 ms, 5,637,967 pairs
pass. Check 8 (API == files, every bin): pass. The full chain holds: offline == live == lake == API.

## Check
1. Why does `writes` have to be in the cache key? Describe the exact sequence that would serve a
   wrong histogram without it.
2. 20 API replicas, a new file lands, and all 20 get a request within the same 100 ms. What
   happens to MinIO? Name two ways to fix it.
3. Why is reading from the replica fine for this API, and name a request for which it wouldn't be.

## Files
`trigger/api.py` · `trigger/lake_check.py` (check 8) · `trigger/lake.py` (float64) ·
`deploy/tier0/api.yaml` · `deploy/tier0/redis.yaml` · `compose.yaml` (api, redis)

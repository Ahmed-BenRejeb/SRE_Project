# NOW: the only file to look at

**Deadline:** CERN Summer Student and openlab 2027 applications close around **21 January 2027**
(not confirmed; check careers.cern). Target for that date: steps 1–8 done, plus a README with the
live plot and a diagram. Steps 9–12 are a bonus.

Ignore `tickets/`, `LEARNING_PLAN.md` and `TOOLS.md` until this list is done.
One step per session. A session is at most 2 hours, and it ends with **something that runs**.
Tick the box, write one line next to it about what surprised you, and stop.

**The big change:** get the whole pipeline working on the laptop first, **without Kubernetes**.
Put it on the cluster afterwards. Learning Go, Kafka and Kubernetes at the same time is what
makes this feel impossible. Do them one at a time.

## Already done (this is real progress)
- [x] Tools installed and pinned (`mise.toml`)
- [x] Cluster as code (`just up`), ArgoCD bootstrap
- [x] D1: Go HTTP server
- [x] CMS dataset downloaded (2.2 GB)

## Part A: see the physics (Python, which you already know)
- [x] **1. Offline plot.** uproot: events with exactly 2 opposite-charge muons, then invariant  ✓ 61,540,413 events → 24,067,843 opposite-charge pairs (32 s).
      mass, then a log-log histogram. Done when you can see the J/ψ and Z peaks. Save the PNG.
- [x] **2. Peek at the data.** Print 5 events as JSON. Decide what one event message looks like.  ✓ schema v1: docs/event-schema.md, 215 bytes/event.

## Part B: a pipeline on the laptop (no Kubernetes)
- [x] **3. detector-sim** reads the ROOT file and prints one JSON event per line at N events/s.  ✓ 73.8k events/s unpaced; deadline pacing exact at 5k/s.
- [x] **4. ingest**: move D1 into `ingest/`. sim POSTs to it, and it prints what it receives.  ✓ 220,000 sent = 220,000 received.
      Done when the count sent equals the count received.
- [x] **5. D2 worker pool** (Go drill, tutor mode). Short, and it prepares you for step 7.  ✓ 1 → 16 workers: 9.9k → 38.8k/s; MaxIdleConnsPerHost=2 halves it.
- [x] **6. Redpanda in one `docker run`.** Produce and consume one message by hand with `rpk`.
- [x] **7. ingest → Redpanda.** ingest produces to `raw-events`.  ✓ acks=all: 50k → 16k/s at 16 connections; Kafka count = ingest count.
- [x] **8. trigger** (Python) consumes and builds the histogram in memory, then saves a PNG every  ✓ live == offline, 0 of 2,999 bins differ (500k events, also after kill -9). Full replay (27 Dec 2026): all 61,540,413 events, 24,067,843 pairs, MATCH bin for bin; ledger 0 lost, settled.
      N seconds. Done when the live plot matches the plot from step 1. 🎉 The pipeline works.

## Part C: move it to the cluster, one piece at a time
- [x] **9. Dockerfiles** for sim, ingest and trigger. Run all three with containers.  ✓ ingest image 20.6 MB (distroless); state survives container deletion.
- [x] **10. Redpanda on k3d** through ArgoCD (your first real app in `deploy/apps/`).  ✓ StatefulSet + headless Service; self-heal reverts drift in ~1 s.
- [x] **11. The three services on k3d** through ArgoCD. The same plot appears.  ✓ laptop → cluster 9,971/s (d2 ×16); compare MATCH inside k8s.
- [x] **12. Metrics:** kube-prometheus-stack, plus a `/metrics` endpoint in each service.  ✓ ingest, trigger, Redpanda scraped; Tier-0 Grafana dashboard; end-to-end latency p50 0.43 s during the replay.
      One dashboard showing events/s at each hop.

_Ahmed: add your one-line "what surprised me" next to each ticked step when you review it._

## Part D: the rest of T00 (only after step 12)
- [x] 13. MinIO + Parquet batches from trigger  ✓ PUT before checkpoint, seq-named files: crash drill 0 duplicates; MinIO down → pause, lag in Kafka. Full lake: 159 files, 24,067,843 rows, 1.18 GB. Found: float32 mass moved values across bin edges (187 bins) → float64.
- [x] 14. CNPG Postgres catalog (one row per file)  ✓ catalog = commit point (PUT → UPSERT → checkpoint), 2 instances, async replication left for T6. 159 rows = 159 objects (rows, bytes), survived a laptop reboot.
- [x] 15. api serves the histogram  ✓ from the lake, with cuts, per-file Redis cache: 159 files cold ~1.5 s, warm 19 ms; Redis down → same counts. API == files, every bin.
- [x] 16. Tilt for fast edit loops  ✓ dev copy in tier0-dev (own topic/prefix/table): api.py edit live in 2.6 s, trigger.py ~10 s; dev lake 8/8 checks.
- [x] D3 (tests), whenever you're tired and want an easy session  ✓ Go 22 cases (+ -race), Python 27 (catalog vs real Postgres), CI on every push; 4 planted bugs each caught by the right test.

Then T00 is done and you move on to T00.5.

## Rules for when it's hard
- Claude writes the code and explains it (see `CLAUDE.md`). Your job is to understand it well
  enough to answer its interview-check questions before you tick the box.
- If you can't explain a step without looking, it isn't done.
- A bad week is fine. Pause during exams. The list will still be here.

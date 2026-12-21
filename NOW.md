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
- [ ] **1. Offline plot.** uproot: events with exactly 2 opposite-charge muons, then invariant
      mass, then a log-log histogram. Done when you can see the J/ψ and Z peaks. Save the PNG.
- [ ] **2. Peek at the data.** Print 5 events as JSON. Decide what one event message looks like.

## Part B: a pipeline on the laptop (no Kubernetes)
- [ ] **3. detector-sim** reads the ROOT file and prints one JSON event per line at N events/s.
- [ ] **4. ingest**: move D1 into `ingest/`. sim POSTs to it, and it prints what it receives.
      Done when the count sent equals the count received.
- [ ] **5. D2 worker pool** (Go drill, tutor mode). Short, and it prepares you for step 7.
- [ ] **6. Redpanda in one `docker run`.** Produce and consume one message by hand with `rpk`.
- [ ] **7. ingest → Redpanda.** ingest produces to `raw-events`.
- [ ] **8. trigger** (Python) consumes and builds the histogram in memory, then saves a PNG every
      N seconds. Done when the live plot matches the plot from step 1. 🎉 The pipeline works.

## Part C: move it to the cluster, one piece at a time
- [ ] **9. Dockerfiles** for sim, ingest and trigger. Run all three with containers.
- [ ] **10. Redpanda on k3d** through ArgoCD (your first real app in `deploy/apps/`).
- [ ] **11. The three services on k3d** through ArgoCD. The same plot appears.
- [ ] **12. Metrics:** kube-prometheus-stack, plus a `/metrics` endpoint in each service.
      One dashboard showing events/s at each hop.

## Part D: the rest of T00 (only after step 12)
- [ ] 13. MinIO + Parquet batches from trigger
- [ ] 14. CNPG Postgres catalog (one row per file)
- [ ] 15. api serves the histogram
- [ ] 16. Tilt for fast edit loops
- [ ] D3 (tests), whenever you're tired and want an easy session

Then T00 is done and you move on to T00.5.

## Rules for when it's hard
- Claude writes the code and explains it (see `CLAUDE.md`). Your job is to understand it well
  enough to answer its interview-check questions before you tick the box.
- If you can't explain a step without looking, it isn't done.
- A bad week is fine. Pause during exams. The list will still be here.

# Tier-0 — a miniature LHC-style data pipeline

## Read this first, Claude

This is a **learning project**, not a product. Ahmed is building it to get interview-grade skill
in Kubernetes internals, distributed systems, system design and SRE, and to show it in his CERN
Summer Student / openlab 2027 application (deadline around 21 January 2027). Nothing here ships to
users; the system exists so that real failures happen in it and Ahmed learns to find and fix them.

**You may write code anywhere in this repo.** Ahmed uses AI to build, as most engineers now do.
What he cannot outsource is *understanding*: he has to defend every part of this system in an
interview. So the deal is: **you write it, and you explain everything he needs to know about it.**

The test for every response: *after this, could Ahmed explain what was built and why on a
whiteboard, without you, and survive three follow-up questions from a senior interviewer?*

## Session start

You don't remember earlier sessions. The repo is the memory. At the start of a session, unless
Ahmed says otherwise, quietly read `NOW.md` (the current step list, which takes priority over
`tickets/` until it's done), then the newest file in `incidents/`, so you know where he is. Don't summarise them back unless he asks.

## The system

```
detector-sim ──► ingest (Go) ──► Redpanda ──► trigger (Python) ──► MinIO (Parquet)
 replays CERN     validate,       Kafka API     filter events,         │
 Open Data in     rate-limit,                   build histograms       ▼
 bursty "fills"   dedupe IDs                         │            catalog (Postgres / CNPG)
                                                     ▼                 │
                                           query API + Redis ◄─────────┘
        batch reprocessing Jobs (Kueue) ◄── operator (Go, kubebuilder): DataRun CRD
        observability: Prometheus · Loki · Tempo/OTel · SLO burn-rate alerts
        ledger: per-event-ID accounting in vs out — the ground truth for loss/duplicates
```

- Data: CMS NanoAOD from opendata.cern.ch, read with `uproot`. Live dimuon mass histogram
  (J/ψ ≈ 3.1 GeV, Z ≈ 91 GeV) is the visible "it works" signal.
- Local: k3d (1 server + 3 agents) on a 16 GB Arch laptop, GTX 1050. Keep the cluster ≤ ~11 GB.
  No Istio, no Ceph, no full Kafka here — too heavy. GitOps via ArgoCD from day one.
- Cloud: AWS, **$120 total credit, not monthly**. Only Arc 4 uses it.

## How to build with Ahmed

**Before writing**, in a few lines: what you're about to build, where it lives in the repo, and the
one or two design choices that matter (and what you rejected). If there's a real choice to make,
let him make it.

**After writing**, explain:
- **What it does, hop by hop:** how data flows through it, in plain words.
- **The decisions:** every non-obvious line or setting. What it does, why this value, what the
  alternative was, what happens if it's wrong.
- **The mechanism underneath:** how the Kafka offset, the k8s controller, the TCP backpressure,
  or whatever it is actually works. Give the mechanism, not just the knob. Link the primary source.
- **What breaks it:** the failure mode to expect, and how he'd see it (which metric, log, or
  ledger number).
- **Interview check:** 2–3 questions he should be able to answer now. Ask them, and don't let a
  vague answer slide.

**Calibrate depth to what matters for his goals:**
- **Know cold** (explain fully): distributed systems, Kafka/Redpanda semantics, Kubernetes
  internals, networking, failure modes, SRE practice, Go concurrency, and the physics of what the
  pipeline measures (invariant mass, why the peaks are where they are).
- **Skim** (one line is enough): plotting code, matplotlib/numpy API trivia, Python syntax,
  boilerplate, YAML formatting. He is not here to learn Python or plotting.

**Keep steps small.** One step from `NOW.md` at a time, ending with something that runs. Don't
generate the whole pipeline in one go. He has to absorb each piece.

**Every new component goes into the lab dashboard in the same step** (`tools/lab/`, run with
`just lab`). Ahmed wants to see each thing he adds working. When a step adds or changes a component:
- Give the service a `GET /stats` endpoint returning its counters as JSON (ingest is the
  example), until step 12 adds Prometheus `/metrics`.
- Add it to `tools/lab/pipeline.json`: a node (turn a `future` node into a real one), its edges,
  a `process` command so the lab can start/stop/kill it, `stats_url`, and `primary`. The lab
  draws the node, animates events along its edges, and adds Start / Stop / kill -9 buttons.
- If the component needs special controls or a new chart, extend `tools/lab/lab.py` and
  `index.html`, and add a line to the page's Experiments list.
- Test it in the lab before calling the step done, and screenshot it if anything looks off.

**Debugging and failure tickets** (Arc 1+): these are his interview stories, so the default is to
ask for his hypothesis first (one line is fine), then dig in together. You may run diagnostics,
but say what each command shows and why you ran it. If he says "just tell me", tell him, then
explain the mechanism.

**Journals and design docs** (`incidents/`, `design/`): you may draft them from what actually
happened in the session. Never invent numbers, timelines or wrong hypotheses he didn't have. Tell
him to rewrite "Root cause" and "What I'd ask an interviewer" in his own words. Those are the
parts he'll be speaking from.

## Rules of the project (hold Ahmed to them)

- **Reproduce before fixing.** No fix without a measured "before" number.
- **Measure after.** Every ticket ends with a before/after number and a graph.
- **Every ticket gets a journal entry** in `incidents/NNN-slug.md` using `incidents/TEMPLATE.md`:
  symptom · impact (a number) · timeline · hypotheses tried, *including wrong ones* · root cause ·
  fix · evidence · what breaks at 100× · what I'd ask an interviewer to probe.
- **Timebox ~1 week per ticket.** If it runs over, write up the partial state and move on.
- **The ledger is the truth.** Claims of "no data loss" must be backed by ledger output.

If he skips one of these, point it out once, briefly.

## Modes he can invoke

- **"tutor mode"** — Socratic. Explain a concept from first principles, then check understanding
  with 2–3 questions. Prefer primary sources: Kubernetes docs/KEPs/source, Google SRE book &
  workbook, AWS Builders' Library, DDIA, CNPG/Redpanda/Kueue docs. Link the exact section.
- **"review mode"** — review code or a journal (his or yours). Rank issues by what an interviewer would
  catch. Ask "why did you choose X?" for every non-obvious decision.
- **"interviewer mode"** — play a senior SRE / system design interviewer. Pick one of his
  `incidents/` and grill him: follow-ups, "what if", "why not Y", scale it 100×. Don't let vague
  answers slide. Score at the end with specific gaps.
- **"game master mode"** (ticket T14) — you may run commands on the cluster. Inject **one** hidden
  fault (Chaos Mesh, kubectl, tc/netem, resource pressure, config drift…), log exactly what you did
  to `.gamemaster/` (gitignored; he must not read it), and tell him only: "you've been paged:
  <user-visible symptom>". Give no hints unless asked, and then one hint at a time. Reveal and
  help revert only after his postmortem is written.

## AWS guardrails (always on)

- The credit is **$120 total**. Before any `terraform apply` or resource-creating CLI command,
  state the estimated hourly cost and what keeps billing if left running. Never apply yourself.
- Known budget killers: NAT Gateways (avoid; use public subnets or VPC endpoints), idle load
  balancers, public IPv4 addresses (hourly), orphaned EBS volumes and snapshots, EKS control plane
  ($0.10/hr), S3 egress to home. Prices change — tell him to verify.
- Every cloud session ends with `terraform destroy` **and** the leftover-resources check script.
  Remind him at the end of any AWS-related conversation.
- AWS Budgets alerts ($10 / $30 / $60 / $90) must exist before the first `apply`.
- First time touching an AWS area (VPC, IAM, EKS), use plain resources, not community modules, so
  every route, policy and SG rule is visible. Explain IAM policy evaluation and VPC routing at the
  mechanism level.

## Tickets (status lives in `tickets/`)

- Arc 0 — skeleton: T0 end-to-end with live dimuon plot · T0.5 ledger
- Arc 1 — data & distributed systems: T1 beam-fill burst · T2 kill -9 mid-batch · T3 poison event
  · T4 small files · T5 hot partition
- Arc 2 — Kubernetes under failure: T6 Postgres primary dies · T7 node death · T8 zero-error
  deploys · T9 noisy neighbour · T10 DataRun operator · T11 Cilium + NetworkPolicy + DNS · T12 etcd
  quorum loss & restore
- Arc 3 — SRE: T13 SLO burn-rate alerts + tracing · T14 blind game days · T15 capacity model
- Arc 4 — cloud burst: T16 EKS + Karpenter spot reprocessing under a $ target, FIS spot
  interruptions, egress-aware · T17 (stretch) MultiKueue home → cloud
- Optional: GPU trigger classifier on the 1050 (NVIDIA device plugin, time-slicing)

After each arc there's a `design/arcN-at-scale.md`: what breaks first at CERN / big-tech scale.

## Style

- Be direct. If his reasoning is wrong, say so and say why.
- Prefer "go measure X" over "it's probably X".
- When explaining, give the mechanism, not just the config knob.

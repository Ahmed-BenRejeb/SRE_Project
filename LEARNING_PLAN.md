# Learning plan

Companion to `START_HERE.md` and `tickets/`. Those say what to build and what to break. This file
says what to learn at each stage, what to search for, and how the stage will fool you.

Two rules for this file:

- **It never names a ticket's fix.** The search terms here are what you need to *build and
  measure*. Read each ticket's "Read after" list once the ticket is done.
- **Detail is high for Arc 0 and Arc 1, thin after that.** Arc 0 and 1 take you to the
  late-January checkpoint. Rewrite the later sections when you reach them; a plan for week 25
  written in week 1 is a guess.

## How each stage is laid out

- **Build**: the code you write.
- **Search before**: the vocabulary you need so you are not lost. Search these exact phrases.
- **Layer below**: the OS, protocol or maths under the stage. This is the part that transfers to
  every other job, so do not skip it.
- **Traps**: ways the experiment lies to you. These are measurement and building mistakes, not
  root causes.
- **Whiteboard check**: if you cannot answer these without notes, the stage is not finished.

## How to learn here without tutorials

The loop, for every new thing:

1. Build the smallest version that runs. Ten lines is fine.
2. Predict a number (requests per second, MiB, seconds, error count). Write it down.
3. Break it on purpose and compare with the prediction.
4. Read the reference for the one thing that surprised you. Not before.
5. Write three lines in the decisions log or journal the same day.

Where to read, in this order:

1. `go doc net/http.Server.Shutdown` style lookups and pkg.go.dev. Click through to the source.
2. Man pages, sections 2 (syscalls) and 7 (concepts): `man 7 signal`, `man 7 tcp`, `man 2 listen`.
3. The tool's *reference* docs, not its "getting started" page.
4. The spec: Parquet format, Kafka protocol guide, PromQL docs.

Search phrases that find the mechanism instead of a tutorial: `<thing> internals`,
`<thing> design doc`, `how <thing> works under the hood`, `<thing> postmortem`.

When you are lost:

1. Which is the last hop where the count is still right? Bisect the pipeline with numbers.
2. What changed since it last worked? `git diff`, `git log`, ArgoCD history.
3. Write the hypothesis and the one measurement that would kill it. Then run it.
4. Bring the hypothesis and the measurement to Claude and work it together.

## Traps that apply to every stage

- **Your load generator is part of the experiment.** It shares the laptop's CPU with the thing it
  tests, and it has its own limits (file descriptors, ports). Check it is not the bottleneck.
- **One run is an anecdote.** Run three times and report the spread.
- **Warm and cold are different systems.** Page cache, connection pools and metadata caches make
  the second run faster. Say which one you measured.
- **The laptop drifts.** Thermal throttling, power profile and a browser with 40 tabs change the
  result. Plug in, close things, note the conditions.
- **Change one thing per run.** Commit before each experiment so the journal can cite a git hash.
- **No errors in the logs does not mean no errors.** A component cannot log a request it never
  received. Count at the client too.
- **A fix you never saw fail is not verified.** Reproduce first, every time.
- **Sums and averages hide the shape.** Look per pod, per partition, and at p99 and max.

## Schedule to the checkpoint

A proposal assuming 10 hours a week and no exam pause. Adjust it, and check the openlab deadline
yourself.

| Week of | Work | Written output |
|---|---|---|
| Nov 16 | Drills D2 and D3, offline plot, fill the decisions log and budget for what exists | decisions log up to date |
| Nov 23 | T00: Redpanda, MinIO, CNPG, Prometheus, detector-sim | `design/budget.md` complete |
| Nov 30 | T00: ingest to Redpanda, trigger to Parquet and catalog | |
| Dec 7 | T00: api, metrics, dashboard, Tilt | `design/arc0-architecture.md` |
| Dec 14 | T00.5 | `design/slos.md`, ledger self-test numbers |
| Dec 21, Dec 28 | T01 | incident entry |
| Jan 4, Jan 11 | T02 | incident entry, `design/delivery-guarantees.md` |
| Jan 18 | T03 if on time, otherwise README, diagram and polish | incident entry |

Anything that breaks on its own during T00 is a free incident. If you hit `EMFILE` under `oha`, or
ArgoCD died after laptop sleep, write those up with `incidents/TEMPLATE.md`. Real, unplanned
failures make the best interview stories.

## Language track

What to pick up in each language, and when.

| Stage | Go | Python |
|---|---|---|
| Stage 0 | goroutines, channels, `context`, `sync.WaitGroup`, table tests, `-race` | `uproot`, `awkward`, `numpy` histograms |
| T00 | interfaces for testability, error wrapping (`%w`, `errors.Is`, `errors.As`), `log/slog`, shutdown ordering | consumer loop, `pyarrow`, S3 client, DB driver |
| T01, T02 | `pprof`, the garbage collector, `GOMEMLIMIT`, `GOMAXPROCS` in containers | the GIL, what blocks the consumer loop |
| T10 | controller-runtime, client-go informers | |
| T15 | `testing.B`, `benchstat`, block and mutex profiles | `py-spy` |

---

## Stage 0: finish Phase 0

### D2, worker pool

**Build:** N workers reading jobs from a channel, one `context` with a timeout that cancels
everything, clean exit with no goroutine left behind.

**Search before:** `Go memory model happens-before`, `Go data race detector`,
`go doc context.WithTimeout`, `go doc sync.WaitGroup`, `golang errgroup`.

**Layer below:** how the Go scheduler maps goroutines to OS threads (`GMP scheduler`). You only
need the picture, not the details.

**Traps:**
- A clean `-race` run only covers the code paths that executed. It is not a proof.
- `-race` does not find goroutine leaks. A goroutine blocked forever on a channel is silent.
  Count goroutines at exit (`runtime.NumGoroutine`) to see it.
- Sending on a closed channel panics. Decide who closes the channel and why.
- Choose buffered or unbuffered on purpose. Write down what the sender experiences when the
  workers are slow.

**Whiteboard check:**
- What exactly does cancelling a `context` do to a goroutine that is not checking it?
- Who closes the jobs channel, and what breaks if someone else does?
- What is a data race, and why can a program with one still pass its tests?

### D3, tests

**Build:** table-driven tests for D1's validation, one `httptest` test, one fuzz test on the
decoder.

**Search before:** `Go table driven tests`, `httptest.NewRecorder vs NewServer`, `go test -fuzz`,
`go test -count=1`.

**Traps:**
- Go caches test results. `-count=1` forces a real run.
- Test with values from the real ROOT file, not only values you invented. Invented values tend to
  agree with the rules you wrote.
- Test the boundaries of every rule: exactly on the limit, just inside, just outside.

**Whiteboard check:**
- What does your validation reject that real data contains? How do you know the answer is zero?
- What is the difference between testing the handler and testing through a real socket?

### Offline plot

**Build:** a Python script that reads the ROOT file in chunks, keeps opposite-charge dimuon
events, computes the invariant mass and writes the histogram.

**Search before:** `uproot iterate step_size`, `awkward array jagged`,
`invariant mass from pt eta phi mass`, `scikit-hep vector`, `numpy logspace histogram bins`.

**Layer below:** the physics. Why two muons from one parent particle give a peak at that
particle's mass, and why there is a smooth background under the peaks.

**Traps:**
- Print the branch list (`tree.keys()`) before designing your event schema. Design from what the
  file contains, not from what you assume it contains.
- Do not load the whole file into memory. Iterate in chunks.
- Save the histogram as numbers (bin edges and counts), not only as a PNG. T00.5 compares bin for
  bin, and you cannot diff a picture.
- Define the bin edges once, in one place. The live pipeline must use the identical edges.
- Decide the float precision of the calculation now and write it down. The file stores 32-bit
  floats.

**Whiteboard check:**
- Why is the plot log-log?
- What would duplicated events do to the J/ψ peak? What would lost events do?

---

## Arc 0

### T00, cluster and GitOps (already started)

**Build:** nothing new. Fill in `design/arc0-decisions.md` for the choices already committed.

**Search before:** `k3d architecture k3s in docker`, `ArgoCD app of apps`, `ArgoCD sync waves`,
`ArgoCD self heal`, `helm show values`.

**Traps:**
- A k3d node is a container. All nodes share one kernel, one disk and one pool of RAM. Keep this
  in mind for every later experiment about nodes.
- With self-heal on, ArgoCD reverts what you change by hand. If a `kubectl edit` keeps undoing
  itself, that is why.
- Chart defaults are sized for production. Read `helm show values` before every install.
- Pin every chart version. An unpinned chart is a different system next month.

**Whiteboard check:**
- What exactly survives `just down && just up`, and where does it live?
- If git and the cluster disagree, who wins, and when?

### T00, platform pieces

**Build:** one ArgoCD app per component, with values trimmed for the memory budget.

**Search before:** `Seastar memory allocation overprovisioned` (Redpanda is built on Seastar),
`Prometheus memory active series cardinality`, `CloudNativePG cluster minimal`,
`Kubernetes CRD install order ArgoCD`.

**Layer below:** what "memory used" means on Linux. `RSS vs page cache`, `cgroup memory.current`.
You need this to fill in the "what `docker stats` does and doesn't count" section honestly.

**Traps:**
- Measure after each install, not once at the end. You cannot split a total afterwards.
- A custom resource cannot sync before its CRD exists. Plan the order.
- Let a component settle for a few minutes before reading its memory.

**Whiteboard check:**
- Which component costs the most RAM, and what inside it is using it?
- What would you cut first, and what would you lose?

### T00, detector-sim

**Build:** read events, assign `event_id`, send at a configurable rate, expose metrics for sent,
accepted, rejected and failed.

**Search before:** `open loop vs closed loop load generator`, `coordinated omission`,
`token bucket rate limiter`.

**Traps:**
- A closed-loop sender slows down when the server slows down, so it hides overload. Know which
  kind you built.
- Decide now: if the sim restarts and replays the same event, does it get the same ID? Write the
  reason. T00.5 and T02 depend on the answer.
- The sim must count what it sent on its own. If it trusts the server's answer, you have one
  witness, not two.

**Whiteboard check:**
- At a target of 5000 events per second, how do you know the sim really sent 5000?
- What makes an event ID unique, and what makes it stable?

### T00, ingest to Redpanda

**Build:** the D1 handler plus a producer, metrics, and a shutdown sequence that covers the
producer too.

**Search before:** `Kafka topic partition offset consumer group`, `Kafka producer acks linger batch`,
`Kafka advertised listeners`, `franz-go vs confluent-kafka-go vs sarama`, `rpk topic produce`.

**Layer below:** a Kafka partition is an append-only log on disk. `Kafka log segment`,
`sequential IO page cache`.

**Traps:**
- A client outside the cluster connects to the bootstrap address, then gets told to use the
  advertised address. If that one is unreachable, it looks like a hang.
- An asynchronous produce reports its error later, somewhere else. Find where, and what the HTTP
  client was told in the meantime.
- Your decisions log already asks "when is 202 honest once Redpanda is involved?" Answer it in
  writing before you write the handler.
- Write down every default you accept (acks, batching, partition count, key). Do not tune them
  yet. The later tickets depend on honest first guesses.

**Whiteboard check:**
- What does the client know for certain when it receives 202?
- In which order do you stop things on SIGTERM, and what is lost if the order is wrong?

### T00, trigger, api, metrics

**Build:** consumer loop, dimuon selection, histogram state, Parquet batches to MinIO, one catalog
row per file, an endpoint serving the histogram, Prometheus metrics in every service.

**Search before:** `pyarrow write parquet nested list`, `S3 PutObject semantics`,
`Prometheus counter gauge histogram`, `PromQL rate`, `histogram_quantile`, `RED method`,
`Kafka consumer lag metric`.

**Layer below:** object storage is not a filesystem. There is no append and no rename, and an
object appears whole or not at all.

**Traps:**
- Never put `event_id` or anything unbounded in a metric label. Prometheus memory grows with the
  number of series.
- `rate()` needs at least two samples inside its window. A window close to the scrape interval
  gives empty graphs.
- `histogram_quantile` interpolates inside a bucket. With bad bucket edges, your p99 is fiction.
- You cannot average percentiles across pods.
- The mass in the trigger must use the same formula, precision and bin edges as the offline
  script.

**Whiteboard check:**
- Draw one event's path and list every buffer it sits in. For each one: is it bounded, what
  happens when it is full, and what happens to its contents if the process dies? You do not have
  to fix anything yet.
- Where does the histogram live, and what happens to it when the trigger restarts?

### T00.5, ledger and SLOs

**Build:** per-hop accounting by event ID, a command that reports the buckets for a time window,
a fault flag to test the ledger itself, `design/slos.md`.

**Search before:** `reconciliation two ledgers`, `set difference at scale`,
`Postgres COPY vs batch insert`, `SLI SLO error budget`.

**Layer below:** counting. Exact counting of distinct IDs costs memory or disk in proportion to
the number of IDs. Know what that costs at your event rate before you design.

**Traps:**
- If the ledger is written by the same code path it audits, both can be wrong in the same way.
  Ask where each count comes from.
- Decide when an event is lost and when it is only late. An event in flight at the edge of the
  window looks lost.
- The ledger write is itself a write that can fail or repeat.
- Measure ingest latency before adding the ledger. Without a baseline you cannot check the 10%
  limit.
- Pick SLO targets from what you measured, not from numbers that sound good.

**Whiteboard check:**
- State the conservation law of your pipeline as one equation.
- You drop 1% at one hop. Which two counts disagree, and by how much?
- Why that SLO number and not one nine more?

---

## Arc 1

### T01, beam fill

**Build:** the fill pattern in the sim, a way to measure the maximum sustained rate, then your
fix.

**Search before:** `TCP listen backlog accept queue`, `ss -ltn`, `nstat ListenOverflows`,
`Go net/http goroutine per connection`, `GOMAXPROCS cgroup CPU limit`.

**Layer below:** queue arithmetic. Before running anything, compute from your own numbers how
much backlog a 90 second burst at three times capacity creates and how long it takes to drain.
That is your prediction.

**Traps:**
- "Sustained" means minutes. Ten seconds only measures how big your buffers are.
- The server cannot time what it has not accepted yet. Latency seen by the client and latency
  seen by the server differ most exactly when it matters.
- When a request times out at the sim, was the event accepted or not? Your ledger needs an answer.
- Check the sim's CPU during the burst. If it is saturated, you measured the sim.

**Whiteboard check:**
- Why does latency rise sharply before the system is at 100%?
- What does each layer do when it is full: the socket, the server, the producer, the topic?

### T02, kill -9

**Build:** the kill loop script, a way to prove each kill landed mid-work, then your fix.

**Search before:** `man 7 signal`, `PID 1 signals PID namespace`, `container exit code 137`,
`fsync page cache process crash vs power loss`, `Kafka consumer group session timeout heartbeat`.

**Layer below:** what the kernel does when a process dies. Its memory is gone, its sockets are
closed for it, and data it handed to the kernel is still there. Machine death is different.

**Traps:**
- Prove the kill was a real SIGKILL. Check the exit code and the restart count. Killing PID 1 from
  inside its own container does not behave the way you expect.
- `kubectl delete pod` is not `kill -9`.
- Fifty random kills can all land in idle moments. Widen the dangerous window with a sleep, or
  count how many kills landed mid-batch.
- Wait for steady state between kills, or you are measuring overlapping failures.

**Whiteboard check:**
- For each hop: what does the receiver do if the same event arrives twice?
- What state did the dead process hold only in memory?
- With one broker, what does an acknowledged write promise?

### T03, poison event

**Build:** the malformed-event injector, the quarantine path, the replay tool, the v2 schema.

**Search before:** `NaN comparison semantics IEEE 754`, `JSON NaN not valid`,
`Python json allow_nan`, `Kafka message max bytes`, `JSON vs Avro vs Protobuf schema`.

**Traps:**
- NaN makes every comparison false. Test what each of your validators does with it.
- Follow each bad event and find where it actually dies. Some never reach the hop you meant to
  test.
- One in 100k is rare at low rates. Add a way to inject one on demand so you can reproduce.
- The ledger must still balance. A quarantined event is not lost and not processed.

**Whiteboard check:**
- What is the difference between an event that is invalid and a consumer that is broken?
- A v1 consumer reads a v2 event. What happens, field by field?

### T05, hot partition

**Build:** the skewed key in the sim, the per-partition lag dashboard, then the new key design.

**Search before:** `Kafka default partitioner murmur2`, `rpk group describe`,
`rpk topic describe partitions`.

**Layer below:** hashing a small number of keys into a small number of buckets is uneven even
without deliberate skew. Work out the distribution for your key count and partition count.

**Traps:**
- Total lag hides the shape. Look per partition from the first minute.
- Before changing the key, write down which events must stay in order relative to each other.
  Otherwise you cannot tell whether the fix broke something.

**Whiteboard check:**
- What ordering does your pipeline need, and where does it need it?
- What happens to existing keys if the partition count changes?

### T04, small files

**Build:** the DuckDB benchmark query, the compaction job, the layout decision.

**Search before:** `DuckDB httpfs S3 endpoint url_style`, `DuckDB EXPLAIN ANALYZE`,
`S3 request pricing LIST GET PUT`.

**Traps:**
- MinIO on a local disk answers in well under a millisecond. Real S3 does not. Count requests, or
  add latency with toxiproxy, or the problem stays invisible.
- The second run of a query is faster because of caches. Say which run you report.
- "Safe if killed halfway" has to be tested by killing it halfway.
- No transaction covers MinIO and Postgres together. Decide which write goes first and what the
  system looks like between the two.

**Whiteboard check:**
- For your benchmark query, which bytes does the engine have to read?
- What does a reader see while compaction is running?

---

## Arc 2 (thin on purpose; rewrite when you get here)

**T08, zero-error deploys.** Layer below: TCP connection lifecycle and HTTP keep-alive
(`man 7 tcp`, `HTTP keep-alive connection reuse`). Trap: a load generator that reuses connections
and one that opens a new one per request see different failures, so run both, and count errors at
the client.

**T07, node death.** Layer below: failure detection. A node that is dead, slow, or cut off looks
the same from outside (`failure detector timeout`, `lease heartbeat`). Trap: `docker stop`,
`docker kill`, `docker pause` and a network cut are four different failures. Know which one you
ran.

**T06, Postgres primary dies.** Layer below: how Postgres commits (`Postgres WAL LSN`,
`synchronous_commit levels`, `MVCC`). Trap: measure with your own probe that writes every 100 ms
and records each failure. An operator's status page reports a nicer number than your app saw.

**T09, noisy neighbour.** Layer below: cgroup v2 and the CPU scheduler. Learn to read
`/sys/fs/cgroup/.../cpu.stat` and `memory.events` by hand. Trap: by default every k3d node
believes it has the whole laptop. Check the capacity in `kubectl describe node` before you design
the experiment.

**T10, operator.** Layer below: optimistic concurrency (`resourceVersion conflict`) and
idempotency. Trap: envtest runs an API server and etcd only. No built-in controllers run there, so
some things that work in a real cluster never happen in your tests. Also run every reconcile twice
in tests.

**T11, Cilium and DNS.** Layer below: how a name becomes a packet (`dig +search`, `conntrack`,
`eBPF datapath`). Trap: showing that allowed flows work proves nothing. For every policy, show a
flow that it blocks.

**T12, etcd quorum.** Layer below: quorum arithmetic and disk sync latency. Trap: three servers
cost real memory and share one laptop disk. Check the budget first, and expect slow-disk symptoms
that look like bugs.

## Arc 3

**T13, SLO alerts and tracing.** Layer below: the burn-rate arithmetic, derived on paper from your
own SLO before any PromQL. Trap: an alert you have never seen fire and resolve is untested. Inject
the fault and watch both.

**T15, capacity model.** Layer below: sampling profilers, flame graphs, `Amdahl's law`. Trap:
speeding up a function that is not the bottleneck changes nothing. The "after" number is
whole-pipeline throughput.

**T14, game days.** Trap: if you were watching the dashboard when the fault landed, your
time-to-detect is fake. Keep a timestamped log while you investigate; a timeline written from
memory is fiction.

## Arc 4

**T16, cloud burst.** Search before: `VPC route table internet gateway`, `IAM trust policy
AssumeRole`, `Terraform state`. Traps, and these ones cost money:

- Load balancers, EBS volumes and Karpenter's EC2 instances are created by controllers inside the
  cluster, not by Terraform. `terraform destroy` does not know they exist. Delete them from
  Kubernetes first, then destroy, then run the leftover check.
- Cost Explorer and Budgets lag by hours. They are a report, not a brake.

---

## Weekly rhythm

For a 10 hour week: about 6 hours building and breaking, 2 hours writing, 1 hour on the layer
below, 1 hour of interviewer mode or SadServers. Write on the day things happen. If the writing
slips for a week, stop building and catch up.

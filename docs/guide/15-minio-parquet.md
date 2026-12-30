# 15 · Step 13: MinIO and Parquet, keeping what the trigger selected

## Slowly, step by step

```mermaid
flowchart LR
    K["Redpanda<br/>raw-events"]:::kaf --> T["trigger<br/>2 muons, opposite charge?"]:::trg
    T --> H["histogram<br/>(RAM)"]:::trg
    T --> P["pending rows<br/>(RAM + checkpoint)"]:::lake
    P -->|"① PUT part-N.parquet"| M[("MinIO<br/>s3://tier0/dimuons/")]:::lake
    P -->|"② then checkpoint<br/>seq+1, rows forgotten"| C[("checkpoint.npz<br/>histogram · seen · offsets<br/>pending rows · seq")]:::file
    M --> LC{"lake_check.py<br/>read every file"}:::led
    H --> LC
    LC --> OK["MATCH<br/>bin for bin"]:::ok
    classDef kaf fill:#d5f5ec,stroke:#00a383,stroke-width:2px,color:#00392c
    classDef trg fill:#dcf5dc,stroke:#008a17,stroke-width:2px,color:#063d0c
    classDef lake fill:#fbe0ec,stroke:#b8326f,stroke-width:2px,color:#4d0f2b
    classDef led fill:#f7ead0,stroke:#9a6400,stroke-width:2px,color:#3d2800
    classDef file fill:#e6e9f1,stroke:#5b6b8c,stroke-width:2px,color:#1d2433
    classDef ok fill:#dcf5dc,stroke:#0a9a20,stroke-width:2px,color:#063d0c
```

1. **Until now the trigger only kept a summary**: 2,999 bin counts. The events it selected were
   thrown away after being counted. You couldn't redo the analysis with a different cut.
2. **Now each selected pair also becomes a row**: event_id, where it came from in Kafka (partition,
   offset), its mass, and pt/η/φ of both muons. 10 columns.
3. **The rows wait in RAM** ("pending"). They're also saved **inside the checkpoint**, so the
   checkpoint can move the offsets forward without forgetting them.
4. **When enough are waiting** (100,000 rows, or the oldest is 60 s old, or the trigger is
   stopping), at the next checkpoint the trigger does two things **in this order**:
   ① PUT all the rows as one Parquet file `part-<seq>.parquet` to MinIO,
   ② save the checkpoint with `seq + 1` and the rows forgotten.
5. **If it crashes between ① and ②**, MinIO has a file the checkpoint never heard of (an *orphan*).
   The restarted trigger has the old seq and the old rows, so it writes a file **with the same
   name**, which **overwrites** the orphan. That's why the name is only a number.
6. **If MinIO is down**, the PUT fails and the rows stay pending. Past 1,000,000 pending rows the
   trigger **pauses** reading Kafka, so the backlog waits in Kafka (lag) instead of in RAM.
7. **The proof** (`lake_check.py`) reads every file back and checks it against the live
   histogram, bin for bin.

```mermaid
sequenceDiagram
    participant T as trigger
    participant M as MinIO
    participant C as checkpoint
    Note over T: seq = 3, 2,899 rows pending
    T->>M: ① PUT part-00000003 (2,899 rows)
    Note over T: ☠ kill -9 (before ②)
    Note over T: restart: load checkpoint<br/>seq = 3, 1,568 rows pending, old offsets
    T->>M: HEAD part-00000003 → exists (orphan)
    T->>M: ① PUT part-00000003 again → overwrite
    T->>C: ② save: seq = 4, pending = []
    Note over T,M: the reprocessed rows go to part-4, part-5…<br/>0 duplicates (lake_check)
```

## What we built
- `trigger/lake.py`: the Parquet schema and a small `Lake` class (bucket + prefix, `put`, `exists`,
  `list`, `read`) on top of pyarrow's built-in S3 client.
- `trigger/trigger.py`: pending rows + lake counters in `State` (saved in the checkpoint),
  `flush_lake()` (PUT first, then forget), `lake_due()` (rows / age / shutdown), backpressure
  (pause/resume), `GET /lake`, metrics `trigger_lake_*`, drill flag `--fault-crash-after-put SEQ`.
- `trigger/lake_check.py`: the proof. `just lake-check` (local) / `just lake-check-k8s`.
- `deploy/minio/`: MinIO StatefulSet + PVC + Secret + NodePort 30910, its own ArgoCD app
  (`deploy/apps/minio.yaml`). The trigger gets `S3_ENDPOINT` and keys from the Secret.
- `compose.yaml`: a `minio` service for the local lab.
- Lab: a **MinIO · Parquet** node under the trigger (files written; rows/s on the edge, in bursts:
  one file at a time), Start/Stop/kill -9, and the slide deck **Step 13 · Parquet lake**.

## Decisions
| decision | why | alternative (rejected) |
|---|---|---|
| the trigger writes the files, at a checkpoint (your choice) | files, histogram and offsets move together: one consistency point, one dedupe | a separate writer consumer: no stall on slow S3, but a 2nd dedupe bitmap and a 2nd copy of the selection that can drift |
| **PUT first, checkpoint second** | crash in between = an orphan file, fixed by the next write | checkpoint first: a crash in between forgets rows that never reached MinIO = **lost** |
| file name = sequence number only | the retry after a crash has the same name → overwrite, not duplicate | a timestamp or a UUID in the name: the retry lands next to the orphan, every row twice |
| pending rows inside the checkpoint | offsets can move on while rows wait; nothing to re-read from Kafka | flush every checkpoint: 5 s of events per file = thousands of tiny files (ticket T4) |
| 100,000 rows or 60 s | a few MB per file: big enough to read efficiently, small enough to keep RAM flat; 60 s bounds how stale the lake is when traffic is low | size only: a quiet trigger would never write |
| whole file built in memory, then one PUT | S3 makes an object visible only when its upload completes: readers never see half a file | streaming upload: same guarantee from S3, but harder to reason about |
| `--lake-max-pending` → pause partitions | backlog goes to Kafka (built for it) instead of RAM (OOMKill) | keep buffering: OOM; drop rows: silent loss |
| `pause()`, not "stop calling consume()" | not calling poll for > `max.poll.interval.ms` (5 min) makes the client leave the group → rebalance | sleep in the loop: kicked out of the group |
| Chainguard MinIO pinned by **digest** (your choice) | MinIO stopped publishing free images in 2025; a digest is exact bytes, a tag can move | `:latest`: a different binary after any re-pull |
| zstd compression | good ratio, fast to decompress | snappy (faster, bigger), gzip (slower) |
| partition + offset in every row | every row traces back to the exact Kafka message | event_id only: can't check a file against the log |

## The mechanism underneath
- **Parquet is columnar.** A file is split into *row groups*, and inside each row group the values
  are stored column by column, with min/max statistics per column chunk. A reader that wants `mass`
  seeks to the mass chunks and skips the rest. Spec: <https://parquet.apache.org/docs/file-format/>.
- **S3 PUT is atomic per object.** The object appears when the upload completes (for multipart:
  at `CompleteMultipartUpload`). A crash mid-upload leaves nothing visible (an unfinished multipart
  upload is invisible and gets cleaned up). Overwriting a key replaces it as a whole. That's the
  same "all or nothing" our checkpoint gets from `rename()`.
- **Exactly-once across two systems** (Kafka + S3) is impossible to get from either one alone. We
  get *effectively once* from **idempotent writes**: the effect of writing part-3 twice is the same
  as writing it once. Kafka Connect's S3 sink does the same thing (file names from offsets).
  Iceberg/Delta go further: the *catalog* commit is the only thing that makes a file count
  (step 14 starts that).
- **Pause vs. not polling.** librdkafka's `pause()` stops fetching for those partitions, but
  `consume()` keeps the client alive in the group (heartbeats run in a background thread, while
  `max.poll.interval.ms` checks that *you* still call consume). Docs:
  <https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#confluent_kafka.Consumer.pause>.

## Try it
```bash
# Kubernetes (after `just push trigger` + ArgoCD synced the minio app):
just lake-check-k8s                       # files, rows, the 4 checks, MATCH
curl -s http://<node-ip>:30092/lake      # files, rows, pending, next_part, errors, paused
kubectl -n tier0 logs trigger-0 | grep lake:      # "wrote part-00000042 (100,000 rows, 3.4 MB) in 80 ms"
# Look inside one file (pyarrow, from your laptop):
cd trigger && AWS_ACCESS_KEY_ID=tier0 AWS_SECRET_ACCESS_KEY=tier0-lab-only uv run python -c "
import lake; L = lake.Lake('http://<node-ip>:30910', 'tier0', 'dimuons'); f = L.list()[0]
t = L.read(f.path); print(f.path, t.num_rows, 'rows'); print(t.slice(0, 5).to_pandas())"
# Local lab: Start MinIO (its card), then the trigger, send events, then:  just lake-check
```

## Break it
**1. Crash between PUT and checkpoint** (local, scratch topic, takes 2 minutes):
```bash
docker exec redpanda rpk topic create t13 -p 3
docker run -d --name t13-minio -p 29000:9000 -e MINIO_ROOT_USER=tier0 -e MINIO_ROOT_PASSWORD=tier0-lab-only cgr.dev/chainguard/minio server /data
cd ingest && go run . -addr :28090 -topic t13                                   # terminal 1
cd trigger && export AWS_ACCESS_KEY_ID=tier0 AWS_SECRET_ACCESS_KEY=tier0-lab-only
uv run trigger.py --topic t13 --group t13 --addr 127.0.0.1:28092 --checkpoint /tmp/t13.npz --png /tmp/t13.png \
   --s3-endpoint http://localhost:29000 --lake-rows 5000 --lake-age 10 --fresh --fault-crash-after-put 3   # terminal 2
(cd detector-sim && uv run sim.py --rate 0 --limit 45000 --url http://localhost:28090/events)
# terminal 2 dies: "FAULT: kill -9 after PUT part-00000003". Restart it WITHOUT --fresh and the fault flag:
uv run trigger.py --topic t13 --group t13 --addr 127.0.0.1:28092 --checkpoint /tmp/t13.npz --png /tmp/t13.png \
   --s3-endpoint http://localhost:29000 --lake-rows 5000 --lake-age 10
uv run lake_check.py --trigger http://localhost:28092 --s3-endpoint http://localhost:29000
```
**Expect:** the restart logs `overwrote part-00000003: an orphan from a crash before its checkpoint`,
then lake_check: **0 duplicated rows, MATCH**.

**2. MinIO down** (same setup, add `--lake-max-pending 3000` to the trigger):
```bash
docker stop t13-minio; (cd detector-sim && uv run sim.py --rate 0 --start 45000 --limit 15000 --url http://localhost:28090/events)
curl -s localhost:28092/lake          # errors > 0, pending ≈ 3,000, paused: true
docker exec redpanda rpk group describe t13    # TOTAL-LAG grows: the backlog is in Kafka
docker start t13-minio; sleep 20; uv run lake_check.py --trigger http://localhost:28092 --s3-endpoint http://localhost:29000
```
**Expect:** `PUT ... failed, keeping N rows`, then `PAUSED reading Kafka`, lag in the thousands;
after the restart, one slow PUT, `resumed`, MATCH.

| more ways to break it | expect |
|---|---|
| change `lake.key_for` to put `time.time()` in the name, redo drill 1 | lake_check: **duplicated rows** = the orphan's rows. Put it back. |
| swap the order in `flush_lake` (checkpoint, then PUT) and crash in between | rows missing from the bucket: lake_check ③/④ fail. That's data loss. |
| `--lake-rows 100` | thousands of tiny files: watch lake_check get slower (one request per file). That's ticket T4. |
| in k8s, `kubectl -n tier0 delete pvc data-minio-0` (with minio scaled to 0) | the bucket is gone; the checkpoint still says next_part=N → lake_check ① "missing parts". Only a reprocess from Kafka rebuilds it |
| scale minio to 0 in the lab while a replay runs | the MinIO card shows errors, then paused; Grafana "trigger lag" rises; scale back to 1: drains |

## Measured (local drills, 27 Dec 2026)
- 30,000 events → 11,525 rows in 3 files, MATCH (every bin).
- Crash after PUT part-3: the orphan (2,899 rows) was overwritten by a 1,568-row part-3, and the
  rest went into later parts; 45,000 events → 17,031 rows, **0 duplicates**, MATCH.
- MinIO down, cap 3,000: 3 failed PUTs → 3,004 pending → paused; Kafka lag 6,684; first PUT after
  MinIO came back took **4,408 ms** (the trigger loop waited the whole time: the cost of writing
  in-process), then resumed and MATCH.
- Cost of pyarrow: the trigger image grew 569 MB → 833 MB; importing it adds 41 MB of RSS
  (56 → 97 MB at import). Worth it for one dependency that does Parquet and S3.
- Found on the way: 77 of 14,862 pairs had a mass outside 0.25–300 GeV: in the files, in no
  histogram bin. The first lake_check compared totals and failed; it now compares bins.


**On Kubernetes, the full lake (30 Dec 2026):** a fresh reprocess of all 61.9M messages wrote
**159 files, 24,067,843 rows, 1.18 GB** (zstd, mass as float64), ~150k rows and 5–8 MB per file,
each PUT 150–550 ms, at ~40k messages/s. `just lake-check-k8s`: all checks pass, also after the
laptop was rebooted (every pod restarted once, nothing re-written).

## Check
1. The trigger crashed after the PUT of part-7 but before the checkpoint. Walk through the restart.
   Why is there no duplicate, and what *exactly* would make one appear?
2. Why is "checkpoint first, PUT second" worse than an orphan file? What is lost, and could the
   ledger see it?
3. MinIO is down for 30 minutes during a replay. Where are the events at minute 29: RAM, checkpoint,
   Kafka? What limits how long MinIO can be down before we actually lose data?

## Files
`trigger/lake.py` · `trigger/trigger.py` (`flush_lake`, `lake_due`, backpressure) · `trigger/lake_check.py` ·
`deploy/minio/minio.yaml` · `deploy/apps/minio.yaml` · `deploy/tier0/trigger.yaml` (env) · `compose.yaml` (minio)

# 19 · D3: tests that guard the guarantees

## Slowly, step by step

```mermaid
flowchart LR
    G1["validation rules<br/>(12 cases)"]:::ing --> GO{{"go test -race<br/>ingest"}}:::ing
    G2["HTTP answers<br/>202 · 400 · 413"]:::ing --> GO
    G3["fault switch<br/>(ledger self-test)"]:::ing --> GO
    P1["physics: Z at 91.2 GeV"]:::trg --> PY{{"pytest<br/>trigger"}}:::trg
    P2["dedupe · offsets<br/>checkpoint round trip"]:::trg --> PY
    P3["lake: name = seq<br/>mass stays in its bin"]:::lake --> PY
    P4["ledger reconcile<br/>known faults"]:::led --> PY
    P5["catalog UPSERT<br/>real Postgres"]:::cat --> PY
    GO --> CI["GitHub Actions<br/>every push"]:::ok
    PY --> CI
    classDef ing fill:#ffe8d9,stroke:#f47230,stroke-width:2px,color:#5a2300
    classDef trg fill:#dcf5dc,stroke:#008a17,stroke-width:2px,color:#063d0c
    classDef lake fill:#fbe0ec,stroke:#b8326f,stroke-width:2px,color:#4d0f2b
    classDef led fill:#f7ead0,stroke:#9a6400,stroke-width:2px,color:#3d2800
    classDef cat fill:#dde9f6,stroke:#2f6fb0,stroke-width:2px,color:#0d2a4a
    classDef ok fill:#dcf5dc,stroke:#0a9a20,stroke-width:2px,color:#063d0c
```

1. **What the tests are for:** not "coverage". Each test guards one promise the project makes:
   no event counted twice, a restart resumes where it stopped, the lake holds exactly what was
   counted, the ledger's numbers are exact.
2. **Unit tests run in seconds without any infrastructure.** Kafka messages are faked (a small
   `FakeMsg` class), Parquet is written to memory, HTTP is called through `httptest`.
3. **One thing is not faked: Postgres.** An UPSERT is the database's behaviour; a mock would only
   test the mock. Those 3 tests run against a real Postgres (a container locally, a service in CI)
   and skip when there is none.
4. **Testing the tests:** each important test was checked by planting the bug it guards against
   and watching it fail (below). Same idea as the ledger's self-test: a checker that never fails
   proves nothing.
5. **CI runs everything on every push** (`.github/workflows/tests.yml`).

## What we built
| file | guards |
|---|---|
| `ingest/event_test.go` | every validation rule, one table row each (12 cases) |
| `ingest/main_test.go` | 202 / 400 / 413, unknown fields allowed, counters follow answers, the drop fault is deterministic |
| `trigger/tests/test_physics.py` | a back-to-back pair = 91.2 GeV, the textbook formula, order of muons, bins |
| `trigger/tests/test_trigger.py` | dedupe, next-offset per partition, poison messages move the offset, lake rows carry partition/offset/float64 mass, checkpoint round trip, wrong-topic checkpoint refused, pre-step-13 checkpoints |
| `trigger/tests/test_lake.py` | file name = seq only, masses on bin edges survive Parquet, proof that float32 would fail |
| `trigger/tests/test_ledger.py` | exact numbers for known faults, across chunk boundaries |
| `trigger/tests/test_api.py` | cut rounding (cache keys), bad cuts rejected |
| `trigger/tests/test_catalog.py` | rewrite after a crash replaces the row (`writes=2`), offsets recorded, rows ahead of the checkpoint hidden |
| `.github/workflows/tests.yml` | both suites on every push, Postgres as a service container |

## Decisions
| decision | why | alternative (rejected) |
|---|---|---|
| test the guarantees, not every line | a test is worth its upkeep when it would catch a bug that costs data | coverage targets: tests of getters that never fail |
| fake Kafka messages, real Postgres | `apply_batch` only calls 4 methods on a message: trivially faked. An UPSERT's conflict handling is Postgres's, not ours | mock the database: the test passes even if the SQL is wrong |
| catalog tests skip without `TEST_PG_DSN` | `just test` stays instant and needs nothing; CI and `just test-pg` run them | always require Postgres: nobody runs the tests |
| one table per test (random name, dropped after) | tests never see each other's rows, even in parallel | a shared table: order-dependent failures |
| `go test -race` in CI | the handler runs on many goroutines; the race detector finds unsynchronised access | no race detector: data races show up only under load |
| pytest in a dev dependency group | not installed in the Docker image (`uv sync --no-dev`) | in the main dependencies: a bigger image for nothing |
| plant each bug once (mutation check) | proves the test can fail, and fails for the right reason | trust a green run |

## Testing the tests (measured, 30 Dec 2026)
| planted bug | caught by |
|---|---|
| dedupe removed (`if False and state.seen[eid]`) | `test_duplicates_are_counted_once` |
| mass stored as float32 again | `test_parquet_round_trip_keeps_every_mass_in_its_bin` |
| a timestamp in the file name | `test_file_name_is_only_the_sequence_number` |
| offset stored as `m.offset()` instead of `+ 1` | `test_offsets_are_next_to_read_per_partition`, `test_bad_messages_…` |

Results: Go 4 tests / 22 sub-tests pass (also with `-race`); Python 27 pass with Postgres
(24 + 3 skipped without), in ~3 s.

## Try it
```bash
just test         # Go + Python, no infrastructure (catalog tests skip)
just test-pg      # + the catalog tests against a throwaway Postgres container
cd trigger && uv run pytest -v -k dedupe          # one test by name
cd ingest && go test -run 'TestValidate/pt_zero' -v
```

## Break it
Plant a bug and predict which test fails *before* running: e.g. in `trigger.py` change
`state.offsets[m.partition()] = m.offset() + 1` to `m.offset()`, run `just test`, then put it back.
Then try one the tests **don't** catch: e.g. swap the order in `flush_lake()` (checkpoint before
PUT). No unit test fails. Why? (It lives inside `main()` and needs Kafka + MinIO: that's the gap
the drills in pages 15 and 16 cover, and what an integration test would add.)

## Check
1. Why is the catalog tested against a real Postgres but Kafka messages are faked?
2. What does it prove when a test fails on a planted bug, that a green run alone doesn't?
3. Name one guarantee of this pipeline that no test here protects, and how you'd test it.

## Files
`ingest/*_test.go` · `trigger/tests/` · `.github/workflows/tests.yml` · `justfile` (test, test-pg)

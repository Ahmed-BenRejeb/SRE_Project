# Event message (v1)

One JSON object per collision. It is the same at every hop: detector-sim → ingest → Redpanda
(`raw-events`) → trigger.

```json
{"v":1,"dataset":"cms2012bc_dimu","event_id":1,"sent_at_ns":1797894651510989664,
 "muons":[{"pt":10.53849,"eta":-0.42778006,"phi":-0.2747921,"charge":1},
          {"pt":16.327097,"eta":0.34922507,"phi":2.5397813,"charge":-1}]}
```

| field | type | meaning |
|---|---|---|
| `v` | int | Schema version, `1`. Bump on any change a v1 reader can't handle |
| `dataset` | string | Which source file. `cms2012bc_dimu` = `Run2012BC_DoubleMuParked_Muons.root` |
| `event_id` | int64 | Entry number in that file, `0 … 61,540,412`. Deterministic: a replayed event keeps its ID |
| `sent_at_ns` | int64 | Unix time in nanoseconds, stamped by detector-sim right before sending |
| `muons` | list | 0 or more muons. `len(muons)` replaces the file's `nMuon` |
| `muons[].pt` | float | Transverse momentum, GeV, > 0 |
| `muons[].eta` | float | Pseudorapidity (direction along the beam). Not range-limited: real muons in this file reach η = ±9.3 |
| `muons[].phi` | float | Azimuthal angle around the beam, −π … π |
| `muons[].charge` | int | +1 or −1 |

## Decisions

- **Identity is `(dataset, event_id)`.** It is deterministic so that duplicates (retries, replays
  after a crash) can be detected by ingest and counted by the ledger. A random UUID per send would
  make every replay look new. Real CMS uses (run, luminosity block, event number), which this
  file doesn't have.
- **Dropped `Muon_mass`.** It is a constant (0.10566 GeV, the muon mass), not a measurement.
  Consumers use the constant.
- **Dropped `nMuon`.** It always equals `len(muons)`, so carrying it only invites disagreement.
- **Floats are written at float32 precision** (the file's precision): `10.53849`, not
  `10.538490295410156`. The extra digits are noise from converting float32 to float64.
- **`sent_at_ns` is for end-to-end latency** (trigger time − `sent_at_ns`). It only works when the
  sender and receiver clocks agree. Same laptop: fine. Different machines: clock skew goes straight
  into the measurement.
- **`v` exists because messages outlive code.** Redpanda keeps old messages after a new trigger
  is deployed, so a reader must be able to tell which format it holds. Rule: *adding* an optional
  field keeps `v`; renaming, removing or changing the meaning of a field bumps it, and readers
  reject versions they don't know rather than guessing.

## Size

215 bytes per event in compact JSON (257 bytes in the file's raw layout), for about 40 bytes of
actual numbers. 61.5M events ≈ 13.2 GB on the wire. That's OK for now, because JSON is readable
with `jq` and `rpk`. At 100× it's a candidate for Avro/Protobuf plus compression.

## What ingest should reject (used from step 4 on)

Unknown `v` · missing or wrongly typed field · `event_id < 0` · `charge ∉ {−1, +1}` · `pt ≤ 0` · `phi` outside
[−π, π] · NaN or infinity anywhere. An event with 0 muons is **valid**: the detector really
recorded it, and the trigger will simply not select it.

Accept, don't reject: **unknown fields** (they may be a newer optional field, see `v`), `eta` of any
finite value, and `phi` up to ±π plus float32 rounding. Measured on 5M real events, an `eta` limit of
±2.5 would drop 7,303 real events and a `phi` limit of ±3.14 would drop 5,867.

# Tier-0 SLOs (T00.5)

> **Status: targets decided by Ahmed on 30 Dec 2026** (from the measurements below). The reasons are
> the ones he picked; rewrite them in your own words before an interview.

## Decided
| # | SLO | Target | Status today |
|---|---|---|---|
| 1 | Completeness | **0 lost** per run (ledger, settled) | met: full replay 0 lost |
| 2 | Freshness | **p99 < 2 s**, decided as *fix first* | **met after the fix** (incident 004): p99 99 ms at 2k/s, 235 ms at 5k/s (was 2.46 s / 1.76 s) |
| 3 | Ingest availability | **≥ 99.9 %** over 28 days: room for today's un-drained rollouts and Redpanda restarts; 99.99 % would require T08 first | met: 99.9998 % on the replay |
| 4 | Ingest latency | **p99 < 50 ms** over 28 days: 10× today's ~5 ms, so it fires on real trouble (stalls, starvation), not noise | met: p99 ~5 ms |

An **SLI** is a measured number users care about. An **SLO** is a target for it over a window.
The gap to 100% is the **error budget**: what deploys and experiments may spend. T13 turns these
into multi-window burn-rate alerts.

| # | SLO | SLI (how it's measured) | Target (proposed) | Window |
|---|---|---|---|---|
| 1 | **Completeness** | ledger report: `lost_end_to_end` for a run's event_id range, once settled | **0 lost** | per run |
| 2 | **Freshness** | `trigger_event_age_seconds`: now − `sent_at_ns` when the trigger counts an event | **p99 < 2 s** at steady load (≤ 5k events/s) | 28 days |
| 3 | **Ingest availability** | `ingest_requests_total`: 202 / (all valid requests: 202 + 503) | **≥ 99.9 %** | 28 days |
| 4 | **Ingest latency** | `ingest_request_duration_seconds`: p99 of POST /events | **p99 < 50 ms** | 28 days |

## Why these numbers (proposals)

1. **Completeness = 0 lost.** The product is a physics histogram that must equal the offline one
   bin for bin. A lost event is a wrong result, not a slow one, so there is no budget here: any
   loss is an incident. Duplicates are allowed in Kafka (at-least-once) because the trigger dedupes
   by event_id; they are tracked, not budgeted.
2. **Freshness p99 < 2 s.** Measured: p50 0.43 s *during a full-speed replay* (a backlog, the worst
   case). A shift crew watching a live plot notices delays of seconds, not milliseconds; the trigger
   checkpoints every 5 s, so "a few seconds" is the natural scale.
   **Measured (30 Dec 2026, local rig, steady load, 60 s each):** 2,000 events/s → p50 347 ms,
   p99 ≈ 2.1 s; 5,000 events/s → p50 390 ms, p99 ≈ 1.8 s (p99 interpolated inside the 1–2.5 s
   bucket: "between 1 and 2.5 s, near 2"). **So 2 s would already be breached at 2k/s.** Open
   question before choosing: where does a 350 ms median come from, when ingest takes < 1 ms?
   (Median 347 ms at 2k/s vs 390 ms at 5k/s: about the same.)
3. **Availability 99.9 %.** = 43 minutes of failed requests per 28 days. Measured: a rolling update of
   ingest under ~10k events/s lost 23 requests (T08's "before"); a Redpanda restart gives 503s for
   its restart time. 99.9 % leaves room for a few such events per month; 99.99 % (4 min) would
   forbid any un-drained deploy, which is T08's goal, not today's reality.
4. **Latency p99 < 50 ms.** Measured: with acks=all, about 0.5 ms per request at 1 connection and
   ~1 ms average at 16 connections (laptop, oha). 50 ms is far above normal, so breaching it means
   something is really wrong (Redpanda stalled, CPU starved), not ordinary noise.
   **Measured (30 Dec 2026, local rig, d2 × 16):** p99 4.9–5.0 ms at 2k and 5k events/s, p50
   0.6–0.8 ms. During the full replay, two Redpanda write stalls (~1 s, ~6 s) are what a p99 SLO
   would actually catch (incident 002).

3b. **Availability, measured on the full replay:** 80 failed of 38,108,001 sent in the last
   session = 99.9998 % (all 80 inside two Redpanda stalls, 21:09 and 21:12 UTC).

## The ledger's own cost (T00.5 constraint: < 10 % added ingest latency)
Measured (30 Dec 2026, local rig, 120,000 events per run at ~3,850/s, alternating):
ledger OFF p99 4.55 / 4.24 ms, ledger ON p99 4.29 / 3.23 ms; p50 0.64–0.73 ms in all runs. No
measurable cost (differences smaller than OFF-vs-OFF noise): the ledger is a separate consumer
group reading message keys, never in ingest's request path.

## Error budget policy (proposal)
- Budget left: deploy and experiment freely.
- Budget exhausted (e.g. availability < 99.9 % over 28 days): freeze feature work, fix the cause
  (T08 zero-error deploys, T01 load shedding) until it recovers.
- Completeness breach: always an incident with a journal in `incidents/`.

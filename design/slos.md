# Tier-0 SLOs (T00.5) — DRAFT

> **Status: draft written from measurements; Ahmed decides the targets.** Each "why" is a proposal
> to argue with. Rewrite the reasons in your own words before an interview.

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
   checkpoints every 5 s, so "a few seconds" is the natural scale. *To do: measure p99 at a steady
   2k–5k events/s before fixing this number.*
3. **Availability 99.9 %.** = 43 minutes of failed requests per 28 days. Measured: a rolling update of
   ingest under ~10k events/s lost 23 requests (T08's "before"); a Redpanda restart gives 503s for
   its restart time. 99.9 % leaves room for a few such events per month; 99.99 % (4 min) would
   forbid any un-drained deploy, which is T08's goal, not today's reality.
4. **Latency p99 < 50 ms.** Measured: with acks=all, about 0.5 ms per request at 1 connection and
   ~1 ms average at 16 connections (laptop, oha). 50 ms is far above normal, so breaching it means
   something is really wrong (Redpanda stalled, CPU starved), not ordinary noise. *To do: measure
   p99 in the cluster under load (Grafana "Ingest latency").*

## Error budget policy (proposal)
- Budget left: deploy and experiment freely.
- Budget exhausted (e.g. availability < 99.9 % over 28 days): freeze feature work, fix the cause
  (T08 zero-error deploys, T01 load shedding) until it recovers.
- Completeness breach: always an incident with a journal in `incidents/`.

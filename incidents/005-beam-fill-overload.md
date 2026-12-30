# 005 — Beam fill: a burst at 3× capacity

- **Ticket:** T01
- **Date(s):** 31 Dec 2026 –
- **Time spent:** (in progress)

> Drafted by Claude from what happened in the session. **Ahmed: rewrite "Root cause" and "The
> 2-minute version" in your own words.**

## Prediction (write BEFORE reproducing)
Ahmed, 31 Dec 2026, before the first fill: **"sim timeouts, events lost"**: ingest queues requests,
latency climbs past the sender's 5 s timeout, the sender gives up, and the ledger shows losses.

## Setup (measured first, as the ticket asks)
Where: namespace **tier0-load** (a kustomize overlay of tier0 with its own topic `raw-events-load`,
NodePorts 31090/31092/31093, no lake), so the fills use fresh event_ids and never touch the proven
full-replay state.

What ingest sustains (1 pod, 1 Redpanda broker, laptop; `sim --rate 0 | d2 -workers N`, 200k–300k
events per step, latency from ingest's own histogram via `tools/promhist.py`):

| connections | throughput | p50 | p99 |
|---|---|---|---|
| 8 | 2,685/s | | |
| 16 | 4,940/s | | |
| 32 | 6,056–6,307/s | 3.2 ms | 18.1 ms |
| 64 | 8,327–9,933/s | 3.7 ms | 18.4 ms |
| 128 | 10,541/s | 6.3 ms | 25.0 ms |
| 256 | 14,420/s | 8.7 ms | 38.5 ms |
| 512 | **16,318/s** | 16.3 ms | **49.2 ms** (≈ the 50 ms SLO) |
| 1,024 | 15,180/s (lower) | 24.9 ms | 97.1 ms |

**Sustained ≈ 16,000 events/s** within the latency SLO. Past 512 connections, more concurrency
only adds queueing (Little's law: in-flight = throughput × latency; throughput stopped growing, so
latency grew instead). Ingest memory 22 Mi → 89 Mi at 1,024 connections (limit 256 Mi). The sim
alone produces ~47,600 events/s, so the load generator was not the limit.

**The fill:** baseline 2,000/s, burst **48,000/s (3 × 16k)** for 90 s. Two sims with separate id
ranges (one tops out at ~47k/s), each into d2 (2,048 workers, 200,000-event buffer, 5 s request
timeout, no retries). Script: `drills/t01/fill.sh` (same script for before and after).

## Symptom
(to fill in from the "before" run)

## Impact
(to fill in: ledger lost, failed requests, restarts, max lag, drain time)

## Timeline
| Time | What I saw / did |
|---|---|

## Hypotheses
| # | Hypothesis | How I tested it | Result |
|---|---|---|---|
| 1 | (Ahmed's prediction) sender timeouts → events lost | before run + ledger | |

## Root cause

## Fix

## Evidence
| Metric | Before | After |
|---|---|---|

## What breaks at 100×

## Gaps (from interviewer mode)

## The 2-minute version

# 004 — Freshness: a 0.5 s batch wait and a 2 s plot stall

- **Ticket:** T00.5 (freshness SLO)
- **Date(s):** 30 Dec 2026
- **Time spent:** one session (~1.5 h of measurement)

> Drafted by Claude from what happened in the session. **Ahmed: rewrite "Root cause" and "The
> 2-minute version" in your own words** (and "What I'd ask an interviewer" when you add it).

## Prediction (write BEFORE reproducing)
None written: this wasn't a planned drill. It came out of measuring the freshness SLI for the
first time, to choose the SLO target. The draft target was p99 < 2 s, set from one number taken
during a replay.

## Symptom
At a steady, modest load (2,000 events/s, far below what the pipeline handles), events showed up
in the histogram ~350 ms after they were sent (median), and ~2 s for the slowest 1 %. Ingest
itself answered in < 1 ms. Something after Kafka was adding a third of a second to a typical
event.

## Impact
- Freshness SLO as drafted (p99 < 2 s): **breached at 2k events/s** (p99 ≈ 2.1–2.5 s).
- Every event waited ~0.3 s longer than needed; the slowest 1 % waited ~2 s.
- No data lost or wrong: this is a latency problem only (ledger and histogram unaffected).

## Timeline
| Time (local) | What I saw / did |
|---|---|
| 18:40 | First freshness measurement, local rig: 2k/s → p50 347 ms, p99 ≈ 2.1 s; 5k/s → p50 390 ms, p99 ≈ 1.8 s |
| ~19:00 | Hypothesis (Ahmed): the `consume()` batching wait. Prediction: a 0.05 s timeout drops the median well under 100 ms |
| 19:05 | Experiment, 4 variants × 120k events at 2k/s: A today, B timeout 0.05 s, C timeout 0.05 s + no PNG, B repeated |
| 19:13 | Median 326 → 33 ms with the short timeout (hypothesis 1 confirmed); **p99 unchanged** (2.46 → 2.44 s) |
| 19:15 | Without plot drawing: **p99 96 ms**. The tail is the plot |
| 19:35 | Fix (short timeout + plot in a separate process), measured again with defaults, plot on |

## Hypotheses
| # | Hypothesis | How I tested it | Result |
|---|---|---|---|
| 1 | Median: `consume(num_messages=5000, timeout=0.5)` waits for 5,000 messages or 0.5 s; at 2k–5k/s it never fills, so every batch waits the full 0.5 s | `--poll-timeout 0.05`, same load | ✅ p50 326 → 33 ms. p99 unchanged, so not the tail |
| 2 | Tail: something in the same loop blocks consumption for seconds now and then (candidates: the PNG redraw every 10 s, the checkpoint fsync every 5 s) | turn the PNG off (`--png-every 1e9`), checkpoint still on | ✅ PNG: p99 2.44 s → 96 ms. The checkpoint stayed on in that run, so it isn't the tail |
| (draft) | A wrong fact on the way: Claude's hint said the median was *higher* at the lower rate. It wasn't (347 ms at 2k/s, 390 ms at 5k/s). Corrected before the experiment | re-read the numbers | ❌ (the hint, not the hypothesis) |

## Root cause
*(Ahmed: rewrite.)* Two separate waits in the trigger's single-threaded main loop.
1. **The batch wait (the median).** `consume(num_messages=5000, timeout=0.5)` returns when it has
   5,000 messages *or* when 0.5 s has passed. It was tuned for replays (batches fill instantly at
   40k/s). At a few thousand events/s a batch never fills, so each one closes on the timeout, and an
   event arriving at a random moment waits on average half of that, plus processing.
2. **The plot stall (the tail).** Every 10 s the same loop redrew the matplotlib PNG, which takes
   ~2 s. Nothing is consumed during that time, so the events that arrive in it wait up to 2 s. At
   10 s intervals that's roughly the slowest 10–20 % of a window being late by up to 2 s, which puts
   the p99 at ~2 s. The code comment said drawing "never blocks the consumer for long". It did.

## Fix
- `--poll-timeout` default 0.5 → **0.05 s**. At high rates batches still fill (up to 5,000); at low
  rates an event no longer waits half a second. Cost: waking up 20×/s when idle (negligible).
- The plot is drawn in a **separate process** (`ProcessPoolExecutor`, one worker, `spawn`): the
  loop copies the histogram (24 KB), hands it over and goes back to consuming; if the previous plot
  isn't finished, that round is skipped. Not a thread: matplotlib holds the GIL while rendering.
  Not `fork`: forking a process with live Kafka client threads can copy a held lock into the child.
- Alternatives considered: drop the PNG (the lab and Grafana use `/histogram` JSON, but the
  README image and `/plot.png` use it); draw on demand in the HTTP thread (same GIL problem).

## Evidence
| Metric (local rig, 120k–300k events, steady load) | Before | After |
|---|---|---|
| event age p50 at 2,000/s | 326 ms | **31 ms** |
| event age p99 at 2,000/s | 2,460 ms | **99 ms** |
| event age p50 at 5,000/s | 390 ms | **42 ms** |
| event age p99 at 5,000/s | 1,763 ms | **235 ms** |
| full-speed catch-up, 480k messages | 9.0 s | 7.2 s (not slower) |
| plots drawn during the run | yes | yes (14), plotter process exited cleanly |

p99 values are interpolated inside histogram buckets (0.05–0.1 s, 0.1–0.25 s, 1–2.5 s).

## What breaks at 100×
- At 100× the rate, batches fill long before the timeout, so the batch wait disappears by itself;
  the per-batch work (parse JSON in Python, numpy) becomes the limit, and the single trigger
  process with it. That is T01's problem (scaling consumers on lag).
- A plot of a bigger histogram, or many plots, would back up the single plotter: rounds get
  skipped (by design). Freshness of the *picture* degrades, freshness of the *counts* doesn't.

## Gaps (from interviewer mode)
*(Fill in after an interviewer-mode session.)*

## The 2-minute version
*(Ahmed: rewrite.)* When I first measured freshness, events took ~350 ms to reach the histogram
even at low load, and the slowest 1 % took 2 s, although ingest answered in under a millisecond.
My hypothesis was the consumer's batching: it waited up to 0.5 s to collect 5,000 messages, which
at low rates never happens. A 0.05 s timeout cut the median ten times, but the p99 didn't move, so
there was a second cause: redrawing the plot in the same loop froze consumption for 2 s every 10 s.
Moving the drawing to a separate process took the p99 from 2.5 s to 0.1 s. Lessons: the tail and
the median can have different causes; measure them separately, and don't trust a code comment that
says something is cheap.

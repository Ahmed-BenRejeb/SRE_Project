# 12 · Metrics: Prometheus and Grafana

## What we built
- `/metrics` in ingest (Go `client_golang`), trigger and ledger (Python `prometheus_client`);
  Redpanda has its own (`/public_metrics`).
- **kube-prometheus-stack** via ArgoCD (`deploy/apps/monitoring.yaml`): Prometheus, Grafana, the
  Prometheus Operator, kube-state-metrics, node-exporter. Trimmed: no Alertmanager, 2 days retention.
- **ServiceMonitors** (`deploy/observability/`) and the **Tier-0 dashboard** (JSON in git).
Slides: lab → **Step 12 · metrics**.

## The mechanism
Prometheus **pulls**: every 5–15 s it GETs `/metrics` from **each pod** and stores each number as
a time series. A ServiceMonitor says what to scrape; the Operator turns it into Prometheus config.
Grafana only asks Prometheus questions (PromQL) and draws the answers.

| type | example | how to graph it |
|---|---|---|
| counter (only goes up, resets on restart) | `ingest_requests_total{code="202"}` | `rate(x[1m])` = per second; rate handles resets |
| gauge (up and down) | `trigger_state{what="events"}`, consumer lag | as is |
| histogram (bucket counts) | `ingest_request_duration_seconds` | `histogram_quantile(0.99, sum by (le) (rate(x_bucket[1m])))` = p99 |

The trigger's state totals are **gauges** on purpose: they come back from the checkpoint after a
restart, and as counters that jump would look like a reset and make a huge fake spike.
`trigger_event_age_seconds` = now − `sent_at_ns`: the **end-to-end latency** (freshness).

## Try it
```bash
kubectl --context k3d-dev -n monitoring get secret monitoring-grafana -o jsonpath='{.data.admin-password}' | base64 -d; echo
# Grafana  http://172.28.0.5:30300  (admin / that password) → dashboard "Tier-0 pipeline"
# Prometheus http://172.28.0.5:30900 → Status → Targets (ingest, trigger, ledger, redpanda should be UP)
curl -s http://172.28.0.5:30090/metrics | grep '^ingest_'
curl -s http://172.28.0.5:30900/api/v1/query --data-urlencode 'query=sum(rate(ingest_requests_total{code="202"}[1m]))'
```

## Break it (with d2 × 16 running into the cluster)
| do this | expect on the dashboard |
|---|---|
| ☠ kill -9 ingest | "Ingest responses by status code" shows a dip; "Pod restarts (1 h)" goes to 1 (red); ingest target briefly DOWN in Prometheus |
| scale the trigger to 0 for 1 minute, then back | "Consumer lag" climbs, then drains; "End-to-end latency" p99 jumps (events wait in Kafka) |
| stop the sender | events/s lines drop to 0 together; lag stays ~0 |
| compare "request p99" with "waiting for Redpanda p99" | nearly equal → ingest's time is spent waiting for the ack |

## Measured
End-to-end latency p50 0.43 s during a full-speed replay · checkpoint writes: most ~40 ms, but
5 of 83 took > 2.5 s while Redpanda was writing heavily (a shared-disk tail, hypothesis) ·
a rolling update of ingest under ~10k events/s lost 23 requests (T08's "before").

## Check
1. Why is `trigger_state{what="events"}` a gauge and not a counter?
2. Why does p99 matter more than the average latency?
3. Why does the lag graph look like a saw-tooth even when the trigger keeps up?

## Files
`ingest/metrics.go` · `trigger/trigger.py` (metrics section) · `deploy/apps/monitoring.yaml` ·
`deploy/observability/` (ServiceMonitors, dashboard)

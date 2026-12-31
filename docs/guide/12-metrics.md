# 12 · Metrics: Prometheus and Grafana

## Slowly, step by step

```mermaid
flowchart LR
    SM["ServiceMonitor<br/>(what to scrape)"]:::k8s --> OP["Prometheus Operator"]:::k8s
    OP -->|"writes config"| PR[("Prometheus<br/>time series")]:::bad
    PR -->|"GET /metrics<br/>every 5 s"| I["ingest pods"]:::ing
    PR --> T["trigger"]:::trg
    PR --> L["ledger"]:::led
    PR --> R["redpanda"]:::kaf
    GR["Grafana<br/>dashboard"]:::sim -->|"PromQL"| PR
    classDef sim fill:#dbeafe,stroke:#257de0,stroke-width:2px,color:#0b2a55
    classDef ing fill:#ffe8d9,stroke:#f47230,stroke-width:2px,color:#5a2300
    classDef kaf fill:#d5f5ec,stroke:#00a383,stroke-width:2px,color:#00392c
    classDef trg fill:#dcf5dc,stroke:#008a17,stroke-width:2px,color:#063d0c
    classDef led fill:#f7ead0,stroke:#9a6400,stroke-width:2px,color:#3d2800
    classDef k8s fill:#e9e3ff,stroke:#6a4ce2,stroke-width:2px,color:#24135c
    classDef file fill:#e6e9f1,stroke:#5b6b8c,stroke-width:2px,color:#1d2433
    classDef bad fill:#fde2e2,stroke:#dc3c3d,stroke-width:2px,color:#5c0c0c
    classDef ok fill:#dcf5dc,stroke:#0a9a20,stroke-width:2px,color:#063d0c
```

1. **Each program keeps a few numbers in memory:** requests answered, events counted, how long things took. It shows them as plain text at `/metrics`.
2. **Prometheus visits every pod every few seconds** and writes each number down with the time: a time series. Our programs never send anything themselves.
3. **ServiceMonitors** tell Prometheus which pods to visit. The Operator turns them into Prometheus configuration automatically.
4. **Three kinds of numbers:** counters only grow (graph their *rate*), gauges go up and down (graph them as they are), histograms count durations in buckets (so you can ask for the 99th percentile).
5. **Grafana** asks Prometheus questions and draws the answers: events per second at each hop, lag, latency, memory per pod.
6. **The most useful single number:** the event age when the trigger counts it (now − `sent_at_ns`). That's how fresh the live plot is.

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
# Grafana  http://<node-ip>:30300  (admin / that password) → dashboard "Tier-0 pipeline"
# Prometheus http://<node-ip>:30900 → Status → Targets (ingest, trigger, ledger, redpanda should be UP)
curl -s http://<node-ip>:30090/metrics | grep '^ingest_'
curl -s http://<node-ip>:30900/api/v1/query --data-urlencode 'query=sum(rate(ingest_requests_total{code="202"}[1m]))'
```


## Local and Kubernetes
Same check, two ways. **Local** = `just lab` (processes on your laptop, Redpanda in Docker). **Kubernetes** = `just lab-k8s` (pods in k3d; from your laptop only NodePorts work: `<node-ip>` from `kubectl get nodes -o wide`). Ports: see page 00.

| what | local | Kubernetes |
|---|---|---|
| raw metrics | `curl -s localhost:8090/metrics`, `localhost:8092/metrics`, `localhost:8093/metrics` | same paths on `<node-ip>:30090 / 30092 / 30093` |
| dashboards, history | none locally (only the lab's live charts) | Grafana `http://<node-ip>:30300`, Prometheus `http://<node-ip>:30900` |
| quantiles of one test window, no Prometheus | `python3 tools/promhist.py snap http://localhost:8090/metrics ingest_request_duration_seconds` | same URL with `<node-ip>:30090` |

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

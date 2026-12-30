package main

// Prometheus metrics (step 12).
//
// How it works: Prometheus *pulls*. Every few seconds it sends GET /metrics to each ingest pod and
// stores every number it gets back as a time series (value over time). Grafana then queries
// Prometheus to draw graphs. Ingest itself never pushes anything; it only keeps numbers in memory.
//
// Naming conventions (Prometheus best practice):
//   - counters end in _total and only ever go up (they reset to 0 when the process restarts;
//     Prometheus's rate() function detects the reset and handles it);
//   - durations are in seconds and end in _seconds;
//   - labels (like code="202") split one metric into series you can filter or group by.
//     Keep label values few: one series per value, so never put an event_id in a label.

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Latency buckets, in seconds: 0.5 ms up to 5 s. A request is counted in every bucket whose upper
// bound is >= its duration, so Prometheus can later estimate percentiles from the counts.
var latencyBuckets = []float64{.0005, .001, .002, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5}

// `var ( ... )` declares several package-level variables at once. They are created when the
// program starts, before main() runs.
var (
	// promauto.New... creates the metric AND registers it in the default registry, which is what
	// promhttp.Handler() (GET /metrics) prints. A CounterVec is a family of counters: one per value
	// of the "code" label (202, 400, 413, 503).
	requests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ingest_requests_total",
		Help: "POST /events requests, by HTTP status code.",
	}, []string{"code"})

	// A histogram: counts of requests per latency bucket, plus their sum and count. In Grafana:
	//   histogram_quantile(0.99, sum by (le) (rate(ingest_request_duration_seconds_bucket[1m])))
	// = the p99 latency over the last minute.
	requestSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "ingest_request_duration_seconds",
		Help:    "Time from receiving a POST /events to sending the response, by HTTP status code.",
		Buckets: latencyBuckets,
	}, []string{"code"})

	// Only the wait for Redpanda's ack. Comparing it with requestSeconds shows where the time goes:
	// if the two are almost equal, ingest is waiting on Redpanda, not doing its own work.
	// Fault injection (testing only): how many events were deliberately dropped or duplicated.
	faults = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ingest_faults_injected_total",
		Help: "Events deliberately dropped or duplicated by the -fault-* flags (should be 0 in normal runs).",
	}, []string{"kind"})

	produceSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "ingest_produce_duration_seconds",
		Help:    "Time spent in ProduceSync waiting for Redpanda's acknowledgement (acks=all).",
		Buckets: latencyBuckets,
	})

	// T01 load shedding: requests refused at the door because -max-inflight were already being served.
	shed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "ingest_shed_total",
		Help: "Requests answered 503 + Retry-After at once because -max-inflight requests were in progress.",
	})
	// How many requests are inside the handler right now (waiting for Redpanda, mostly).
	// Little's law: in-flight = arrival rate x time per request. If Redpanda slows down, this grows.
	inflight = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "ingest_inflight_requests",
		Help: "POST /events requests currently being handled.",
	})
)

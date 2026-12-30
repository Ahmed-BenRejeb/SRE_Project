// ingest: receives v1 events over HTTP, validates them, and produces them to Redpanda (Kafka API).
// It answers 202 only after Redpanda has acknowledged the event (acks=all), so a 202 means
// "stored in the log", not just "received". Run with -brokers "" for the old count-only mode.
//
// Endpoints:
//
//	POST /events   one event as JSON            -> 202 stored · 400 invalid · 413 too big · 503 not stored
//	GET  /stats    counters as JSON (tools/lab)
//	GET  /metrics  Prometheus metrics (step 12, see metrics.go)
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kgo"
)

// stats holds the counters shown by GET /stats.
// Every request runs in its own goroutine (Go's lightweight thread), and many run at the same
// time, so the counters must be atomic: a plain `accepted++` from many goroutines at once loses
// increments (a data race). atomic.Int64 does the read-add-write as one indivisible step.
type stats struct {
	accepted      atomic.Int64 // 202: valid, and (with Kafka) acknowledged by Redpanda
	rejected      atomic.Int64 // 400: bad JSON or failed validation
	tooLarge      atomic.Int64 // 413
	produceFailed atomic.Int64 // 503: valid, but Redpanda did not confirm in time
	shed          atomic.Int64 // 503 + Retry-After: refused at the door (T01), the event was NOT stored
}

// server bundles everything the HTTP handlers need. The handlers are methods on *server
// (see `func (s *server) ...` below), so they can all reach the same stats and Kafka client.
type server struct {
	stats   stats
	print   bool
	started time.Time
	kafka   *kgo.Client // a pointer; nil means count-only mode (-brokers "")
	topic   string
	timeout time.Duration // how long a request may wait for Redpanda's ack

	// Fault injection, for testing the ledger (T00.5). 0 = off (the default).
	// Deterministic on purpose, so the test knows exactly how many events are affected:
	// dropEvery=100 -> every event_id divisible by 100 (1%) gets a 202 but is NOT stored (a silent-loss bug);
	// dupEvery=200  -> every event_id with remainder 1 (0.5%) is stored TWICE (like a retry after a lost reply).
	dropEvery, dupEvery int64

	// T01: admission control. A buffered channel used as a semaphore: a request takes a slot
	// (sends a value) and gives it back (receives) when done. nil = no limit.
	slots chan struct{}
}

// admit wraps the handler with load shedding. If all slots are taken, answer 503 at once instead
// of queueing: memory stays bounded (at most cap(slots) requests waiting on Redpanda), and the
// client learns immediately that it must back off. Before T01, a Redpanda stall made thousands of
// requests wait inside ingest until the kernel OOM-killed it (incident 005).
// A 503 from here means "NOT stored, safe to retry". (A 503 from a failed produce means "maybe
// stored": the retry may create a duplicate, which the trigger removes by event_id.)
func (s *server) admit(next http.Handler) http.Handler {
	if s.slots == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		// select with a default case never waits: take a slot if one is free, else go to default.
		select {
		case s.slots <- struct{}{}:
			inflight.Inc()
			// two deferred calls run in reverse order when the handler returns: gauge down, slot back
			defer func() { <-s.slots }()
			defer inflight.Dec()
			next.ServeHTTP(w, req)
		default:
			shed.Inc()
			s.stats.shed.Add(1)
			w.Header().Set("Retry-After", "1") // seconds; well-behaved clients wait at least this long
			http.Error(w, "overloaded, retry later", http.StatusServiceUnavailable)
		}
	})
}

// getStats returns the counters as JSON, for tools/lab.
// Counters live in memory: they restart at 0 with the process, and a kill -9 loses them.
//
// Go syntax: `func (s *server) getStats(...)` is a *method*: `s` is the server it is called on,
// like `self` in Python. `*server` means s is a pointer, so all requests share one server.
func (s *server) getStats(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	// map[string]any = a dictionary from string to any type, encoded straight into the response.
	json.NewEncoder(w).Encode(map[string]any{
		"accepted":       s.stats.accepted.Load(),
		"rejected":       s.stats.rejected.Load(),
		"too_large":      s.stats.tooLarge.Load(),
		"produce_failed": s.stats.produceFailed.Load(),
		"shed":           s.stats.shed.Load(),
		"kafka":          s.kafka != nil,
		"started_ns":     s.started.UnixNano(),
		"pid":            os.Getpid(),
	})
}

// createEvent handles POST /events: read the body, check it is a valid v1 event, produce it to
// Redpanda and wait for the ack, then answer. Every early `return` below is one way to fail.
func (s *server) createEvent(w http.ResponseWriter, req *http.Request) {
	// Read the raw bytes first: they are validated, and then produced to Kafka unchanged,
	// so the trigger receives exactly what the sender sent.
	// `1<<20` is 1 shifted left 20 bits = 1,048,576 bytes (1 MiB). One event is ~200 bytes.
	body, err := io.ReadAll(http.MaxBytesReader(w, req.Body, 1<<20))
	if err != nil {
		// errors.As checks whether err is (or wraps) a *http.MaxBytesError, and if so stores it in mbe.
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			s.stats.tooLarge.Add(1)
			http.Error(w, "body too large", http.StatusRequestEntityTooLarge)
			return
		}
		s.stats.rejected.Add(1)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	// No DisallowUnknownFields: schema v1 allows new optional fields without a version bump,
	// so an old reader must ignore fields it doesn't know.
	var e Event
	// `if err := ...; err != nil {` runs the call, then tests its result; err only exists inside the if.
	if err := json.Unmarshal(body, &e); err != nil {
		s.stats.rejected.Add(1)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := e.Validate(); err != nil {
		s.stats.rejected.Add(1)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if s.dropEvery > 0 && *e.EventID%s.dropEvery == 0 {
		faults.WithLabelValues("drop").Inc()
		s.stats.accepted.Add(1)
		w.WriteHeader(http.StatusAccepted) // FAULT: lie to the sender, the event is never stored
		return
	}

	if s.kafka != nil {
		// Key = dataset/event_id: spreads events over partitions, and a replayed event always
		// lands in the same partition (useful for deduplication later).
		// `&kgo.Record{...}` builds a struct and takes its address (a pointer to it).
		// `*e.Dataset` follows the pointer to get the string (Event uses pointers to detect missing fields).
		rec := &kgo.Record{
			Topic: s.topic,
			Key:   []byte(fmt.Sprintf("%s/%d", *e.Dataset, *e.EventID)),
			Value: body,
		}
		// The timeout only fails records that were never sent to Redpanda. A record already in
		// flight cannot be cancelled (idempotency: the client can't tell "never arrived" from
		// "written, reply lost"), so if Redpanda hangs, this call waits until it answers.
		// Measured: Redpanda paused 8 s -> this request waited ~8 s and then got its ack, while the
		// sender (5 s HTTP timeout) had already given up. Client timeouts must exceed server ones.
		ctx, cancel := context.WithTimeout(req.Context(), s.timeout)
		// `defer` runs cancel() when this function returns, whichever return it is (cleanup, like `finally`).
		defer cancel()
		t0 := time.Now()
		// ProduceSync blocks until Redpanda acknowledges (acks=all) or the record fails.
		// Only after that do we answer 202: the sender may forget the event once it sees 202.
		err := s.kafka.ProduceSync(ctx, rec).FirstErr()
		if err == nil && s.dupEvery > 0 && *e.EventID%s.dupEvery == 1 {
			faults.WithLabelValues("duplicate").Inc()
			err = s.kafka.ProduceSync(ctx, rec).FirstErr() // FAULT: store the same event a second time
		}
		produceSeconds.Observe(time.Since(t0).Seconds()) // metric: how long we waited for Redpanda
		if err != nil {
			s.stats.produceFailed.Add(1)
			// 503 = "not stored, try again later". The sender must NOT treat this as success.
			// Caveat: on a timeout the record may still have been written (reply lost), so a
			// retry by the sender can create a duplicate. That's what event_id dedupe is for.
			http.Error(w, "could not store event: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
	}

	s.stats.accepted.Add(1)
	if s.print {
		fmt.Printf("%s/%d muons=%d\n", *e.Dataset, *e.EventID, len(e.Muons))
	}
	// 202 Accepted: with Kafka on, the event is in the log (acks=all), so we may now say so.
	w.WriteHeader(http.StatusAccepted)
}

// report logs the counters once per second until ctx is cancelled (at shutdown).
func (s *server) report(ctx context.Context) {
	t := time.NewTicker(time.Second) // a channel that receives a value every second
	defer t.Stop()
	var last int64
	for { // `for` with no condition = loop forever (until a return)
		// select waits on several channels and runs the case that is ready first.
		select {
		case <-ctx.Done(): // ctx was cancelled: time to stop
			return
		case <-t.C: // one second passed
			a := s.stats.accepted.Load()
			if a != last || s.stats.rejected.Load() > 0 || s.stats.produceFailed.Load() > 0 || s.stats.shed.Load() > 0 {
				log.Printf("accepted=%d (+%d/s) rejected=%d too_large=%d produce_failed=%d shed=%d",
					a, a-last, s.stats.rejected.Load(), s.stats.tooLarge.Load(), s.stats.produceFailed.Load(), s.stats.shed.Load())
			}
			last = a
		}
	}
}

// newKafka creates the Kafka producer client. It doesn't connect yet: franz-go connects lazily,
// on the first produce (main() pings once at startup to warn early if Redpanda is unreachable).
// Go functions can return several values: here the client and an error (nil if all went well).
func newKafka(brokers, topic string, linger, timeout time.Duration) (*kgo.Client, error) {
	return kgo.NewClient(
		// `strings.Split(...)...` passes each element of the slice as a separate argument.
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.DefaultProduceTopic(topic),
		// Written out even though they are franz-go's defaults, because they are decisions:
		kgo.RequiredAcks(kgo.AllISRAcks()), // acks=all: every in-sync replica has it before we hear "ok"
		// (idempotent writes are on by default: the broker drops duplicates from the client's own retries)
		kgo.ProducerLinger(linger), // how long a partition waits for more records before sending a batch
		// Default is unlimited retries. Cap delivery so a dead broker can't hang requests forever.
		// With idempotency, this only fails records that were never sent (see comment in createEvent).
		kgo.RecordDeliveryTimeout(timeout),
	)
}

// main parses flags, connects to Redpanda, starts the HTTP server, and on SIGTERM/Ctrl-C shuts
// everything down in the right order.
func main() {
	// flag.String returns a *pointer* to the value, filled in by flag.Parse(); read it with *addr.
	addr := flag.String("addr", ":8090", "listen address")
	printEvents := flag.Bool("print", false, "print every accepted event to stdout")
	brokers := flag.String("brokers", "localhost:19092", `Kafka/Redpanda seed brokers, comma-separated ("" = don't produce, count only)`)
	topic := flag.String("topic", "raw-events", "topic to produce to (must already exist)")
	linger := flag.Duration("linger", 0, "producer linger: wait this long for more records before sending a batch")
	dropEvery := flag.Int64("fault-drop-every", 0, "TESTING ONLY: answer 202 but don't store event_ids divisible by N")
	dupEvery := flag.Int64("fault-dup-every", 0, "TESTING ONLY: store event_ids with remainder 1 (mod N) twice")
	maxInflight := flag.Int("max-inflight", 1024, "T01: answer 503 + Retry-After at once when this many requests are in progress (0 = no limit)")
	timeout := flag.Duration("produce-timeout", 5*time.Second, "max time a request waits for Redpanda before answering 503 (records already in flight wait for the ack regardless)")
	flag.Parse()

	s := &server{print: *printEvents, started: time.Now(), topic: *topic, timeout: *timeout,
		dropEvery: *dropEvery, dupEvery: *dupEvery}
	if *maxInflight > 0 {
		s.slots = make(chan struct{}, *maxInflight)
	}
	if *dropEvery > 0 || *dupEvery > 0 {
		log.Printf("WARNING: FAULT INJECTION ON: drop every %d, duplicate every %d (for testing the ledger)", *dropEvery, *dupEvery)
	}
	if *brokers != "" {
		cl, err := newKafka(*brokers, *topic, *linger, *timeout)
		if err != nil {
			log.Fatalf("kafka client: %v", err) // Fatalf logs, then exits with status 1
		}
		s.kafka = cl
		pingCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		if err := cl.Ping(pingCtx); err != nil {
			log.Printf("WARNING: cannot reach Redpanda at %s (%v). Events will get 503 until it is up.", *brokers, err)
		} else {
			log.Printf("producing to %s on %s (acks=all, idempotent, linger=%s)", *topic, *brokers, *linger)
		}
		cancel()
	} else {
		log.Printf("count-only mode: not producing to Kafka")
	}

	// The router: maps "METHOD /path" to a handler.
	// POST /events is wrapped twice by promhttp: the inner wrapper counts responses per status code,
	// the outer one times them. Wrapping (middleware) adds behaviour without touching createEvent.
	mux := http.NewServeMux()
	mux.Handle("POST /events", promhttp.InstrumentHandlerDuration(requestSeconds,
		promhttp.InstrumentHandlerCounter(requests, s.admit(http.HandlerFunc(s.createEvent)))))
	mux.HandleFunc("GET /stats", s.getStats)
	mux.Handle("GET /metrics", promhttp.Handler()) // our metrics + Go runtime ones (goroutines, GC, memory)
	srv := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second, // a client that never finishes its headers can't hold a goroutine forever
		// T01: a keep-alive connection with no request for 60 s is closed. Each open connection costs
		// a goroutine and buffers in ingest and in the kernel, even when idle.
		IdleTimeout: 60 * time.Second,
	}

	// ctx gets cancelled when SIGTERM (docker stop, kubectl delete) or Ctrl-C arrives.
	// stop un-registers the signal handling.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	go s.report(ctx) // `go f()` runs f in a new goroutine, concurrently with the rest of main
	go func() {      // an anonymous function, started as a goroutine and called immediately: func(){...}()
		log.Printf("ingest listening on %s", *addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %s", err)
		}
	}()

	<-ctx.Done() // block here until a signal arrives (reading from a channel waits for a value)
	log.Println("shutting down gracefully, press Ctrl+C again to force")
	stop() // a second Ctrl-C now kills the process immediately

	// Order matters: first stop HTTP and let in-flight requests finish (they are waiting for
	// Redpanda's acks), THEN close the Kafka client. The other way round would fail those requests.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("forced shutdown: %s", err)
	}
	if s.kafka != nil {
		s.kafka.Close()
	}
	log.Printf("final: accepted=%d rejected=%d too_large=%d produce_failed=%d shed=%d",
		s.stats.accepted.Load(), s.stats.rejected.Load(), s.stats.tooLarge.Load(), s.stats.produceFailed.Load(), s.stats.shed.Load())
}

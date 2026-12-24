// ingest: receives v1 events over HTTP, validates them, and produces them to Redpanda (Kafka API).
// It answers 202 only after Redpanda has acknowledged the event (acks=all), so a 202 means
// "stored in the log", not just "received". Run with -brokers "" for the old count-only mode.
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

	"github.com/twmb/franz-go/pkg/kgo"
)

// Counters are shared by every request goroutine, so they must be atomic:
// a plain `accepted++` from many goroutines at once loses increments (a data race).
type stats struct {
	accepted      atomic.Int64 // 202: valid, and (with Kafka) acknowledged by Redpanda
	rejected      atomic.Int64 // 400: bad JSON or failed validation
	tooLarge      atomic.Int64 // 413
	produceFailed atomic.Int64 // 503: valid, but Redpanda did not confirm in time
}

type server struct {
	stats   stats
	print   bool
	started time.Time
	kafka   *kgo.Client // nil = count-only mode (-brokers "")
	topic   string
	timeout time.Duration // how long a request may wait for Redpanda's ack
}

// getStats returns the counters as JSON, for tools/lab (and a preview of step 12's /metrics).
// Counters live in memory: they restart at 0 with the process, and a kill -9 loses them.
func (s *server) getStats(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"accepted":       s.stats.accepted.Load(),
		"rejected":       s.stats.rejected.Load(),
		"too_large":      s.stats.tooLarge.Load(),
		"produce_failed": s.stats.produceFailed.Load(),
		"kafka":          s.kafka != nil,
		"started_ns":     s.started.UnixNano(),
		"pid":            os.Getpid(),
	})
}

func (s *server) createEvent(w http.ResponseWriter, req *http.Request) {
	// Read the raw bytes first: they are validated, and then produced to Kafka unchanged,
	// so the trigger receives exactly what the sender sent.
	body, err := io.ReadAll(http.MaxBytesReader(w, req.Body, 1<<20)) // one event is ~200 bytes; 1 MiB is a hard ceiling
	if err != nil {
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

	if s.kafka != nil {
		// Key = dataset/event_id: spreads events over partitions, and a replayed event always
		// lands in the same partition (useful for deduplication later).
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
		defer cancel()
		// ProduceSync blocks until Redpanda acknowledges (acks=all) or the record fails.
		// Only after that do we answer 202: the sender may forget the event once it sees 202.
		if err := s.kafka.ProduceSync(ctx, rec).FirstErr(); err != nil {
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

// report logs the counters once per second until ctx is cancelled.
func (s *server) report(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	var last int64
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			a := s.stats.accepted.Load()
			if a != last || s.stats.rejected.Load() > 0 || s.stats.produceFailed.Load() > 0 {
				log.Printf("accepted=%d (+%d/s) rejected=%d too_large=%d produce_failed=%d",
					a, a-last, s.stats.rejected.Load(), s.stats.tooLarge.Load(), s.stats.produceFailed.Load())
			}
			last = a
		}
	}
}

func newKafka(brokers, topic string, linger, timeout time.Duration) (*kgo.Client, error) {
	return kgo.NewClient(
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

func main() {
	addr := flag.String("addr", ":8090", "listen address")
	printEvents := flag.Bool("print", false, "print every accepted event to stdout")
	brokers := flag.String("brokers", "localhost:19092", `Kafka/Redpanda seed brokers, comma-separated ("" = don't produce, count only)`)
	topic := flag.String("topic", "raw-events", "topic to produce to (must already exist)")
	linger := flag.Duration("linger", 0, "producer linger: wait this long for more records before sending a batch")
	timeout := flag.Duration("produce-timeout", 5*time.Second, "max time a request waits for Redpanda before answering 503 (records already in flight wait for the ack regardless)")
	flag.Parse()

	s := &server{print: *printEvents, started: time.Now(), topic: *topic, timeout: *timeout}
	if *brokers != "" {
		cl, err := newKafka(*brokers, *topic, *linger, *timeout)
		if err != nil {
			log.Fatalf("kafka client: %v", err)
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

	mux := http.NewServeMux() // router ==> post to /events goes to createEvent
	mux.HandleFunc("POST /events", s.createEvent)
	mux.HandleFunc("GET /stats", s.getStats)
	srv := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second, // a client that never finishes its headers can't hold a goroutine forever
	}

	// ctx is a flag that gets raised when SIGTERM/Ctrl-C comes; stop tells Go to stop watching for signals
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	go s.report(ctx)
	go func() {
		log.Printf("ingest listening on %s", *addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %s", err)
		}
	}()

	<-ctx.Done()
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
	log.Printf("final: accepted=%d rejected=%d too_large=%d produce_failed=%d",
		s.stats.accepted.Load(), s.stats.rejected.Load(), s.stats.tooLarge.Load(), s.stats.produceFailed.Load())
}

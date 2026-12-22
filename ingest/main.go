// ingest: receives v1 events over HTTP, validates them, counts them.
// Step 4 of NOW.md: no Kafka yet. Accepted events are only counted (and printed with -print).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"
)

// Counters are shared by every request goroutine, so they must be atomic:
// a plain `accepted++` from many goroutines at once loses increments (a data race).
type stats struct {
	accepted atomic.Int64
	rejected atomic.Int64 // 400: bad JSON or failed validation
	tooLarge atomic.Int64 // 413
}

type server struct {
	stats   stats
	print   bool
	started time.Time
}

// getStats returns the counters as JSON, for tools/lab (and a preview of step 12's /metrics).
// Counters live in memory: they restart at 0 with the process, and a kill -9 loses them.
func (s *server) getStats(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]int64{
		"accepted":   s.stats.accepted.Load(),
		"rejected":   s.stats.rejected.Load(),
		"too_large":  s.stats.tooLarge.Load(),
		"started_ns": s.started.UnixNano(),
		"pid":        int64(os.Getpid()),
	})
}

func (s *server) createEvent(w http.ResponseWriter, req *http.Request) {
	var e Event
	req.Body = http.MaxBytesReader(w, req.Body, 1<<20) // one event is ~200 bytes; 1 MiB is a hard ceiling
	dec := json.NewDecoder(req.Body)
	// No DisallowUnknownFields: schema v1 allows new optional fields without a version bump,
	// so an old reader must ignore fields it doesn't know.

	if err := dec.Decode(&e); err != nil {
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
	if err := e.Validate(); err != nil {
		s.stats.rejected.Add(1)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	s.stats.accepted.Add(1)
	if s.print {
		fmt.Printf("%s/%d muons=%d\n", *e.Dataset, *e.EventID, len(e.Muons))
	}
	// 202 Accepted, not 200 OK: "I received it", not "it is processed and stored".
	// Today that is literally true: the event is counted, then dropped.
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
			if a != last || s.stats.rejected.Load() > 0 {
				log.Printf("accepted=%d (+%d/s) rejected=%d too_large=%d",
					a, a-last, s.stats.rejected.Load(), s.stats.tooLarge.Load())
			}
			last = a
		}
	}
}

func main() {
	addr := flag.String("addr", ":8090", "listen address")
	printEvents := flag.Bool("print", false, "print every accepted event to stdout")
	flag.Parse()

	s := &server{print: *printEvents, started: time.Now()}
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

	// Shutdown stops accepting new connections and waits for in-flight requests to finish,
	// so every request that got a 202 is also in the final count.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("forced shutdown: %s", err)
	}
	log.Printf("final: accepted=%d rejected=%d too_large=%d",
		s.stats.accepted.Load(), s.stats.rejected.Load(), s.stats.tooLarge.Load())
}

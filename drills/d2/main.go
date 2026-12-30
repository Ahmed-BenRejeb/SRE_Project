// D2: a worker pool. Reads one event per line on stdin and POSTs each one to ingest,
// using N goroutines that share one job channel.
//
//	cd detector-sim && uv run sim.py --rate 0 --limit 300000 2>/dev/null \
//	  | go run ../drills/d2 -workers 8 -url http://localhost:8090/events
//
// The shape (one producer, a bounded channel, N workers, a WaitGroup, a context) is the
// standard Go concurrency pattern; step 7's Kafka producer uses the same ideas internally.
package main

import (
	"bufio"
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// counters is shared by all workers. Every field is atomic: many goroutines add to them at once.
type counters struct {
	read     atomic.Int64 // lines taken from stdin
	accepted atomic.Int64 // 202
	rejected atomic.Int64 // 4xx
	failed   atomic.Int64 // network error, 5xx, or cancelled mid-request (after all retries)
	retries  atomic.Int64 // T01: resends after a failure
	refused  atomic.Int64 // T01: 503 answers seen (ingest shedding load, or Redpanda down)
}

// racyCounters is the WRONG version, kept on purpose for the -racy flag:
// plain ints incremented from many goroutines. `go run -race . -racy` reports it,
// and without -race the final count silently comes out too low.
type racyCounters struct{ accepted int64 }

// main wires the pool together: one producer goroutine reads stdin into the `jobs` channel,
// N worker goroutines take jobs and POST them, a reporter logs once per second, and main waits
// for the workers to finish before printing the totals.
func main() {
	url := flag.String("url", "http://localhost:8090/events", "ingest endpoint")
	workers := flag.Int("workers", 4, "number of goroutines sending in parallel")
	queue := flag.Int("queue", 100, "job channel capacity (the buffer between reader and workers)")
	timeout := flag.Duration("timeout", 0, "cancel everything after this long, e.g. 10s (0 = no limit)")
	idle := flag.Int("idle-per-host", -1, "kept-alive connections per host (-1 = same as workers; Go's default is 2)")
	racy := flag.Bool("racy", false, "also count with an unsynchronized counter (demo for -race)")
	// T01: retries with exponential backoff and FULL jitter (AWS Builders' Library). 0 = no retries.
	retries := flag.Int("retries", 0, "retry a failed send (network error, timeout, 5xx) up to N times")
	backoffBase := flag.Duration("backoff-base", 100*time.Millisecond, "first retry waits up to this long")
	backoffCap := flag.Duration("backoff-cap", 10*time.Second, "no retry waits longer than this")
	flag.Parse()
	if *idle < 0 {
		*idle = *workers
	}

	// ctx is cancelled by Ctrl-C / SIGTERM, or by -timeout. Every goroutine watches it.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *timeout)
		defer cancel()
	}

	// One client shared by all workers: it owns the connection pool.
	// MaxIdleConnsPerHost defaults to 2. With more than 2 workers, the extra connections are
	// closed after each request and reopened for the next one (new TCP handshake every time).
	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        *idle,
			MaxIdleConnsPerHost: *idle,
		},
	}

	var c counters
	var rc racyCounters
	// make(chan T, n) creates a channel: a thread-safe queue between goroutines holding up to n items.
	jobs := make(chan []byte, *queue) // bounded: when full, the reader blocks (backpressure)

	// ---- producer: stdin -> jobs ----
	go func() {
		defer close(jobs) // closing tells the workers "no more jobs": their range loops end
		sc := bufio.NewScanner(os.Stdin)
		sc.Buffer(make([]byte, 64*1024), 1<<20)
		for sc.Scan() {
			// Scanner reuses its buffer for the next line, so copy before handing it off.
			// Sharing that buffer with a worker would be a data race too.
			// append to an empty slice = a fresh copy. The `...` spreads the source slice's elements.
			line := append([]byte(nil), sc.Bytes()...)
			c.read.Add(1)
			// `jobs <- line` sends into the channel (waits while it is full). select picks whichever
			// is possible first: sending, or noticing that ctx was cancelled.
			select {
			case jobs <- line:
			case <-ctx.Done():
				return
			}
		}
	}()

	// ---- workers: jobs -> HTTP ----
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < *workers; i++ {
		wg.Add(1) // Add before `go`, never inside the goroutine: Wait could run first
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				// `<-jobs` receives from the channel; ok is false once it is closed and empty.
				case line, ok := <-jobs:
					if !ok {
						return // channel closed and empty: all work done
					}
					code, retryAfter := send(ctx, client, *url, line)
					// Retry only what may succeed later: network errors (0), timeouts and 5xx.
					// A 4xx is the event's fault: sending it again changes nothing.
					for attempt := 0; attempt < *retries && (code == 0 || code >= 500) && ctx.Err() == nil; attempt++ {
						c.retries.Add(1)
						if code == http.StatusServiceUnavailable {
							c.refused.Add(1)
						}
						sleep(ctx, backoff(attempt, *backoffBase, *backoffCap, retryAfter))
						code, retryAfter = send(ctx, client, *url, line)
					}
					switch {
					case code == http.StatusAccepted:
						c.accepted.Add(1)
						if *racy {
							rc.accepted++ // DATA RACE: read-modify-write from many goroutines
						}
					case code >= 400 && code < 500:
						c.rejected.Add(1)
					default:
						c.failed.Add(1)
					}
				}
			}
		}()
	}

	// ---- reporter ----
	// chan struct{}: a channel that carries no data, only a signal. close(done) wakes every reader.
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		var last int64
		for {
			select {
			case <-done:
				return
			case <-t.C:
				a := c.accepted.Load()
				log.Printf("accepted=%d (+%d/s) rejected=%d failed=%d retries=%d (503s %d) queued=%d",
					a, a-last, c.rejected.Load(), c.failed.Load(), c.retries.Load(), c.refused.Load(), len(jobs))
				last = a
			}
		}
	}()

	wg.Wait() // every worker has returned
	close(done)
	elapsed := time.Since(start).Seconds()

	read, acc, rej, fail := c.read.Load(), c.accepted.Load(), c.rejected.Load(), c.failed.Load()
	abandoned := read - acc - rej - fail // read from stdin, never sent: left in the channel on cancel
	fmt.Fprintf(os.Stderr, "done: workers=%d read=%d accepted=%d rejected=%d failed=%d abandoned=%d retries=%d (503s %d) in %.1fs (%.0f/s)\n",
		*workers, read, acc, rej, fail, abandoned, c.retries.Load(), c.refused.Load(), elapsed, float64(acc)/elapsed)
	if ctx.Err() != nil {
		fmt.Fprintf(os.Stderr, "stopped early: %v\n", context.Cause(ctx))
	}
	if *racy {
		fmt.Fprintf(os.Stderr, "racy counter says accepted=%d (atomic says %d, lost %d increments)\n",
			rc.accepted, acc, acc-rc.accepted)
	}
}

// send POSTs one event and returns the status code (0 on a network error / cancellation) and the
// server's Retry-After, if it sent one.
func send(ctx context.Context, client *http.Client, url string, body []byte) (int, time.Duration) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, 0
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return 0, 0
	}
	// Read the body to the end and close it, or the connection can't be reused.
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	var ra time.Duration
	if secs, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil {
		ra = time.Duration(secs) * time.Second
	}
	return resp.StatusCode, ra
}

// backoff = full jitter: a random wait in [0, min(cap, base * 2^attempt)). Random so that senders
// that failed together don't retry together (that synchronised wave is the "thundering herd" that
// knocks a recovering server over again). If the server asked for longer (Retry-After), wait that.
func backoff(attempt int, base, cap, retryAfter time.Duration) time.Duration {
	ceiling := base << attempt // base * 2^attempt
	if ceiling > cap || ceiling <= 0 {
		ceiling = cap // (<= 0: the shift overflowed)
	}
	d := time.Duration(rand.Int64N(int64(ceiling)))
	if retryAfter > d {
		d = retryAfter
	}
	return d
}

// sleep waits d, or less if ctx is cancelled first.
func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

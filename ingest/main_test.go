package main

// D3: the HTTP contract of POST /events, without Redpanda (kafka == nil = count-only mode).
// httptest.NewRecorder is a fake ResponseWriter: we call the handler directly, no network.

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"net/http/httptest"
	"strings"
	"testing"
)

func post(s *server, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	s.createEvent(w, httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body)))
	return w
}

func TestCreateEventStatusCodes(t *testing.T) {
	cases := []struct {
		name string
		body string
		want int
	}{
		{"valid → 202", valid, http.StatusAccepted},
		{"not JSON → 400", `{"v":1,`, http.StatusBadRequest},
		{"fails validation → 400", strings.Replace(valid, `"charge":1}`, `"charge":0}`, 1), http.StatusBadRequest},
		{"unknown extra field is allowed → 202", strings.Replace(valid, `"v":1,`, `"v":1,"new_optional":true,`, 1), http.StatusAccepted},
		{"over 1 MiB → 413", `{"pad":"` + strings.Repeat("x", 1<<20) + `"}`, http.StatusRequestEntityTooLarge},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := post(&server{}, c.body).Code; got != c.want {
				t.Fatalf("status %d, want %d", got, c.want)
			}
		})
	}
}

// The counters must agree with the answers: the lab and /stats are built on them.
func TestCountersFollowAnswers(t *testing.T) {
	s := &server{}
	post(s, valid)
	post(s, `nope`)
	post(s, `{"pad":"`+strings.Repeat("x", 1<<20)+`"}`)
	if a, r, l := s.stats.accepted.Load(), s.stats.rejected.Load(), s.stats.tooLarge.Load(); a != 1 || r != 1 || l != 1 {
		t.Fatalf("accepted=%d rejected=%d tooLarge=%d, want 1 1 1", a, r, l)
	}
}

// The fault switch the ledger self-test relies on (T00.5). Both cases answer 202 (that's the lie),
// so the answer can't tell them apart: the fault counter can. event_id 42: 42 % 42 == 0 → dropped;
// 42 % 43 != 0 → not dropped. Deterministic, so the ledger's expected numbers are exact.
func TestFaultDropIsDeterministic(t *testing.T) {
	drops := func() float64 { return testutil.ToFloat64(faults.WithLabelValues("drop")) }
	before := drops()
	if got := post(&server{dropEvery: 42}, valid).Code; got != http.StatusAccepted {
		t.Fatalf("a dropped event must still get 202, got %d", got)
	}
	if d := drops() - before; d != 1 {
		t.Fatalf("event_id 42 with -fault-drop-every 42: %v drops counted, want 1", d)
	}
	post(&server{dropEvery: 43}, valid)
	if d := drops() - before; d != 1 {
		t.Fatalf("event_id 42 with -fault-drop-every 43 must not be dropped (drops now %v)", d)
	}
}

// T01: when every slot is taken, the next request is refused AT ONCE with 503 + Retry-After
// (not queued), and nothing is stored. Simulated by filling the semaphore by hand.
func TestShedsWhenFull(t *testing.T) {
	s := &server{slots: make(chan struct{}, 2)}
	h := s.admit(http.HandlerFunc(s.createEvent))
	s.slots <- struct{}{}
	s.slots <- struct{}{} // both slots busy, as if 2 requests were waiting on Redpanda
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(valid)))
	if w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") == "" {
		t.Fatalf("got %d, Retry-After %q; want 503 with Retry-After", w.Code, w.Header().Get("Retry-After"))
	}
	if s.stats.shed.Load() != 1 || s.stats.accepted.Load() != 0 {
		t.Fatalf("shed=%d accepted=%d, want 1 and 0", s.stats.shed.Load(), s.stats.accepted.Load())
	}
	<-s.slots // one request finished: the next one gets in
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(valid)))
	if w.Code != http.StatusAccepted {
		t.Fatalf("a free slot must admit the request, got %d", w.Code)
	}
	if len(s.slots) != 1 {
		t.Fatalf("the admitted request must give its slot back, %d slots used", len(s.slots))
	}
}

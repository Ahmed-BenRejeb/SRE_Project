package main

import (
	"errors"
	"fmt"
	"math"
)

// Event is one collision, schema v1 (docs/event-schema.md). json.Unmarshal fills it from the body.
//
// Go syntax: the `json:"v"` after each field is a *struct tag*: it tells encoding/json which JSON
// key maps to this field ("v" -> V). Fields must start with a capital letter to be visible to it.
//
// Required scalars are pointers so "missing" (nil) can be told apart from a real zero:
// event_id 0 is a valid ID, but a plain int64 would also be 0 when the field is absent.
type Event struct {
	V        *int    `json:"v"`
	Dataset  *string `json:"dataset"`
	EventID  *int64  `json:"event_id"`
	SentAtNs *int64  `json:"sent_at_ns"`
	Muons    []Muon  `json:"muons"` // nil = field missing, [] = event with zero muons (valid)
}

// Muon is one muon of an event: transverse momentum (GeV), pseudorapidity, angle, and charge.
type Muon struct {
	Pt     *float64 `json:"pt"`
	Eta    *float64 `json:"eta"`
	Phi    *float64 `json:"phi"`
	Charge *int     `json:"charge"` // int, not float64: 1.0 or 0.5 are type errors, not charges
}

// float32(π) rounds up to 3.1415927, slightly above math.Pi, so allow that much.
const phiLimit = math.Pi + 1e-6

// Validate checks shape and physical sanity only. Physics selection (2 muons, opposite
// charge) is the trigger's job: an event ingest drops is indistinguishable from a lost one.
//
// It returns nil when the event is fine, or an error describing the first problem found.
// Go syntax: `switch {` with no value runs the first `case` whose condition is true (a tidy
// if / else-if chain). `*e.V` reads the int that the pointer e.V points to.
func (e *Event) Validate() error {
	switch {
	case e.V == nil:
		return errors.New("missing v")
	case *e.V != 1:
		return fmt.Errorf("unsupported schema version v=%d", *e.V)
	case e.Dataset == nil || *e.Dataset == "":
		return errors.New("missing dataset")
	case e.EventID == nil:
		return errors.New("missing event_id")
	case *e.EventID < 0:
		return errors.New("event_id must be >= 0")
	case e.SentAtNs == nil || *e.SentAtNs <= 0:
		return errors.New("missing or invalid sent_at_ns")
	case e.Muons == nil:
		return errors.New("missing muons")
	}
	// `for i, m := range e.Muons` loops over the slice: i = index, m = a copy of that muon.
	for i, m := range e.Muons {
		if m.Pt == nil || m.Eta == nil || m.Phi == nil || m.Charge == nil {
			return fmt.Errorf("muon %d: missing field", i)
		}
		// JSON can't encode NaN/Inf, so these are already finite; check ranges only.
		if *m.Pt <= 0 {
			return fmt.Errorf("muon %d: pt must be > 0", i)
		}
		if math.Abs(*m.Phi) > phiLimit {
			return fmt.Errorf("muon %d: phi outside [-pi, pi]", i)
		}
		if *m.Charge != 1 && *m.Charge != -1 {
			return fmt.Errorf("muon %d: charge must be +1 or -1", i)
		}
	}
	return nil
}

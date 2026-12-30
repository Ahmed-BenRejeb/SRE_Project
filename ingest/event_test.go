package main

// D3: the validation rules. Table-driven: one row per rule, so a new rule = one new line here.
// Run: go test ./...   (or `just test`)

import (
	"encoding/json"
	"strings"
	"testing"
)

// valid is a known-good event; each case below breaks exactly one thing in it.
const valid = `{"v":1,"dataset":"Run2012BC","event_id":42,"sent_at_ns":1,
  "muons":[{"pt":45.6,"eta":0.1,"phi":1.0,"charge":1},{"pt":45.6,"eta":-0.1,"phi":-2.1,"charge":-1}]}`

func TestValidate(t *testing.T) {
	cases := []struct {
		name, from, to string // replace `from` with `to` in the valid event ("" = unchanged)
		wantErr        string // "" = must be valid
	}{
		{"valid event", "", "", ""},
		{"no muons is valid", `"muons":[{"pt":45.6,"eta":0.1,"phi":1.0,"charge":1},{"pt":45.6,"eta":-0.1,"phi":-2.1,"charge":-1}]`, `"muons":[]`, ""},
		{"missing v", `"v":1,`, ``, "missing v"},
		{"unknown version", `"v":1`, `"v":2`, "unsupported schema version"},
		{"empty dataset", `"Run2012BC"`, `""`, "missing dataset"},
		{"negative event_id", `"event_id":42`, `"event_id":-1`, "event_id must be >= 0"},
		{"missing sent_at_ns", `"sent_at_ns":1,`, ``, "sent_at_ns"},
		{"muons missing", `,
  "muons":[{"pt":45.6,"eta":0.1,"phi":1.0,"charge":1},{"pt":45.6,"eta":-0.1,"phi":-2.1,"charge":-1}]`, ``, "missing muons"},
		{"pt zero", `{"pt":45.6,"eta":0.1`, `{"pt":0,"eta":0.1`, "pt must be > 0"},
		{"phi out of range", `"phi":1.0`, `"phi":3.5`, "phi outside"},
		{"charge 2", `"charge":1}`, `"charge":2}`, "charge must be +1 or -1"},
		{"muon field missing", `"eta":0.1,`, ``, "missing field"},
	}
	for _, c := range cases {
		// t.Run makes each row its own sub-test: `go test -run 'TestValidate/pt_zero'` runs one.
		t.Run(c.name, func(t *testing.T) {
			raw := valid
			if c.from != "" {
				if !strings.Contains(raw, c.from) {
					t.Fatalf("test bug: %q not in the valid event", c.from)
				}
				raw = strings.Replace(raw, c.from, c.to, 1)
			}
			var e Event
			if err := json.Unmarshal([]byte(raw), &e); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			err := e.Validate()
			switch {
			case c.wantErr == "" && err != nil:
				t.Fatalf("want valid, got %v", err)
			case c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)):
				t.Fatalf("want error containing %q, got %v", c.wantErr, err)
			}
		})
	}
}

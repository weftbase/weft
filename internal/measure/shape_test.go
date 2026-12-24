package measure

import (
	"encoding/json"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/sqlitestore"
)

// TestTurnRecordsMatchEngine holds the hand-built records the slow
// measurements use to what the engine writes, without JOURNAL_MEASURE: the
// same kinds, phases, attempts, flags, head fields and payload fields as a
// real twoRisky turn, and a journal of them that the store accepts and
// engine.Fold reads as whole turns. Drift in the format (a turn start
// input with no role) fails here, not only in TestResume.
func TestTurnRecordsMatchEngine(t *testing.T) {
	usage := core.Usage{InputTokens: 1, OutputTokens: 1}
	_, _, want := runTurn(t, func(pos, ask int) engine.Response {
		r := twoRisky(pos, ask)
		r.Usage = usage // a real provider reports it: the head and payload carry it
		return r
	}, func(w *enginetest.World) []engine.Tool {
		return []engine.Tool{w.KeyedTool(enginetest.ToolCharge), w.NeverTool(enginetest.ToolEmail)}
	})
	got := turnRecords(0)
	if len(got) != recsPerTurn || len(want) != recsPerTurn {
		t.Fatalf("turnRecords has %d records, the engine wrote %d, recsPerTurn is %d", len(got), len(want), recsPerTurn)
	}
	for i, g := range got {
		w := want[i].Record
		if g.Kind != w.Kind || g.Phase != w.Phase || g.Attempt != w.Attempt || g.Flags != w.Flags || g.V != w.V || (g.Step == "") != (w.Step == "") {
			t.Errorf("record %d: %s/%s attempt %d flags %d v%d step %q, engine writes %s/%s attempt %d flags %d v%d step %q",
				i+1, g.Kind, g.Phase, g.Attempt, g.Flags, g.V, g.Step, w.Kind, w.Phase, w.Attempt, w.Flags, w.V, w.Step)
			continue
		}
		if gk, wk := fields(t, g.Head), fields(t, w.Head); !slices.Equal(gk, wk) {
			t.Errorf("record %d %s/%s: head fields %v, engine writes %v", i+1, g.Kind, g.Phase, gk, wk)
		}
		if g.Kind == journal.KindTool && g.Phase == journal.PhaseResult {
			continue // the tool's own output
		}
		if gk, wk := fields(t, g.Payload.Inline), fields(t, w.Payload.Inline); !slices.Equal(gk, wk) {
			t.Errorf("record %d %s/%s: payload fields %v, engine writes %v", i+1, g.Kind, g.Phase, gk, wk)
		}
	}

	// Two turns, through the store's Append validation, then the fold.
	s, err := sqlitestore.Open(filepath.Join(t.TempDir(), "j.db"), (&clock{t: t0}).Now)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	h, err := s.Create(ctx, journal.Header{Format: journal.Format, ID: "s1", Namespace: "ns", KeyRef: "key1", IDScheme: journal.IDSchemeI1})
	if err != nil {
		t.Fatal(err)
	}
	k := journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
	l, err := s.Claim(ctx, k, "builder", time.Hour, journal.ReaderRange{Lo: 1, Hi: engine.LoopProto})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if _, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token, After: uint64(i * recsPerTurn)}, journal.Batch{Records: turnRecords(i)}); err != nil {
			t.Fatalf("append turn %d: %v", i, err)
		}
	}
	rs, err := s.Read(ctx, k, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	st, err := engine.Fold(k.ID, rs)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Turns) != 2 {
		t.Fatalf("folded %d turns, want 2", len(st.Turns))
	}
	for i, tr := range st.Turns {
		if !tr.Ended || tr.Reason != "" || tr.Asks != 0 || tr.Input.Role != core.RoleUser || len(tr.Models) != 2 || len(tr.Models[0].Response.Calls()) != 2 {
			t.Fatalf("turn %d: ended %v reason %q asks %d input role %q models %d", i, tr.Ended, tr.Reason, tr.Asks, tr.Input.Role, len(tr.Models))
		}
		for _, c := range tr.Models[0].Response.Calls() {
			step := must(journal.ToolStepID(tr.Models[0].Step, c.ID, 1))
			if res, ok := st.Steps[step].Settled(); !ok || res.Status != journal.ToolOK {
				t.Fatalf("turn %d step %s: settled %v status %q", i, step, ok, res.Status)
			}
		}
	}
}

// fields returns the sorted top-level field names of a JSON object (nil
// for an empty or null head).
func fields(t *testing.T, b []byte) []string {
	t.Helper()
	if len(b) == 0 {
		return nil
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("%s: %v", b, err)
	}
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	slices.Sort(ks)
	return ks
}

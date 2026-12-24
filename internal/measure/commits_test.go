package measure

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/sqlitestore"
)

// twoRisky is the DE §4.6 turn: step 1 asks for two risky calls (keyed,
// never; no approval), step 2 answers with text.
func twoRisky(pos, _ int) engine.Response {
	if pos > 0 {
		return enginetest.Say("done")
	}
	return enginetest.CallTools(
		engine.Call{ID: "c1", Name: enginetest.ToolCharge, Args: json.RawMessage(`{"amount":100}`)},
		engine.Call{ID: "c2", Name: enginetest.ToolEmail, Args: json.RawMessage(`{"to":"a@example.com"}`)},
	)
}

// runTurn offers one message to a fresh session, then wakes until the turn
// has ended and the lease is released, counting every store call after
// Create. It returns the counter, the number of wakes and the session's
// records.
func runTurn(t *testing.T, script func(pos, ask int) engine.Response, tools func(*enginetest.World) []engine.Tool) (*countingStore, int, []journal.StoredRecord) {
	t.Helper()
	return runTurnWith(t, script, tools, 0)
}

// runTurnWith is runTurn with the worker's Parallelism set to par (0: no
// bound).
func runTurnWith(t *testing.T, script func(pos, ask int) engine.Response, tools func(*enginetest.World) []engine.Tool, par int) (*countingStore, int, []journal.StoredRecord) {
	t.Helper()
	clk := &clock{t: t0}
	s, err := sqlitestore.Open(filepath.Join(dir(t), "j.db"), clk.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	h, err := s.Create(ctx, journal.Header{Format: journal.Format, ID: "s1", Namespace: "ns", KeyRef: "key1", IDScheme: journal.IDSchemeI1})
	if err != nil {
		t.Fatal(err)
	}
	k := journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
	cs := newCounting(s)
	world := enginetest.NewWorld()
	start := time.Now()
	if _, _, err := (engine.Inbox{Store: cs}).Send(ctx, k, engine.Verified("user"), "msg1", core.User("refund order 7")); err != nil {
		t.Fatal(err)
	}
	wakes := 0
	var rs []journal.StoredRecord
	for ; wakes < 10; wakes++ {
		st, err := s.Stat(ctx, k) // uncounted: the test's own check
		if err != nil {
			t.Fatal(err)
		}
		rs, err = s.Read(ctx, k, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		f, err := engine.Fold(k.ID, rs)
		if err != nil {
			t.Fatal(err)
		}
		inbox, err := s.Inbox(ctx, k, 0)
		if err != nil {
			t.Fatal(err)
		}
		if tr := f.Turn(); tr != nil && tr.Ended && st.Holder == "" && len(inbox) == 0 {
			break
		}
		w := engine.Worker{Store: cs, Model: enginetest.ScriptedModel{World: world, Script: script, Deterministic: true},
			Tools: tools(world), Keyring: map[string][]byte{"key1": salt}, Holder: fmt.Sprintf("w%d", wakes+1),
			TTL: 30 * time.Second, Build: "weft/measure", Parallelism: par}
		if err := w.Wake(ctx, k); err != nil {
			t.Fatal(err)
		}
	}
	if wakes == 10 {
		t.Fatal("turn did not end in 10 wakes")
	}
	t.Logf("wall time (offer + wakes, %s): %v", map[bool]string{true: "real disk", false: "t.TempDir"}[live()], time.Since(start))
	return cs, wakes, rs
}

func TestCommitsTwoRisky(t *testing.T) {
	cs, wakes, _ := runTurn(t, twoRisky, func(w *enginetest.World) []engine.Tool {
		return []engine.Tool{w.KeyedTool(enginetest.ToolCharge), w.NeverTool(enginetest.ToolEmail)}
	})
	cs.report(t, fmt.Sprintf("two risky calls (%d wake)", wakes))
	if cs.offerOK != 1 || cs.appendOK == 0 || cs.records < 7 {
		t.Fatalf("implausible counts: offers %d appends %d records %d", cs.offerOK, cs.appendOK, cs.records)
	}
}

func TestCommitsScenarioA(t *testing.T) {
	cs, wakes, _ := runTurn(t, enginetest.ScenarioA, func(w *enginetest.World) []engine.Tool { return enginetest.ScenarioATools(w) })
	cs.report(t, fmt.Sprintf("scenario A (%d wake)", wakes))
	if cs.offerOK != 1 || cs.appendOK == 0 || cs.records < 8 {
		t.Fatalf("implausible counts: offers %d appends %d records %d", cs.offerOK, cs.appendOK, cs.records)
	}
}

// TestCommitsSequential is the two risky calls under Parallelism(1): the
// calls are dispatched one at a time, each release of the queue a
// dispatch group of its own (L3's shape).
func TestCommitsSequential(t *testing.T) {
	cs, wakes, _ := runTurnWith(t, twoRisky, func(w *enginetest.World) []engine.Tool {
		return []engine.Tool{w.KeyedTool(enginetest.ToolCharge), w.NeverTool(enginetest.ToolEmail)}
	}, 1)
	cs.report(t, fmt.Sprintf("two risky calls, Parallelism(1) (%d wake)", wakes))
	if cs.offerOK != 1 || cs.appendOK == 0 || cs.records < 7 {
		t.Fatalf("implausible counts: offers %d appends %d records %d", cs.offerOK, cs.appendOK, cs.records)
	}
}

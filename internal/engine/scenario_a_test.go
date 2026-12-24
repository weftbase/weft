package engine_test

import (
	"errors"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
)

// Scenario A, clean: one message starts a turn; the model calls lookup
// (Safe), charge (Keyed) and email (Never) at once; their three intents
// are one append, each dispatched only after it committed (J9); each
// result is its own append; the model answers with text and the turn
// ends. One wake, released with no wake pending; the inbox is drained.
func TestScenarioA(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	rec := &recorder{e: e}
	if err := e.worker(ScenarioATools(e.world), rec.hook).Wake(ctx, e.k); err != nil {
		t.Fatal(err)
	}
	if len(rec.errs) > 0 {
		t.Fatal(rec.errs)
	}
	rs := e.read()
	want := []string{"turn/start", "model/intent", "model/result", "tool/intent", "tool/intent", "tool/intent", "started/",
		"tool/result", "tool/result", "tool/result", "model/intent", "model/result", "turn/end"}
	got := shape(rs)
	if len(got) != len(want) {
		t.Fatalf("journal %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("journal %v, want %v", got, want)
		}
	}
	// Three intents in one append, a model intent before each model call:
	// 10 appends for 12 records, tool intents at seqs 4..6.
	if n := rec.count(BAppendAfter); n != 10 {
		t.Fatalf("appends %d, want 10", n)
	}
	classes := map[string]bool{}
	for _, r := range rs[3:6] {
		var h journal.ToolIntentHead
		if err := DecodeHead(r.Head, &h); err != nil {
			t.Fatal(err)
		}
		if h.Key == "" || h.KeyScheme != journal.KeySchemeK1 || h.Holder == "" || h.TTLMs != DefaultToolTimeout.Milliseconds() || h.Schema == "" || r.Attempt != 1 {
			t.Fatalf("intent head %+v attempt %d", h, r.Attempt)
		}
		classes[h.Class] = true
	}
	if len(classes) != 3 {
		t.Fatalf("classes %v", classes)
	}
	if rs[0].Flags&journal.FlagCritical == 0 {
		t.Fatal("turn start not critical")
	}
	var th journal.TurnStartHead
	_ = DecodeHead(rs[0].Head, &th)
	if th.TurnID != turnOf("msg1") || th.InputID != "1" {
		t.Fatalf("turn head %+v", th)
	}
	l := e.world.Snapshot()
	if sum(l.Safe) != 1 || sum(l.Never) != 1 || len(l.KeyedCalls) != 1 || len(l.Effects) != 1 {
		t.Fatalf("world %+v", l)
	}
	if len(l.ModelCalls) != 2 || sum(l.ModelCalls) != 2 {
		t.Fatalf("model calls %v", l.ModelCalls)
	}
	if st := e.stat(); st.Holder != "" {
		t.Fatalf("not released: %+v", st)
	}
	if in, _ := e.store.Inbox(ctx, e.k, 0); len(in) != 0 {
		t.Fatalf("inbox %v", in)
	}
	if tr := Transcript(e.fold()); len(tr) != 4 {
		t.Fatalf("transcript %d msgs", len(tr))
	}
	var ks []string
	for _, b := range rec.seen {
		ks = append(ks, b.Kind)
	}
	t.Logf("boundaries N=%d: %v", len(rec.seen), ks)
}

// A wake with nothing to do (a fresh session, or after a finished turn)
// claims, writes nothing, asks nothing and releases (J11: wakes may be
// spurious).
func TestSpuriousWakeWritesNothing(t *testing.T) {
	e := newEnv(t)
	// On a fresh session with nothing offered.
	rec := &recorder{e: e}
	if err := e.worker(nil, rec.hook).Wake(ctx, e.k); err != nil {
		t.Fatal(err)
	}
	if st := e.stat(); st.HeadSeq != 0 || st.Holder != "" {
		t.Fatalf("stat %+v", st)
	}
	if rec.count(BAppendBefore) != 0 || rec.count(BReleaseAfter) != 1 {
		t.Fatalf("boundaries %+v", rec.seen)
	}
	// After a finished turn.
	e.offer("msg1", "hi")
	if err := e.worker(ScenarioATools(e.world), nil).Wake(ctx, e.k); err != nil {
		t.Fatal(err)
	}
	head := e.stat().HeadSeq
	before := e.world.Snapshot()
	rec = &recorder{e: e}
	if err := e.worker(ScenarioATools(e.world), rec.hook).Wake(ctx, e.k); err != nil {
		t.Fatal(err)
	}
	if st := e.stat(); st.HeadSeq != head || st.Holder != "" || rec.count(BAppendBefore) != 0 {
		t.Fatalf("spurious wake wrote: %+v %+v", st, rec.seen)
	}
	if after := e.world.Snapshot(); sum(after.ModelCalls) != sum(before.ModelCalls) {
		t.Fatal("spurious wake asked the model")
	}
}

// A wake that loses the claim to a live lease returns ErrClaimLost having
// written nothing; the offered row stays for the holder.
func TestClaimLoserExitsClean(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "hi")
	if _, err := e.store.Claim(ctx, e.k, "other", ttl, journal.ReaderRange{Lo: 1, Hi: 1}); err != nil {
		t.Fatal(err)
	}
	rec := &recorder{e: e}
	if err := e.worker(ScenarioATools(e.world), rec.hook).Wake(ctx, e.k); !errors.Is(err, ErrClaimLost) || !errors.Is(err, journal.ErrLeaseHeld) {
		t.Fatalf("loser returned %v, want ErrClaimLost", err)
	}
	st := e.stat()
	if st.HeadSeq != 0 || st.Holder != "other" || rec.count(BAppendBefore) != 0 || rec.count(BClaimAfter) != 0 {
		t.Fatalf("loser wrote: %+v %+v", st, rec.seen)
	}
	if in, _ := e.store.Inbox(ctx, e.k, 0); len(in) != 1 {
		t.Fatalf("inbox %v", in)
	}
}

// The wake is stateless: a second message is run by a new Worker value
// that rebuilds everything from the store.
func TestResumeOnNewWorkerValue(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "first")
	if err := e.worker(ScenarioATools(e.world), nil).Wake(ctx, e.k); err != nil {
		t.Fatal(err)
	}
	e.offer("msg2", "second")
	if err := e.worker(ScenarioATools(e.world), nil).Wake(ctx, e.k); err != nil {
		t.Fatal(err)
	}
	s := e.fold()
	if len(s.Turns) != 2 || !s.Turns[0].Ended || !s.Turns[1].Ended || s.Turns[1].ID != turnOf("msg2") {
		t.Fatalf("turns %+v", s.Turns)
	}
	if len(s.Turns[1].Models) != 2 || len(s.Turns[1].Models[0].Tools) != 3 {
		t.Fatalf("turn 2 %+v", s.Turns[1])
	}
	if tr := Transcript(s); len(tr) != 8 {
		t.Fatalf("transcript %d msgs", len(tr))
	}
	if l := e.world.Snapshot(); sum(l.Safe) != 2 || sum(l.Never) != 2 || len(l.Effects) != 2 {
		t.Fatalf("world %+v", l)
	}
}

// killAtFirstDispatch leaves three committed intents and no result.
func killAtFirstDispatch(t *testing.T, e *env) {
	t.Helper()
	e.offer("msg1", "refund order 7")
	err := e.worker(ScenarioATools(e.world), func(b Boundary) bool { return b.Kind == BToolBefore }).Wake(ctx, e.k)
	if !errors.Is(err, ErrKilled) {
		t.Fatalf("want ErrKilled, got %v", err)
	}
	s := e.fold()
	if len(s.Pending()) != 3 {
		t.Fatalf("pending %v", s.Pending())
	}
	if l := e.world.Snapshot(); sum(l.Safe)+sum(l.Never)+len(l.KeyedCalls) != 0 {
		t.Fatalf("dispatched before kill: %+v", l)
	}
	e.clk.Add(ttl + time.Second)
}

func stepByName(t *testing.T, s State, name string) *ToolStep {
	t.Helper()
	for _, ts := range s.Steps {
		if ts.Current().Name == name {
			return ts
		}
	}
	t.Fatalf("no step for %s", name)
	return nil
}

// Recovery by frozen class (J9: an intent with no result is maybe
// started): after a kill at the first dispatch, the class frozen in each
// intent decides. Safe runs again under a new attempt; Keyed runs again
// with the same key (a key never expires);
// Never ends `unknown`. A class changed since is a failed adopt check
// instead (TestVersionStartedCallCheck).
func TestRecoveryByFrozenClass(t *testing.T) {
	t.Run("by_class", func(t *testing.T) {
		e := newEnv(t)
		killAtFirstDispatch(t, e)
		tools := ScenarioATools(e.world)
		rec := &recorder{e: e}
		if err := e.worker(tools, rec.hook).Wake(ctx, e.k); err != nil {
			t.Fatal(err)
		}
		if len(rec.errs) > 0 {
			t.Fatal(rec.errs)
		}
		s := e.fold()
		if !s.Turn().Ended {
			t.Fatal("turn not ended")
		}
		lookup, charge, email := stepByName(t, s, ToolLookup), stepByName(t, s, ToolCharge), stepByName(t, s, ToolEmail)
		if len(lookup.Intents) != 2 || lookup.Current().Head.Class != journal.ClassSafe {
			t.Fatalf("safe not re-run under a new intent: %+v", lookup.Intents)
		}
		if r, _ := lookup.Settled(); r.Status != journal.ToolOK || r.Attempt != 2 {
			t.Fatalf("safe result %+v", r)
		}
		c1, c2 := charge.Intents[0].Head, charge.Current().Head
		if len(charge.Intents) != 2 || c1.Key != c2.Key || c1.Holder == c2.Holder || c2.Class != journal.ClassKeyed {
			t.Fatalf("keyed recovery %+v", charge.Intents)
		}
		if len(email.Intents) != 1 {
			t.Fatalf("never re-dispatched: %+v", email.Intents)
		}
		if r, _ := email.Settled(); r.Status != journal.ToolUnknown || r.Attempt != 1 {
			t.Fatalf("never result %+v", r)
		}
		l := e.world.Snapshot()
		if sum(l.Safe) != 1 || sum(l.Never) != 0 {
			t.Fatalf("world %+v", l)
		}
		if keys := l.KeyedCalls[charge.Step]; len(keys) != 1 || keys[0] != c1.Key || len(l.Effects) != 1 {
			t.Fatalf("keyed calls %v effects %v", keys, l.Effects)
		}
	})
}

// A kill between the model's answer and its append: the re-ask gets a new
// step id and a different answer, and only the appended one is acted on.
func TestReaskAfterModelKill(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "hi")
	err := e.worker(ScenarioATools(e.world), func(b Boundary) bool { return b.Kind == BModelAfter }).Wake(ctx, e.k)
	if !errors.Is(err, ErrKilled) {
		t.Fatal(err)
	}
	e.clk.Add(ttl + time.Second)
	if err := e.worker(ScenarioATools(e.world), nil).Wake(ctx, e.k); err != nil {
		t.Fatal(err)
	}
	s := e.fold()
	calls := s.Turn().Models[0].Response.Calls()
	if len(calls) != 3 || calls[0].ID != "c1-r2" {
		t.Fatalf("re-ask answer %+v", calls)
	}
	if l := e.world.Snapshot(); len(l.ModelCalls) != 3 {
		t.Fatalf("model calls %v", l.ModelCalls)
	}
}

// A tool held after its effect while the worker is killed: the gate shows
// the seam later items use; the effect is in the World, the journal has no
// result, and a resume ends Never as unknown.
func TestGateHoldsAfterEffect(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "hi")
	g := e.world.Block(ToolEmail)
	killed := false
	hook := func(b Boundary) bool {
		if b.Kind == BToolAfter && !killed {
			// Kill once the never tool is held mid-effect.
			recv(t, g.Entered, "email's start")
			killed = true
			return true
		}
		return false
	}
	err := e.worker(ScenarioATools(e.world), hook).Wake(ctx, e.k)
	if !errors.Is(err, ErrKilled) {
		t.Fatal(err)
	}
	g.Release()
	e.clk.Add(ttl + time.Second)
	if err := e.worker(ScenarioATools(e.world), nil).Wake(ctx, e.k); err != nil {
		t.Fatal(err)
	}
	s := e.fold()
	email := stepByName(t, s, ToolEmail)
	if r, _ := email.Settled(); r.Status != journal.ToolUnknown {
		t.Fatalf("email %+v", r)
	}
	if l := e.world.Snapshot(); sum(l.Never) != 1 {
		t.Fatalf("never ran %d times", sum(l.Never))
	}
}

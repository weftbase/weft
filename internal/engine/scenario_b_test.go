package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

var (
	decKey   = []byte("decision-test-key")
	deadline = time.Hour
)

// toolsB is scenario B's tools, "always" allowed for the email.
func toolsB(w *World) []Tool {
	tools := ScenarioBTools(w)
	tools[2].Always = true
	return tools
}

// workerB is a scenario B worker: the email call waits for approval.
func (e *env) workerB(hook func(Boundary) bool) Worker {
	w := e.worker(toolsB(e.world), hook)
	w.Model = ScriptedModel{World: e.world, Script: ScenarioB}
	w.DecisionKeys = map[string][]byte{"dk1": decKey}
	w.RequestExpiry = deadline
	return w
}

func (e *env) wake(w Worker) {
	e.t.Helper()
	if err := w.Wake(ctx, e.k); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) decide(key string, w *Wait, outcome string) {
	e.t.Helper()
	if _, err := (Inbox{Store: e.store}).Decide(ctx, e.k, user, key, DecisionFor(w, outcome), SigningKey{ID: "dk1", Key: decKey}); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) cancel(key string) {
	e.t.Helper()
	if _, err := (Inbox{Store: e.store}).Cancel(ctx, e.k, user, key, turnOf("msg1")); err != nil {
		e.t.Fatal(err)
	}
}

// late offers out as from's answer for (step, attempt).
func (e *env) late(step string, attempt uint32, from string, out string) {
	e.t.Helper()
	if _, err := (Inbox{Store: e.store}).Answer(ctx, e.k, Verified(from), step, attempt, "", []byte(out)); err != nil {
		e.t.Fatal(err)
	}
}

// wellFormed checks the I6 parts this item touches: every tool result has
// an intent or a wait for its step at a lower seq; at most one non-late
// result per (step, attempt); the inbox is drained.
func (e *env) wellFormed() {
	e.t.Helper()
	prior := map[string]bool{}
	first := map[string]bool{}
	for _, r := range e.read() {
		switch {
		case r.Kind == journal.KindTool && r.Phase == journal.PhaseIntent, r.Kind == journal.KindWait:
			prior[r.Step] = true
		case r.Kind == journal.KindTool && r.Phase == journal.PhaseResult:
			if !prior[r.Step] {
				e.t.Fatalf("seq %d: result with no prior record for %s", r.Seq, r.Step)
			}
			var h journal.ToolResultHead
			_ = DecodeHead(r.Head, &h)
			if !h.Late {
				k := r.Step + "#" + string(rune('0'+r.Attempt))
				if first[k] {
					e.t.Fatalf("seq %d: second first result for %s", r.Seq, k)
				}
				first[k] = true
				if want, _ := journal.StepRecordID(r.Step, journal.PhaseResult, r.Rev, r.Attempt); r.ID != want {
					e.t.Fatalf("seq %d: first result id %q, want %q", r.Seq, r.ID, want)
				}
			} else if strings.Contains(r.ID, "/") {
				e.t.Fatalf("seq %d: late result has a step record id %q (W8)", r.Seq, r.ID)
			}
		}
	}
	if in, _ := e.store.Inbox(ctx, e.k, 0); len(in) != 0 {
		e.t.Fatalf("inbox not drained: %v", in)
	}
}

func recsOf(rs []journal.StoredRecord, kind string) []journal.StoredRecord {
	var out []journal.StoredRecord
	for _, r := range rs {
		if r.Kind == kind {
			out = append(out, r)
		}
	}
	return out
}

func decisionHead(t *testing.T, r journal.StoredRecord) journal.DecisionHead {
	t.Helper()
	var h journal.DecisionHead
	if err := DecodeHead(r.Head, &h); err != nil {
		t.Fatal(err)
	}
	return h
}

// parkB runs scenario B's first wake: safe and keyed run, email waits, the
// session parks holding no worker. It returns email's wait.
func parkB(t *testing.T, e *env, rec *recorder) *Wait {
	t.Helper()
	e.offer("msg1", "refund order 7")
	var hook func(Boundary) bool
	if rec != nil {
		hook = rec.hook
	}
	e.wake(e.workerB(hook))
	want := []string{"turn/start", "model/intent", "model/result", "tool/intent", "tool/intent", "wait/", "started/", "tool/result", "tool/result"}
	if got := shape(e.read()); strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("journal %v, want %v", got, want)
	}
	st := e.stat()
	if st.Holder != "" {
		t.Fatalf("parked session holds a worker: %+v", st)
	}
	if !st.WakeAt.Equal(et0.Add(deadline)) {
		t.Fatalf("wake at %v, want the wait deadline %v", st.WakeAt, et0.Add(deadline))
	}
	s := e.fold()
	email := stepByName(t, s, ToolEmail)
	if !email.Open() || len(email.Intents) != 0 {
		t.Fatalf("email %+v", email)
	}
	w := email.Wait
	cm, _ := journal.Commit(salt, w.Args)
	if !strings.HasPrefix(w.Head.WaitID, "w") || w.Head.Step != email.Step || w.Head.Commitment != cm ||
		w.Head.DeadlineMs != deadline.Milliseconds() || w.Attempt != 1 {
		t.Fatalf("wait %+v", w)
	}
	if l := e.world.Snapshot(); sum(l.Never) != 0 || sum(l.Safe) != 1 || len(l.Effects) != 1 {
		t.Fatalf("world %+v", l)
	}
	return w
}

func TestApprovalParkResume(t *testing.T) {
	e := newEnv(t)
	w := parkB(t, e, nil)
	e.decide("d1", w, OutcomeApprove)
	e.wake(e.workerB(nil)) // a new worker value
	rs := e.read()
	want := []string{"decision/", "tool/intent", "started/", "tool/result", "model/intent", "model/result", "turn/end"}
	if got := shape(rs[9:]); strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("journal %v, want %v", got, want)
	}
	dec, in := rs[9], rs[10]
	dh := decisionHead(t, dec)
	if dh.WaitID != w.Head.WaitID || dh.Outcome != OutcomeApprove || dh.Sig == nil || dh.Sig.Value == "" || dh.InputID == "" {
		t.Fatalf("decision head %+v", dh)
	}
	var ih journal.ToolIntentHead
	_ = DecodeHead(in.Head, &ih)
	if len(ih.Authz) != 1 || ih.Authz[0] != (journal.Ref{Journal: e.k.ID, Seq: dec.Seq}) || ih.Class != journal.ClassNever || ih.Holder == "" {
		t.Fatalf("intent head %+v (decision seq %d)", ih, dec.Seq)
	}
	if in.Step != w.Head.Step || in.Attempt != 1 {
		t.Fatalf("intent %+v", in.Record)
	}
	if l := e.world.Snapshot(); sum(l.Never) != 1 {
		t.Fatalf("email ran %d times", sum(l.Never))
	}
	s := e.fold()
	if !s.Turn().Ended || s.Turn().Reason != "" {
		t.Fatalf("turn %+v", s.Turn())
	}
	if st := e.stat(); st.Holder != "" || !st.WakeAt.IsZero() {
		t.Fatalf("stat %+v", st)
	}
	e.wellFormed()
}

func TestDecisionBoundToWait(t *testing.T) {
	e := newEnv(t)
	w := parkB(t, e, nil)
	other := *w
	other.Head.WaitID = "wolderrequest"
	e.decide("d-old", &other, OutcomeApprove)
	other = *w
	other.Head.Commitment = "m1:00"
	// The inbox refuses it (ErrArgsChanged); offered past that check (an
	// approver racing a change), the worker keeps it as evidence.
	e.offerSignedRaw("d-commit", DecisionFor(&other, OutcomeApprove))
	e.wake(e.workerB(nil))
	s := e.fold()
	if email := stepByName(t, s, ToolEmail); !email.Open() {
		t.Fatalf("a decision for another wait or commitment applied: %+v", email)
	}
	if decs := recsOf(e.read(), journal.KindDecision); len(decs) != 2 || decisionHead(t, decs[0]).WaitID != "wolderrequest" {
		t.Fatalf("decisions not kept: %v", decs)
	}
	if st := e.stat(); st.Holder != "" || !st.WakeAt.Equal(et0.Add(deadline)) {
		t.Fatalf("not parked again: %+v", st)
	}
	if l := e.world.Snapshot(); sum(l.Never) != 0 {
		t.Fatal("email ran")
	}
	// The right decision still applies.
	e.decide("d-good", w, OutcomeApprove)
	e.wake(e.workerB(nil))
	if !e.turn().Ended || sum(e.world.Snapshot().Never) != 1 {
		t.Fatal("matching decision not applied")
	}
	e.wellFormed()
}

func TestSecondDecisionKept(t *testing.T) {
	e := newEnv(t)
	w := parkB(t, e, nil)
	e.decide("d1", w, OutcomeApprove)
	e.decide("d2", w, OutcomeDeny)
	e.wake(e.workerB(nil))
	rs := e.read()
	decs := recsOf(rs, journal.KindDecision)
	if len(decs) != 2 || decisionHead(t, decs[1]).Outcome != OutcomeDeny {
		t.Fatalf("decisions %v", shape(decs))
	}
	email := stepByName(t, e.fold(), ToolEmail)
	if r, _ := email.Settled(); r.Status != journal.ToolOK || len(email.Intents) != 1 || email.Intents[0].Head.Authz[0].Seq != decs[0].Seq {
		t.Fatalf("first decision did not win: %+v %+v", email.Intents, r)
	}
	// A third, after the turn ended, is kept too.
	e.decide("d3", w, OutcomeDeny)
	e.wake(e.workerB(nil))
	if decs := recsOf(e.read(), journal.KindDecision); len(decs) != 3 {
		t.Fatalf("late decision not kept: %d", len(decs))
	}
	if r, _ := stepByName(t, e.fold(), ToolEmail).Settled(); r.Status != journal.ToolOK {
		t.Fatalf("late decision applied: %+v", r)
	}
	e.wellFormed()
}

func TestBadSigKept(t *testing.T) {
	e := newEnv(t)
	w := parkB(t, e, nil)
	in := Inbox{Store: e.store}
	forged, err := in.Decide(ctx, e.k, user, "forged", DecisionFor(w, OutcomeApprove), SigningKey{ID: "dk1", Key: []byte("wrong key")})
	if err != nil {
		t.Fatal(err)
	}
	// An alg this engine does not verify: no API signs it, so the row is
	// offered raw, as a store-level forger would.
	h := journal.DecisionHead{WaitID: w.Head.WaitID, Commitment: w.Head.Commitment, Outcome: OutcomeApprove}
	sd := SignedDecision{Namespace: e.k.Namespace, Session: e.k.ID, Step: w.Head.Step, WaitID: h.WaitID, Commitment: h.Commitment, Outcome: h.Outcome}
	h.Sig = &journal.Sig{Alg: "ed25519", KeyID: "dk1", Value: DecisionMAC(decKey, sd)}
	head, err := journal.CanonicalHead(h)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.store.Offer(ctx, e.k, journal.InboxMsg{Kind: RowDecision, DedupeKey: "alg", From: "user", Target: w.Head.Step, Head: head}); err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerB(nil))
	if !stepByName(t, e.fold(), ToolEmail).Open() || sum(e.world.Snapshot().Never) != 0 {
		t.Fatal("bad signature applied")
	}
	decs := recsOf(e.read(), journal.KindDecision)
	if len(decs) != 2 {
		t.Fatalf("decisions %d", len(decs))
	}
	var want journal.DecisionHead
	if err := json.Unmarshal(forged.Head, &want); err != nil {
		t.Fatal(err)
	}
	if got := decisionHead(t, decs[0]).Sig; got == nil || *got != *want.Sig {
		t.Fatalf("stored sig %+v, want %+v", got, want.Sig)
	}
}

func TestDenyDecision(t *testing.T) {
	e := newEnv(t)
	w := parkB(t, e, nil)
	e.decide("d1", w, OutcomeDeny)
	e.wake(e.workerB(nil))
	rs := e.read()
	want := []string{"decision/", "tool/result", "model/intent", "model/result", "turn/end"}
	if got := shape(rs[9:]); strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("journal %v", got)
	}
	email := stepByName(t, e.fold(), ToolEmail)
	if r, _ := email.Settled(); r.Status != journal.ToolDenied || r.Attempt != 1 || len(email.Intents) != 0 ||
		!strings.Contains(string(r.Payload), email.Step) {
		t.Fatalf("email %+v %+v", email, r)
	}
	if sum(e.world.Snapshot().Never) != 0 {
		t.Fatal("denied tool invoked")
	}
	tr := Transcript(e.fold())
	if m := tr[2]; m.Role != core.RoleTool || len(m.Content) != 3 || m.Content[2].(core.ToolResultPart).Name != ToolEmail ||
		!m.Content[2].(core.ToolResultPart).IsError || m.Content[2].(core.ToolResultPart).Content != core.CodeDenied {
		t.Fatalf("transcript %+v", tr)
	}
	e.wellFormed()
}

func TestExpiredWait(t *testing.T) {
	e := newEnv(t)
	w := parkB(t, e, nil)
	e.clk.Add(deadline)
	e.decide("d-late", w, OutcomeApprove) // offered at the deadline: too late
	e.wake(e.workerB(nil))
	decs := recsOf(e.read(), journal.KindDecision)
	if len(decs) != 2 || decisionHead(t, decs[0]).Outcome != OutcomeApprove || decisionHead(t, decs[1]).Outcome != OutcomeExpired {
		t.Fatalf("decisions %v", decs)
	}
	email := stepByName(t, e.fold(), ToolEmail)
	if r, _ := email.Settled(); r.Status != journal.ToolDenied || len(email.Intents) != 0 {
		t.Fatalf("email %+v", r)
	}
	if sum(e.world.Snapshot().Never) != 0 || !e.turn().Ended {
		t.Fatal("expired wait not treated as deny")
	}
	e.wellFormed()

	// With no decision at all, the wake at the deadline expires it.
	e2 := newEnv(t)
	parkB(t, e2, nil)
	e2.clk.Add(deadline - time.Millisecond)
	e2.wake(e2.workerB(nil))
	if !stepByName(t, e2.fold(), ToolEmail).Open() {
		t.Fatal("expired before the deadline")
	}
	e2.clk.Add(time.Millisecond)
	if st := e2.stat(); st.WakeAt.After(e2.clk.Now()) {
		t.Fatalf("no wake due at the deadline: %+v", st)
	}
	e2.wake(e2.workerB(nil))
	if decs := recsOf(e2.read(), journal.KindDecision); len(decs) != 1 || decisionHead(t, decs[0]).Outcome != OutcomeExpired {
		t.Fatalf("decisions %v", decs)
	}
	e2.wellFormed()
}

func settledStatus(t *testing.T, s State, name string) string {
	t.Helper()
	r, ok := stepByName(t, s, name).Settled()
	if !ok {
		t.Fatalf("%s not settled", name)
	}
	return r.Status
}

// Durable cancel after a kill: intents found on resume when a
// cancel applies are settled by class, never re-run: Safe `canceled`,
// Keyed `unknown` (no declared window here, so always inside it), and the
// approval wait, which never ran, `canceled`.
func TestCancelBeforeFirstDispatch(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	err := e.workerB(func(b Boundary) bool { return b.Kind == BToolBefore }).Wake(ctx, e.k)
	if !errors.Is(err, ErrKilled) {
		t.Fatal(err)
	}
	e.clk.Add(ttl + time.Second)
	e.cancel("c1") // no worker holds the lease
	e.wake(e.workerB(nil))
	if l := e.world.Snapshot(); sum(l.Safe)+sum(l.Never)+len(l.KeyedCalls) != 0 || sum(l.ModelCalls) != 1 {
		t.Fatalf("a tool or the model ran after the cancel: %+v", l)
	}
	s := e.fold()
	if !s.Turn().Ended || s.Turn().Reason != EndCanceled {
		t.Fatalf("turn %+v", s.Turn())
	}
	// Found on resume: safe has no effect (canceled); keyed may have
	// reached the provider (unknown); the wait never ran (canceled).
	if a, b, c := settledStatus(t, s, ToolLookup), settledStatus(t, s, ToolCharge), settledStatus(t, s, ToolEmail); a != journal.ToolCanceled ||
		b != journal.ToolUnknown || c != journal.ToolCanceled {
		t.Fatalf("statuses %s %s %s", a, b, c)
	}
	if n := len(recsOf(e.read(), journal.KindCancel)); n != 1 {
		t.Fatalf("cancel records %d", n)
	}
	e.wellFormed()
}

func TestCancelWhileParked(t *testing.T) {
	e := newEnv(t)
	w := parkB(t, e, nil)
	e.cancel("c1")
	if st := e.stat(); !st.WakeAt.Equal(e.clk.Now()) {
		t.Fatalf("cancel did not wake the session: %+v", st)
	}
	e.wake(e.workerB(nil))
	s := e.fold()
	if !s.Turn().Ended || s.Turn().Reason != EndCanceled || settledStatus(t, s, ToolEmail) != journal.ToolCanceled {
		t.Fatalf("turn %+v", s.Turn())
	}
	if st := e.stat(); !st.WakeAt.IsZero() || st.Holder != "" {
		t.Fatalf("stat %+v", st)
	}
	// An approval after the cancel is kept, not applied.
	e.decide("d1", w, OutcomeApprove)
	e.wake(e.workerB(nil))
	if sum(e.world.Snapshot().Never) != 0 || settledStatus(t, e.fold(), ToolEmail) != journal.ToolCanceled {
		t.Fatal("approval applied after cancel")
	}
	e.wellFormed()
}

func TestCancelWhileToolRuns(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	g := e.world.Block(ToolLookup)
	errc := make(chan error, 1)
	go func() { errc <- e.workerB(nil).Wake(ctx, e.k) }()
	recv(t, g.Entered, "lookup's start") // lookup is mid-effect
	e.cancel("c1")
	g.Release()
	if err := recv(t, errc, "the wake"); err != nil {
		t.Fatal(err)
	}
	s := e.fold()
	if !s.Turn().Ended || s.Turn().Reason != EndCanceled || len(s.Turn().Models) != 1 {
		t.Fatalf("turn %+v", s.Turn())
	}
	if a, b, c := settledStatus(t, s, ToolLookup), settledStatus(t, s, ToolCharge), settledStatus(t, s, ToolEmail); a != journal.ToolOK ||
		b != journal.ToolOK || c != journal.ToolCanceled {
		t.Fatalf("statuses %s %s %s", a, b, c)
	}
	// The running tool's result is recorded before the cancel.
	rs := e.read()
	lookup := stepByName(t, s, ToolLookup)
	r, _ := lookup.Settled()
	if c := recsOf(rs, journal.KindCancel); len(c) != 1 || r.Seq > c[0].Seq {
		t.Fatalf("lookup result seq %d, cancel %v", r.Seq, c)
	}
	e.wellFormed()
}

// killedAtDispatch leaves scenario A's three intents with no result and the
// lease expired, and returns the fold.
func killedAtDispatch(t *testing.T, e *env) State {
	t.Helper()
	killAtFirstDispatch(t, e)
	return e.fold()
}

// T-holder: a tool that ran in another worker or FaaS invocation answers
// under the intent's assignment; the next writer applies it as the result.
func TestLateAnswerFromHolder(t *testing.T) {
	e := newEnv(t)
	s := killedAtDispatch(t, e)
	email := stepByName(t, s, ToolEmail)
	e.late(email.Step, 1, email.Current().Head.Holder, `{"sent":"elsewhere"}`)
	e.wake(e.worker(ScenarioATools(e.world), nil))
	s = e.fold()
	email = stepByName(t, s, ToolEmail)
	r, _ := email.Settled()
	if r.Status != journal.ToolOK || r.Late || string(r.Payload) != `{"sent":"elsewhere"}` || len(email.Results) != 1 {
		t.Fatalf("email %+v", email.Results)
	}
	if sum(e.world.Snapshot().Never) != 0 || !s.Turn().Ended {
		t.Fatal("never re-run or turn open")
	}
	found := false
	for _, r := range toolResults(Transcript(s)) {
		if r.Name == ToolEmail && r.Content == `{"sent":"elsewhere"}` && !r.IsError {
			found = true
		}
	}
	if !found {
		t.Fatal("applied answer not shown to the model as a tool result")
	}
	e.wellFormed()
}

func TestLateAnswerReplacesUnknown(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "hi")
	g := e.world.Block(ToolEmail)
	killed := false
	err := e.worker(ScenarioATools(e.world), func(b Boundary) bool {
		if b.Kind == BToolAfter && !killed {
			recv(t, g.Entered, "email's start")
			killed = true
			return true
		}
		return false
	}).Wake(ctx, e.k)
	if !errors.Is(err, ErrKilled) {
		t.Fatal(err)
	}
	g.Release()
	e.clk.Add(ttl + time.Second)
	e.wake(e.worker(ScenarioATools(e.world), nil))
	s := e.fold()
	email := stepByName(t, s, ToolEmail)
	if r, _ := email.Settled(); r.Status != journal.ToolUnknown || !s.Turn().Ended {
		t.Fatalf("email %+v", r)
	}
	// The worker that lost its lease answers through the inbox.
	e.late(email.Step, 1, email.Current().Head.Holder, `{"sent":true}`)
	e.wake(e.worker(ScenarioATools(e.world), nil))
	email = stepByName(t, e.fold(), ToolEmail)
	r, _ := email.Settled()
	if r.Status != journal.ToolOK || !r.Late || len(email.Results) != 2 || email.Results[0].Status != journal.ToolUnknown {
		t.Fatalf("late answer did not replace unknown: %+v", email.Results)
	}
	if sum(e.world.Snapshot().Never) != 1 {
		t.Fatal("never invoked twice")
	}
	// A holder answers an attempt once: another answer is refused at the
	// inbox, and the same answer again is the first row.
	in, holder := Inbox{Store: e.store}, Verified(email.Current().Head.Holder)
	if _, err := in.Answer(ctx, e.k, holder, email.Step, 1, "", []byte(`{"sent":"again"}`)); !errors.Is(err, journal.ErrConflict) {
		t.Fatalf("second answer: %v", err)
	}
	if _, err := in.Answer(ctx, e.k, holder, email.Step, 1, "", []byte(`{"sent":true}`)); err != nil {
		t.Fatal(err)
	}
	e.wake(e.worker(ScenarioATools(e.world), nil))
	if email := stepByName(t, e.fold(), ToolEmail); len(email.Results) != 2 {
		t.Fatalf("results %+v", email.Results)
	}
	e.wellFormed()
}

func TestLateAnswerOlderAttempt(t *testing.T) {
	e := newEnv(t)
	s := killedAtDispatch(t, e)
	holder1 := stepByName(t, s, ToolLookup).Current().Head.Holder
	e.wake(e.worker(ScenarioATools(e.world), nil)) // lookup re-runs as attempt 2
	lookup := stepByName(t, e.fold(), ToolLookup)
	if lookup.Current().Attempt != 2 {
		t.Fatalf("lookup %+v", lookup.Intents)
	}
	e.late(lookup.Step, 1, holder1, `{"found":"old"}`)
	e.wake(e.worker(ScenarioATools(e.world), nil))
	lookup = stepByName(t, e.fold(), ToolLookup)
	if len(lookup.Results) != 2 || !lookup.Results[1].Late || lookup.Results[1].Attempt != 1 {
		t.Fatalf("older answer not stored late: %+v", lookup.Results)
	}
	if r, _ := lookup.Settled(); r.Attempt != 2 || string(r.Payload) != `{"found":true}` {
		t.Fatalf("older answer applied: %+v", r)
	}
	e.wellFormed()
}

func TestLateAnswerWrongHolder(t *testing.T) {
	e := newEnv(t)
	s := killedAtDispatch(t, e)
	email := stepByName(t, s, ToolEmail)
	e.late(email.Step, 1, "aintruder", `{"sent":"forged"}`)
	e.wake(e.worker(ScenarioATools(e.world), nil))
	email = stepByName(t, e.fold(), ToolEmail)
	if r, _ := email.Settled(); r.Status != journal.ToolUnknown || len(email.Results) != 1 {
		t.Fatalf("wrong holder applied: %+v", email.Results)
	}
	notes := recsOf(e.read(), journal.KindInbox)
	if len(notes) != 1 || string(notes[0].Payload.Inline) != `{"sent":"forged"}` {
		t.Fatalf("evidence not stored: %v", notes)
	}
	e.wellFormed()
}

// TestScenarioB runs scenario B to the end with no kill on each path and
// logs N, the boundary count over all wakes, for item 5's matrix.
func TestScenarioB(t *testing.T) {
	kinds := func(rec *recorder) string {
		var ks []string
		for _, b := range rec.seen {
			ks = append(ks, b.Kind)
		}
		return strings.Join(ks, " ")
	}
	t.Run("approve", func(t *testing.T) {
		e := newEnv(t)
		rec := &recorder{e: e}
		w := parkB(t, e, rec)
		e.decide("d1", w, OutcomeApprove)
		e.wake(e.workerB(rec.hook))
		if len(rec.errs) > 0 || !e.turn().Ended || sum(e.world.Snapshot().Never) != 1 {
			t.Fatal(rec.errs)
		}
		e.wellFormed()
		t.Logf("N=%d: %s", len(rec.seen), kinds(rec))
	})
	t.Run("cancel", func(t *testing.T) {
		e := newEnv(t)
		rec := &recorder{e: e}
		parkB(t, e, rec)
		e.cancel("c1")
		e.wake(e.workerB(rec.hook))
		if len(rec.errs) > 0 || e.turn().Reason != EndCanceled {
			t.Fatal(rec.errs)
		}
		e.wellFormed()
		t.Logf("N=%d: %s", len(rec.seen), kinds(rec))
	})
	t.Run("late", func(t *testing.T) {
		// The email's worker loses its lease after the effect: its append
		// is fenced; its answer arrives through the inbox and is applied.
		e := newEnv(t)
		rec := &recorder{e: e}
		w := parkB(t, e, rec)
		e.decide("d1", w, OutcomeApprove)
		var mu sync.Mutex
		lost := rec.hook
		err := e.workerB(func(b Boundary) bool {
			mu.Lock()
			defer mu.Unlock()
			if b.Kind == BToolAfter && b.Step == w.Head.Step {
				e.clk.Add(ttl + time.Second)
			}
			return lost(b)
		}).Wake(ctx, e.k)
		if !errors.Is(err, journal.ErrFenced) {
			t.Fatalf("want ErrFenced, got %v", err)
		}
		email := stepByName(t, e.fold(), ToolEmail)
		if _, ok := email.Settled(); ok {
			t.Fatal("fenced append landed")
		}
		e.late(email.Step, 1, email.Current().Head.Holder, `{"sent":true}`)
		e.wake(e.workerB(rec.hook))
		s := e.fold()
		if len(rec.errs) > 0 || !s.Turn().Ended || settledStatus(t, s, ToolEmail) != journal.ToolOK || sum(e.world.Snapshot().Never) != 1 {
			t.Fatalf("late path %+v %v", s.Turn(), rec.errs)
		}
		e.wellFormed()
		t.Logf("N=%d: %s", len(rec.seen), kinds(rec))
	})
}

func (e *env) turn() *Turn {
	s := e.fold()
	return s.Turn()
}

// queueModel answers scenario B for the first input and plain text for any
// other, and logs the last user text of every ask.
type queueModel struct {
	ScriptedModel
	mu   sync.Mutex
	seen []string
}

func (m *queueModel) Respond(c context.Context, req Request) (Response, error) {
	last := ""
	for _, msg := range req.Transcript {
		if msg.Role == core.RoleUser {
			last = msg.Text()
		}
	}
	m.mu.Lock()
	m.seen = append(m.seen, last)
	m.mu.Unlock()
	if last != "refund order 7" {
		return Say("re: " + last), nil
	}
	return m.ScriptedModel.Respond(c, req)
}

// TestMessageWhileParked: messages offered while the turn is parked on
// approval are queued into the journal (J10), and each becomes a turn, in
// order, once the open turn ends. Every wake is a new worker value.
func TestMessageWhileParked(t *testing.T) {
	for _, tc := range []struct {
		name string
		msgs []string
		end  func(e *env, w *Wait)
	}{
		{name: "approve", msgs: []string{"also check order 8"}, end: func(e *env, w *Wait) { e.decide("d1", w, OutcomeApprove) }},
		{name: "deny, two messages", msgs: []string{"second", "third"}, end: func(e *env, w *Wait) { e.decide("d1", w, OutcomeDeny) }},
		{name: "cancel", msgs: []string{"after cancel"}, end: func(e *env, _ *Wait) { e.cancel("c1") }},
		{name: "expire", msgs: []string{"after expiry"}, end: func(e *env, _ *Wait) { e.clk.Add(deadline) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			w := parkB(t, e, nil)
			m := &queueModel{ScriptedModel: ScriptedModel{World: e.world, Script: ScenarioB}}
			worker := func() Worker {
				wk := e.workerB(nil)
				wk.Model = m
				return wk
			}
			for i, text := range tc.msgs {
				e.offer("q"+string(rune('1'+i)), text)
				e.wake(worker())
			}
			s := e.fold()
			if len(s.Turns) != 1 || len(s.Queued) != len(tc.msgs) || len(recsOf(e.read(), journal.KindInbox)) != 0 {
				t.Fatalf("turns %d queued %+v", len(s.Turns), s.Queued)
			}
			if st := e.stat(); st.Holder != "" {
				t.Fatalf("parked session holds a worker: %+v", st)
			}
			tc.end(e, w)
			e.wake(worker())
			s = e.fold()
			if len(s.Turns) != 1+len(tc.msgs) || len(s.Queued) != 0 {
				t.Fatalf("turns %+v queued %+v", s.Turns, s.Queued)
			}
			for i, text := range tc.msgs {
				tu := s.Turns[1+i]
				if tu.Input.Text() != text || tu.ID != turnOf("q"+string(rune('1'+i))) || !tu.Ended || len(tu.Models) != 1 ||
					tu.Models[0].Response.Message.Text() != "re: "+text {
					t.Fatalf("turn %d: %+v", 1+i, tu)
				}
			}
			if got, want := strings.Join(m.seen, "|"), strings.Join(append(m.seenFirst(), tc.msgs...), "|"); got != want {
				t.Fatalf("model saw %q, want %q", got, want)
			}
			e.wellFormed()
		})
	}
}

// seenFirst is the asks made for the first turn after it parked.
func (m *queueModel) seenFirst() []string {
	var out []string
	for _, s := range m.seen {
		if s == "refund order 7" {
			out = append(out, s)
		}
	}
	return out
}

// TestWaitDeadlineRefused: the worker refuses a RequestExpiry whose
// waits would break the deadline rule, a deadline that rounds to 0 ms (a
// negative one included) or one over MaxOpenTurnAge, before it claims
// (found at the first park it failed after the model answered, and every
// retry asked the model again); the journal holds no wait. 0 and the
// bounds are accepted.
func TestWaitDeadlineRefused(t *testing.T) {
	for _, c := range []struct {
		name     string
		deadline time.Duration
		want     error
	}{
		{"rounds to 0 ms", 500 * time.Microsecond, journal.ErrNoDeadline},
		{"negative", -time.Millisecond, journal.ErrNoDeadline},
		{"over max open turn age", journal.MaxOpenTurnAge + time.Millisecond, journal.ErrCap},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			e.offer("msg1", "refund order 7")
			w := e.workerB(nil)
			w.RequestExpiry = c.deadline
			if err := w.Wake(ctx, e.k); !errors.Is(err, c.want) {
				t.Fatalf("Wake() = %v, want %v", err, c.want)
			}
			if st := e.stat(); st.Epoch != 0 {
				t.Fatalf("claimed: %+v", st)
			}
			if ws := recsOf(e.read(), journal.KindWait); len(ws) != 0 {
				t.Fatalf("journal holds %d waits, want none", len(ws))
			}
		})
	}
	for _, d := range []time.Duration{0, time.Millisecond, journal.MaxOpenTurnAge} {
		if err := CheckRequestExpiry(d); err != nil {
			t.Fatalf("CheckRequestExpiry(%v) = %v", d, err)
		}
	}
}

// rec builds a record as an earlier writer would have written it.
func (e *env) rec(kind, phase, step string, rev uint32, head any, payload string) journal.Record {
	e.t.Helper()
	h, err := journal.CanonicalHead(head)
	if err != nil {
		e.t.Fatal(err)
	}
	cm, err := journal.Commit(salt, []byte(payload))
	if err != nil {
		e.t.Fatal(err)
	}
	return journal.Record{ID: kind + "-" + phase + "-" + step, Kind: kind, V: RecordV, Flags: journal.FlagCritical, Step: step,
		Phase: phase, Rev: rev, Attempt: 1, Commit: cm, Head: h,
		Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(payload)), Inline: []byte(payload)}}
}

// write appends recs under a claim of its own, declaring the reserve
// and open turn the engine would (none when the records do not fold),
// and releases with wake.
func (e *env) write(wake time.Time, recs ...journal.Record) {
	e.t.Helper()
	l, err := e.store.Claim(ctx, e.k, "w0", ttl, journal.ReaderRange{Lo: LoopProto, Hi: ReaderProto})
	if err != nil {
		e.t.Fatal(err)
	}
	b := journal.Batch{Records: recs}
	all := e.read()
	for i, r := range recs {
		r.Seq = l.HeadSeq + uint64(i) + 1
		all = append(all, journal.StoredRecord{Record: r})
	}
	if s, err := FoldSession(l.Header, all); err == nil {
		b.Reserve, b.OpenTurn = ReserveOf(&s), OpenTurnOf(&s)
	}
	if _, _, err := e.store.Append(ctx, e.k, journal.AppendCond{Token: l.Token, After: l.HeadSeq}, b); err != nil {
		e.t.Fatal(err)
	}
	if err := e.store.Release(ctx, e.k, l.Token, wake); err != nil {
		e.t.Fatal(err)
	}
}

// stamp is workerB's stamp at loop_proto proto.
func (e *env) stamp(proto journal.Proto) journal.Stamp {
	s := stampOf(toolsB(e.world))
	s.LoopProto = proto
	return s
}

// emailWaitHead is emailCall's wait head at rev, due after d, with email's
// class and schema as workerB parks it.
func emailWaitHead(step, cm string, rev uint32, d time.Duration) journal.WaitHead {
	email := (&World{}).NeverTool(ToolEmail)
	return journal.WaitHead{WaitID: "wrev", DeadlineMs: d.Milliseconds(), Step: step, Rev: rev, Commitment: cm,
		Class: email.Class, Schema: SchemaHash(email.Schema)}
}

// emailCall is a turn start stamped proto and a model step m1 whose one
// call, c1, goes to email; and the call's step id, args and commitment.
func (e *env) emailCall(proto journal.Proto) (recs []journal.Record, step, args, cm string) {
	e.t.Helper()
	step, err := journal.ToolStepID("m1", "c1", 1)
	if err != nil {
		e.t.Fatal(err)
	}
	args = `{"to":"a@example.com"}`
	cm, _ = journal.Commit(salt, []byte(args))
	return []journal.Record{
		e.rec(journal.KindTurn, journal.PhaseStart, "", 0, journal.TurnStartHead{TurnID: turnOf("msg1"), InputID: "1", Stamp: e.stamp(proto)}, Input("send it")),
		e.rec(journal.KindModel, journal.PhaseResult, "m1", 0, journal.ModelResultHead{Provider: "fake"},
			`{"message":{"role":"assistant","content":[{"type":"tool_call","id":"c1","name":"`+ToolEmail+`","args":`+args+`}]}}`),
	}, step, args, cm
}

// emailWait is the approval wait for emailCall's call at rev, due after d.
func (e *env) emailWait(step, args, cm string, rev uint32, d time.Duration) journal.Record {
	return e.rec(journal.KindWait, "", step, rev, emailWaitHead(step, cm, rev, d),
		`{"model":"m1","call":"c1","name":"`+ToolEmail+`","args":`+args+`}`)
}

// parkRev1 leaves a turn whose one call, to email, waits for approval at
// rev 1 (edited arguments), and returns the wait.
func parkRev1(t *testing.T, e *env) *Wait {
	t.Helper()
	recs, step, args, cm := e.emailCall(LoopProto)
	e.write(et0.Add(deadline), append(recs, e.emailWait(step, args, cm, 1, deadline))...)
	w := stepByName(t, e.fold(), ToolEmail).Wait
	if w.Head.Rev != 1 {
		t.Fatalf("wait %+v", w)
	}
	return w
}

// A decision binds the wait's rev (J3, J14). For a wait at
// rev 1, a decision signed for rev 0 is kept as evidence and not applied;
// one signed for rev 1 applies, and the call runs under rev 1.
func TestDecisionBindsRev(t *testing.T) {
	e := newEnv(t)
	w := parkRev1(t, e)
	in, sk := Inbox{Store: e.store}, SigningKey{ID: "dk1", Key: decKey}
	sign := func(rev uint32) Decision {
		d := DecisionFor(w, OutcomeApprove)
		d.Rev = rev
		return d
	}
	if _, err := in.Decide(ctx, e.k, user, "d-rev0", sign(0), sk); !errors.Is(err, ErrArgsChanged) {
		t.Fatalf("decision for rev 0 at the inbox: %v, want ErrArgsChanged", err)
	}
	e.offerSignedRaw("d-rev0", sign(0)) // past the inbox's check
	e.wake(e.workerB(nil))
	if email := stepByName(t, e.fold(), ToolEmail); !email.Open() || sum(e.world.Snapshot().Never) != 0 {
		t.Fatalf("a decision signed for rev 0 applied to a rev-1 wait: %+v", email)
	}
	if _, err := in.Decide(ctx, e.k, user, "d-rev1", sign(1), sk); err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerB(nil))
	email := stepByName(t, e.fold(), ToolEmail)
	if len(email.Intents) != 1 || sum(e.world.Snapshot().Never) != 1 {
		t.Fatalf("a decision signed for rev 1 did not apply: %+v", email)
	}
	if decs := recsOf(e.read(), journal.KindDecision); len(decs) != 2 {
		t.Fatalf("decisions %d", len(decs))
	}
	// The approved call keeps the wait's rev: its intent, its key
	// (rev is part of the key, J2) and its result.
	key, err := journal.MintKey(salt, w.Head.Step, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range e.read() {
		if r.Kind != journal.KindTool || r.Step != w.Head.Step {
			continue
		}
		want, _ := journal.StepRecordID(w.Head.Step, r.Phase, 1, 1)
		if r.Rev != 1 || r.ID != want {
			t.Fatalf("%s record rev %d id %q, want rev 1 id %q", r.Phase, r.Rev, r.ID, want)
		}
		if r.Phase == journal.PhaseIntent {
			var ih journal.ToolIntentHead
			_ = DecodeHead(r.Head, &ih)
			if ih.Key != key {
				t.Fatalf("intent key %q, want the rev-1 key %q", ih.Key, key)
			}
		}
	}
	e.wellFormed()
}

// Durable cancel: a cancel that applies after the model answered
// with calls but before their intents were written cancels those calls:
// each gets its intent (or its wait, for email) and then a `canceled`
// result in the cancel's append, so no call in the transcript lacks a
// result and the next turn's request is well formed. Nothing runs.
func TestCancelBeforeIntentsWritten(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	modelAppended := false
	err := e.workerB(func(b Boundary) bool {
		if b.Kind == BModelAfter {
			modelAppended = true
		}
		return modelAppended && b.Kind == BAppendAfter
	}).Wake(ctx, e.k)
	if !errors.Is(err, ErrKilled) {
		t.Fatal(err)
	}
	if s := e.fold(); len(s.Turn().Models) != 1 || len(s.Steps) != 0 {
		t.Fatalf("test setup: want a model step with no tool records, got %+v", s.Turn())
	}
	e.clk.Add(ttl + time.Second)
	e.cancel("c1")
	e.wake(e.workerB(nil))
	s := e.fold()
	if !s.Turn().Ended || s.Turn().Reason != EndCanceled {
		t.Fatalf("turn %+v", s.Turn())
	}
	for _, name := range []string{ToolLookup, ToolCharge, ToolEmail} {
		if got := settledStatus(t, s, name); got != journal.ToolCanceled {
			t.Fatalf("%s %s, want canceled", name, got)
		}
	}
	if l := e.world.Snapshot(); sum(l.Safe)+sum(l.Never)+len(l.KeyedCalls) != 0 || sum(l.ModelCalls) != 1 {
		t.Fatalf("ran after the cancel: %+v", l)
	}
	calls, results := 0, len(toolResults(Transcript(s)))
	for _, m := range Transcript(s) {
		for _, p := range m.Content {
			if _, ok := p.(core.ToolCallPart); ok {
				calls++
			}
		}
	}
	if calls != 3 || results != 3 {
		t.Fatalf("transcript has %d calls and %d results", calls, results)
	}
	e.wellFormed()
}

// A cancel offered while the model call is in flight stops the tool
// batch it answers: the inbox is read again before the batch's intents
// are planned, so no call is dispatched and every call ends `canceled`.
func TestCancelDuringModelCall(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	offered := false
	e.wake(e.worker(ScenarioATools(e.world), func(b Boundary) bool {
		if b.Kind == BModelAfter && !offered {
			offered = true
			e.cancel("c1")
		}
		return false
	}))
	s := e.fold()
	if !s.Turn().Ended || s.Turn().Reason != EndCanceled || len(s.Turn().Models) != 1 {
		t.Fatalf("turn %+v", s.Turn())
	}
	for _, name := range []string{ToolLookup, ToolCharge, ToolEmail} {
		if got := settledStatus(t, s, name); got != journal.ToolCanceled {
			t.Fatalf("%s %s, want canceled", name, got)
		}
	}
	if l := e.world.Snapshot(); sum(l.Safe)+sum(l.Never)+len(l.KeyedCalls) != 0 {
		t.Fatalf("a tool ran after the cancel: %+v", l)
	}
	e.wellFormed()
}

// An approval offered before the wait's deadline, while a
// sibling tool still runs, applies even if the store clock has passed the
// deadline by the time the wake plans again: the inbox is read again
// before an expiry is planned, and the row's At decides.
func TestApprovalInTimeWhileToolRuns(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	g := e.world.Block(ToolLookup)
	const d = 10 * time.Second // under the lease TTL
	w := e.workerB(nil)
	w.RequestExpiry = d
	errc := make(chan error, 1)
	go func() { errc <- w.Wake(ctx, e.k) }()
	recv(t, g.Entered, "lookup's start") // lookup runs; email waits for approval
	wait := stepByName(t, e.fold(), ToolEmail).Wait
	e.decide("d1", wait, OutcomeApprove) // offered at the wait's At: in time
	e.clk.Add(d + time.Second)
	g.Release()
	if err := recv(t, errc, "the wake"); err != nil {
		t.Fatal(err)
	}
	var outcomes []string
	for _, r := range recsOf(e.read(), journal.KindDecision) {
		outcomes = append(outcomes, decisionHead(t, r).Outcome)
	}
	if strings.Join(outcomes, " ") != OutcomeApprove {
		t.Fatalf("decisions %v, want the approval alone", outcomes)
	}
	if got := settledStatus(t, e.fold(), ToolEmail); got != journal.ToolOK || sum(e.world.Snapshot().Never) != 1 {
		t.Fatalf("email %s, ran %d times", got, sum(e.world.Snapshot().Never))
	}
	e.wellFormed()
}

// A cancel offered during the last model call, whose answer is
// text, still wins: the inbox is read again before the turn ends, and
// the turn ends `canceled`, as it does for a cancel during an earlier
// model call.
func TestCancelDuringLastModelCall(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	models := 0
	e.wake(e.worker(ScenarioATools(e.world), func(b Boundary) bool {
		if b.Kind == BModelAfter {
			if models++; models == 2 {
				e.cancel("c1")
			}
		}
		return false
	}))
	s := e.fold()
	if !s.Turn().Ended || s.Turn().Reason != EndCanceled || len(s.Turn().Models) != 2 {
		t.Fatalf("turn %+v, want ended canceled after two model steps", s.Turn())
	}
	e.wellFormed()
}

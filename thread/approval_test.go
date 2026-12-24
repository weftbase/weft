package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// The whole of ADR 0021 §1 in one flow: a call parks (a wait record),
// Pending names it, Decide records the approval and the turn runs it
// through the ordinary chain with Call.Approved set; the boundary closes.
// Format 8: Commitment is the wait's commitment ("m1:…"), not a bare
// SHA-256 of Args; the request's Source replaces its Reason text.
func TestApprovalsParkDecideResume(t *testing.T) {
	ctx := context.Background()
	agent, ran := refundAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1234"}`}),
		wefttest.Say("done"),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	turn, pend := parkSend(t, ctx, s, "refund it")
	if len(pend) != 1 {
		t.Fatalf("Pending: got %d, want 1", len(pend))
	}
	r := pend[0]
	if r.Call.ID != "call_1" || r.Call.Name != "refund" || string(r.Call.Args) != `{"order_id":"1234"}` || r.Turn != turn.ID() {
		t.Fatalf("pending request: %+v", r)
	}
	if !strings.HasPrefix(commitmentOf(t, r.ID), "m1:") || r.State != thread.ToolApprovalOpen || r.Approvers != 1 || waitIDOf(t, r.ID) == "" || r.Session != s.Key() {
		t.Fatalf("request commitment %q, state %q, quorum %d, id %q", commitmentOf(t, r.ID), r.State, r.Approvers, r.ID)
	}
	if got := ran.snapshot(); len(got) != 0 {
		t.Fatalf("gated tool ran before any decision: %v", got)
	}
	next := decide(t, ctx, s, approveCall("call_1"))
	if next == nil || next.ID() != turn.ID() {
		t.Fatalf("Decide's handle %v, want the parked turn %s", next, turn.ID())
	}
	if res := finish(t, next); res.Text() != "done" {
		t.Fatalf("reply %q", res.Text())
	}
	if got := ran.snapshot(); len(got) != 1 || !got[0] {
		t.Fatalf("approved run: Approved flags %v, want [true]", got)
	}
	if got := mustPending(t, s); len(got) != 0 {
		t.Fatalf("Pending after the run: %d", len(got))
	}
	results := resultParts(mustMessages(t, s))
	if len(results) != 1 || results[0].Content != "refunded 1234" || results[0].IsError {
		t.Fatalf("results: %+v", results)
	}
}

// A parked request survives a restart (requests and decisions are
// records): the reopened session lists it and decides it, and the
// denial is durable truth — a decision record with its outcome, reason
// and approver — not just model text. Both backends.
func TestApprovalsRestartDecideResume(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		agent, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"77"}`}))
		s := mustCreate(t, ctx, st, agent)
		parkSend(t, ctx, s, "refund it")
		mustClose(t, ctx, s)
		resumed, _ := refundAgent(wefttest.Say("denied noted"))
		s2 := mustOpen(t, ctx, st, s.Key().ID, resumed)
		pend := mustPending(t, s2)
		if len(pend) != 1 || pend[0].Call.ID != "call_1" {
			t.Fatalf("Pending after restart: %+v", pend)
		}
		decide(t, ctx, s2, denyCall("call_1", "not on call"))
		idle(t, ctx, s2)
		results := resultParts(mustMessages(t, s2))
		if len(results) != 1 || !results[0].IsError || results[0].Content != "DENIED: not on call" {
			t.Fatalf("denied result: %+v", results)
		}
		var found bool
		for _, e := range audit(t, s2) {
			if e.Kind == thread.AuditDecision && e.ApprovalID == pend[0].ID {
				found = true
				if e.Outcome != core.OutcomeDeny || !e.Applied || e.Actor == "" {
					t.Fatalf("decision row: %+v", e)
				}
			}
		}
		if !found {
			t.Fatal("no decision record after restart-and-decide")
		}
	})
}

// A boundary with two parked calls takes partial decisions without
// continuing the turn — the half-decided state is durable — and the turn
// continues only when the last one lands: Decide returns nil until then.
func TestApprovalsPartialDecisions(t *testing.T) {
	ctx := context.Background()
	agent, ran := refundAgent(
		wefttest.ToolCalls(
			wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1"}`},
			wefttest.Call{Name: "refund", ID: "call_2", Args: `{"order_id":"2"}`},
		),
		wefttest.Say("both resolved"),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	if _, pend := parkSend(t, ctx, s, "refund both"); len(pend) != 2 {
		t.Fatalf("Pending: got %d, want 2", len(pend))
	}
	if next := decide(t, ctx, s, approveCall("call_1")); next != nil {
		t.Fatal("a half-decided boundary returned a continuation")
	}
	idle(t, ctx, s)
	if got := mustPending(t, s); len(got) != 1 || got[0].Call.ID != "call_2" {
		t.Fatalf("Pending after a partial decide: %+v", got)
	}
	res := finish(t, decide(t, ctx, s, denyCall("call_2", "second refusal")))
	if res.Text() != "both resolved" {
		t.Fatalf("reply %q", res.Text())
	}
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("executions: %v, want only the approved one", got)
	}
	r1, _ := resultOf(s, "call_1")
	r2, _ := resultOf(s, "call_2")
	if r1.Content != "refunded 1" || r1.IsError || r2.Content != "DENIED: second refusal" || !r2.IsError {
		t.Fatalf("results: %+v, %+v", r1, r2)
	}
}

// A request past its expiry is denied with the expiry text by the wake
// that finds it lapsed (ADR 0021 §5), and the lapse is on the record: an
// `expired` decision. The Storage's clock (and the store's) moves only
// when the test moves it. The test wakes the session itself: a Worker's
// Run could wake it at the deadline before the test's wake does.
func TestApprovalsExpiry(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock()
	agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("expired noted"))
	s := mustCreateManual(t, ctx, thread.Memory(thread.WithClock(clock)), agent, thread.ApprovalExpiry(time.Minute))
	turn, err := s.Send(ctx, core.User("refund it"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	if stateNow(turn) != thread.TurnAwaitingApproval {
		t.Fatalf("outcome %v, want parked", stateNow(turn))
	}
	pend := mustPending(t, s)
	if len(pend) != 1 {
		t.Fatalf("pending %v", pend)
	}
	if want := clock.Now().Add(time.Minute); !pend[0].ExpiresAt.Equal(want) {
		t.Fatalf("expiry %v, want %v", pend[0].ExpiresAt, want)
	}
	clock.Advance(time.Minute + time.Millisecond)
	next, err := continueTurn(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	if next == nil || next.ID() != turn.ID() {
		t.Fatalf("Continue's handle %v, want the parked turn %s", next, turn.ID())
	}
	finish(t, next)
	if got := ran.snapshot(); len(got) != 0 {
		t.Fatalf("an expired call ran: %v", got)
	}
	r, _ := resultOf(s, "call_1")
	if !r.IsError || !strings.HasPrefix(r.Content, "DENIED: expired: no decision before ") {
		t.Fatalf("expired result: %+v", r)
	}
	if n := auditCount(t, s, func(e thread.AuditEntry) bool {
		return e.Kind == thread.AuditDecision && e.Outcome == core.OutcomeExpired && e.Applied
	}); n != 1 {
		t.Fatalf("expired decisions: %d, want 1", n)
	}
}

// A rule that asks for a person leaves the trail saying so (Via
// ViaRule, "declined", never applied) and the call parks (ADR 0021 §2).
func TestRuleAsksAPerson(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var seen *core.ToolCallPart
	agent, _ := ruleAgent(1, func(_ context.Context, c core.ToolCallPart) core.Verdict {
		mu.Lock()
		seen = &c
		mu.Unlock()
		return core.AskApprover()
	}, wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("parked then run"))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	parkSend(t, ctx, s, "refund it")
	mu.Lock()
	defer mu.Unlock()
	if seen == nil || seen.ID != "call_1" || seen.Name != "refund" {
		t.Fatalf("rule never consulted: %+v", seen)
	}
	if got := len(mustPending(t, s)); got != 1 {
		t.Fatalf("Pending %d", got)
	}
	if n := auditCount(t, s, func(e thread.AuditEntry) bool {
		return e.Via == thread.ViaRule && e.Outcome == core.Outcome("declined") && !e.Applied
	}); n != 1 {
		t.Fatalf("declined rows: %d, trail %+v", n, audit(t, s))
	}
}

// A rule's approval never parks and the call runs at once, Approved; the
// decision is the record (ADR 0021 §2): the chain writes the wait it
// decides beside its decision in one append, Via ViaRule, its Actor the
// tool's name.
func TestRuleDecides(t *testing.T) {
	ctx := context.Background()
	agent, ran := ruleAgent(1, func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoApprove() },
		wefttest.ToolCalls(wefttest.Call{Name: "refund", Args: `{"order_id":"9"}`}),
		wefttest.Say("ran"),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	if res := settled(t, ctx, s, "refund 9"); res.Text() != "ran" {
		t.Fatalf("reply %q", res.Text())
	}
	if got := ran.snapshot(); len(got) != 1 || !got[0] {
		t.Fatalf("rule-approved call: Approved flags %v", got)
	}
	if n := countKind(s, "wait"); n != 1 || len(mustPending(t, s)) != 0 {
		t.Fatalf("a rule-decided call wrote %d wait records, pending %d", n, len(mustPending(t, s)))
	}
	var found bool
	for _, e := range audit(t, s) {
		if e.Kind == thread.AuditDecision {
			found = true
			if e.Via != thread.ViaRule || e.Outcome != core.OutcomeApprove || e.Actor != "refund" || !e.Applied {
				t.Fatalf("rule decision row: %+v", e)
			}
		}
	}
	if !found {
		t.Fatal("no decision record for the rule's approval")
	}
	if results := resultParts(mustMessages(t, s)); len(results) != 1 || results[0].Content != "refunded 9" {
		t.Fatalf("results: %+v", results)
	}
}

// A panicking rule is contained, read as asking a person, and audited
// ("panic" evidence, Via ViaRule); the call waits.
func TestRulePanicContained(t *testing.T) {
	ctx := context.Background()
	agent, _ := ruleAgent(1, func(context.Context, core.ToolCallPart) core.Verdict { panic("no tty") },
		wefttest.ToolCalls(wefttest.Call{Name: "refund"}))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	parkSend(t, ctx, s, "refund it")
	if n := auditCount(t, s, func(e thread.AuditEntry) bool {
		return e.Via == thread.ViaRule && e.Outcome == core.Outcome("panic")
	}); n != 1 {
		t.Fatalf("panic rows: %d", n)
	}
}

// The park path leaves exactly one wait per call, and a decision when
// one lands (ADR 0021 §2): the history is the open, the answer, and the
// close it made, at the answer's seq.
func TestApprovalsAuditCompleteness(t *testing.T) {
	ctx := context.Background()
	agent, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	_, pend := parkSend(t, ctx, s, "refund it")
	if a := audit(t, s); len(a) != 1 || a[0].Kind != thread.AuditRequested || a[0].ApprovalID != pend[0].ID || a[0].Tool != "refund" {
		t.Fatalf("park trail: %+v", a)
	}
	finish(t, decide(t, ctx, s, resolveCall("call_1", `{"status":"already refunded"}`)))
	a := audit(t, s)
	if len(a) != 3 || a[1].Kind != thread.AuditDecision || a[1].Outcome != core.OutcomeResolve || !a[1].Applied ||
		a[2].Kind != thread.AuditClosed || a[2].Outcome != core.OutcomeResolve || a[2].Seq != a[1].Seq {
		t.Fatalf("trail after resolve: %+v", a)
	}
	results := resultParts(mustMessages(t, s))
	if len(results) != 1 || results[0].Content != `{"status":"already refunded"}` || results[0].IsError {
		t.Fatalf("resolved result: %+v", results)
	}
}

// An answer for an approval the session never opened fails with
// ErrNotFound before anything is recorded (ADR 0021 §1); another answer
// on the call after it ran is ErrApprovalClosed.
func TestDecideErrNotPending(t *testing.T) {
	ctx := context.Background()
	agent, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	_, pend := parkSend(t, ctx, s, "refund it")
	before := len(mustEntries(t, s))
	bogus := forged(t, pend[0].ID, func(a *engine.ApprovalRef) { a.Step += "x" })
	if err := approvalHandle(s, bogus).Deny(ctx, "x"); !errors.Is(err, thread.ErrNotFound) {
		t.Fatalf("an approval never opened: %v, want ErrNotFound", err)
	}
	idle(t, ctx, s)
	if got := len(mustEntries(t, s)); got != before {
		t.Fatalf("a refused Decide recorded something: %d records, want %d", got, before)
	}
	finish(t, decide(t, ctx, s, approveCall("call_1")))
	if _, err := decideAll(ctx, s, denyCall("call_1", "too late").Bind(pend[0])); !errors.Is(err, thread.ErrApprovalClosed) {
		t.Fatalf("re-decide: %v, want ErrApprovalClosed", err)
	}
	// The same decision again is a redelivery, not an error.
	if _, err := decideAll(ctx, s, approveCall("call_1").Bind(pend[0])); err != nil {
		t.Fatalf("the same decision again: %v, want nil", err)
	}
}

// A wake of a session with no open boundary and nothing queued starts
// nothing: never a no-op run.
func TestWakeWithoutBoundaryRunsNothing(t *testing.T) {
	ctx := context.Background()
	agent, _ := refundAgent(wefttest.Say("nothing"))
	s := mustCreateManual(t, ctx, thread.Memory(), agent)
	if turn, err := continueTurn(ctx, s); err != nil || turn != nil {
		t.Fatalf("a wake of an idle session = %v, %v; want nil, nil", turn, err)
	}
	if n := len(mustEntries(t, s)); n != 0 {
		t.Fatalf("a wake of an idle session wrote %d records", n)
	}
}

// A Send while approvals are pending is queued (ADR 0021 §5) and runs
// only after the boundary resolves: the parked turn ends first, the
// follow-up second.
func TestSendQueuedBehindBoundary(t *testing.T) {
	ctx := context.Background()
	agent, _ := refundAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"5"}`}),
		wefttest.Say("resumed"),
		wefttest.Say("second turn"),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	first, _ := parkSend(t, ctx, s, "refund it")
	t2, err := s.Send(ctx, core.User("and then?"))
	if err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	if stateNow(t2) != thread.TurnQueued {
		t.Fatalf("the queued send settled %v behind an open boundary", stateNow(t2))
	}
	if res := finish(t, decide(t, ctx, s, approveCall("call_1"))); res.Text() != "resumed" {
		t.Fatalf("continuation %q", res.Text())
	}
	if res := finish(t, t2); res.Text() != "second turn" {
		t.Fatalf("queued send: got %q", res.Text())
	}
	var ends []string
	for _, e := range records(t, s) {
		if e.Kind == journal.KindTurn && e.Phase == journal.PhaseEnd {
			var h struct {
				TurnID string `json:"turn_id"`
			}
			_ = json.Unmarshal(e.Head, &h)
			ends = append(ends, h.TurnID)
		}
	}
	if len(ends) != 2 || ends[0] != first.ID() || ends[1] != t2.ID() {
		t.Fatalf("turn ends %v, want %s then %s", ends, first.ID(), t2.ID())
	}
}

// OnApproval tells each parked call once, after its wait is durable,
// and a panic in it is contained (ADR 0021 §5).
func TestOnApprovalTellsEachPark(t *testing.T) {
	ctx := context.Background()
	agent, _ := refundAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}, wefttest.Call{Name: "refund", ID: "call_2"}),
		wefttest.Say("done"),
	)
	var mu sync.Mutex
	var got []thread.ToolApproval
	s := mustCreate(t, ctx, thread.Memory(thread.OnApproval(func(_ context.Context, r thread.ToolApproval) {
		mu.Lock()
		got = append(got, r)
		n := len(got)
		mu.Unlock()
		if n == 1 {
			panic("push pipeline hiccup") // contained, and the second is still told
		}
	})), agent)
	parkSend(t, ctx, s, "refund both")
	idle(t, ctx, s)
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 || got[0].Call.ID != "call_1" || got[1].Call.ID != "call_2" {
		t.Fatalf("OnApproval deliveries: %+v", got)
	}
	for _, r := range got {
		if r.Session != s.Key() || r.ExpiresAt.IsZero() || r.State != thread.ToolApprovalOpen || waitIDOf(t, r.ID) == "" {
			t.Fatalf("OnApproval told an approval that is not the durable one: %+v", r)
		}
	}
}

// An open boundary holds compaction: a hand-built compaction offered
// over it is not applied (the dangling tail stays raw for its
// decisions). Format 8: the row is offered and the wake keeps it as
// evidence, so no compaction record appears.
func TestCompactionWaitsForBoundary(t *testing.T) {
	ctx := context.Background()
	agent, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund"}))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	parkSend(t, ctx, s, "refund it")
	first := mustEntries(t, s)[0].ID
	err := s.ApplyCompaction(ctx, thread.CompactionPlan{Leaf: mustLeaf(t, s), Reason: "manual", Summary: "everything so far", FirstKept: first})
	if err == nil {
		idle(t, ctx, s)
	}
	if n := countKind(s, "compaction"); n != 0 {
		t.Fatalf("a compaction applied over an open boundary (%d records)", n)
	}
	if len(mustPending(t, s)) != 1 {
		t.Fatal("the boundary closed")
	}
}

// The parked boundary in the caller's view: the context holds the
// parked calls as the model made them. Format 8 shows the open calls
// with no result (format 7 repaired them as "interrupted" in the view).
func TestApprovalContextAfterPark(t *testing.T) {
	ctx := context.Background()
	agent, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	parkSend(t, ctx, s, "refund it")
	msgs := mustMessages(t, s)
	if len(msgs) != 2 || len(msgs[1].Content) != 1 || msgs[1].Content[0].(core.ToolCallPart).ID != "call_1" {
		t.Fatalf("caller view over a boundary: %+v", msgs)
	}
	if results := resultParts(msgs); len(results) != 0 {
		t.Fatalf("results over a boundary: %+v", results)
	}
}

// A boundary whose every call is decided must not wedge a Send, even
// when the session was reopened between the decision's offer and the
// wake that applies it (the crash window): the reopened session's Send
// runs the decided call, then takes its own turn (ADR 0021 §1).
func TestSendOverDecidedBoundaryResumes(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	agent1, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"4"}`}))
	s1 := mustCreateManual(t, ctx, st, agent1)
	turn, err := s1.Send(ctx, core.User("refund it"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s1)
	if _, err := wait(t, turn); err != nil || stateNow(turn) != thread.TurnAwaitingApproval {
		t.Fatalf("parked = %v, %v", err, stateNow(turn))
	}
	decide(t, ctx, s1, approveCall("call_1")) // offered, never woken
	mustClose(t, ctx, s1)
	agent2, ran := refundAgent(wefttest.Say("resumed after reopen"), wefttest.Say("the follow-up"))
	s2 := mustOpen(t, ctx, st, s1.Key().ID, agent2)
	t2, err := s2.Send(ctx, core.User("carry on"))
	if err != nil {
		t.Fatal(err)
	}
	if res := finish(t, t2); res.Text() != "the follow-up" {
		t.Fatalf("follow-up %q", res.Text())
	}
	if got := ran.snapshot(); len(got) != 1 || !got[0] {
		t.Fatalf("approved call after reopen: %v", got)
	}
	if r, _ := resultOf(s2, "call_1"); r.Content != "refunded 4" {
		t.Fatalf("result: %+v", r)
	}
}

// Two goroutines deciding the boundary's calls at once: both decisions
// land, both calls run, and the race detector stays quiet.
func TestDecideConcurrent(t *testing.T) {
	ctx := context.Background()
	agent, ran := refundAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}, wefttest.Call{Name: "refund", ID: "call_2"}),
		wefttest.Say("both decided"),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	_, pend := parkSend(t, ctx, s, "refund both")
	var wg sync.WaitGroup
	for _, r := range pend {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := decideAll(ctx, s, approveCall(r.Call.ID).Bind(r)); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	idle(t, ctx, s)
	eventually(t, func() bool { return len(ran.snapshot()) == 2 && len(contextTexts(s)) > 0 })
	if got := contextTexts(s); got[len(got)-1] != "both decided" {
		t.Fatalf("context %v", got)
	}
}

// The resolve_error outcome resolves the call with the content
// verbatim, marked as an error the model sees (ADR 0021 §1).
func TestResolveErrorDecision(t *testing.T) {
	ctx := context.Background()
	agent, ran := refundAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"12"}`}),
		wefttest.Say("noted the failure"),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	parkSend(t, ctx, s, "refund it")
	finish(t, decide(t, ctx, s, resolveErrorCall("call_1", "the payments API is down")))
	if r, _ := resultOf(s, "call_1"); !r.IsError || r.Content != "the payments API is down" {
		t.Fatalf("resolve_error result: %+v", r)
	}
	if len(ran.snapshot()) != 0 {
		t.Fatal("a resolved call ran")
	}
	if n := auditCount(t, s, func(e thread.AuditEntry) bool {
		return e.Kind == thread.AuditDecision && e.Outcome == core.OutcomeResolveError
	}); n != 1 {
		t.Fatalf("resolve_error decisions: %d", n)
	}
}

// Under a quorum of 2 a grant match is not an approval that completes the
// boundary: the call parks, and two distinct approvers complete it.
// Decision (2026-11-12): above one only signed approvals count — a
// session grant (an unsigned verdict) counts for nothing there, so the
// call needs two signed approvals, not the grant plus one.
func TestQuorumGrantMatchWaitsForSecondDecision(t *testing.T) {
	ctx := context.Background()
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
	bob := thread.ApproverKey{ID: "bob", Secret: []byte("bob's sixteen-byte secret!!")}
	agent, ran := quorumAgent(2,
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1234"}`}),
		wefttest.Say("done"),
	)
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, alice, bob))), agent)
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "refund", Args: []thread.Arg{thread.ArgEquals("/order_id", "1234")}}); err != nil {
		t.Fatal(err)
	}
	parkSend(t, ctx, s, "refund it")
	if got := ran.snapshot(); len(got) != 0 {
		t.Fatalf("the tool ran before the quorum completed: %v", got)
	}
	if next, err := submitSigned(ctx, s, signFor(t, ctx, s, alice, approveCall("call_1"))); err != nil || next != nil {
		t.Fatalf("one approval of two: %v, %v", next, err)
	}
	idle(t, ctx, s)
	if got := mustPending(t, s); len(got) != 1 {
		t.Fatalf("Pending after one approval: %d, want 1", len(got))
	}
	next, err := submitSigned(ctx, s, signFor(t, ctx, s, bob, approveCall("call_1")))
	if err != nil {
		t.Fatal(err)
	}
	finish(t, next)
	if got := ran.snapshot(); len(got) != 1 || !got[0] {
		t.Fatalf("approved run: Approved flags %v, want [true]", got)
	}
}

// A rule's approval under a quorum of 2 leaves the call pending instead
// of running it: the rule's verdict is unsigned and counts for nothing
// above one, so two signed approvals complete it.
func TestQuorumRuleApprovalWaitsForSignedDecisions(t *testing.T) {
	ctx := context.Background()
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
	bob := thread.ApproverKey{ID: "bob", Secret: []byte("bob's sixteen-byte secret!!")}
	agent, ran := ruleAgent(2, func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoApprove() },
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1234"}`}),
		wefttest.Say("done"),
	)
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, alice, bob))), agent)
	parkSend(t, ctx, s, "refund it")
	if got := ran.snapshot(); len(got) != 0 {
		t.Fatalf("the tool ran on the rule's approval: %v", got)
	}
	if _, err := submitSigned(ctx, s, signFor(t, ctx, s, alice, approveCall("call_1"))); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	if len(ran.snapshot()) != 0 || len(mustPending(t, s)) != 1 {
		t.Fatal("the rule's verdict and one signed approval completed a quorum of two")
	}
	next, err := submitSigned(ctx, s, signFor(t, ctx, s, bob, approveCall("call_1")))
	if err != nil {
		t.Fatal(err)
	}
	finish(t, next)
	if got := ran.snapshot(); len(got) != 1 || !got[0] {
		t.Fatalf("approved run: Approved flags %v, want [true]", got)
	}
}

// A deny mints no standing approval; only ApproveAlways grants (ADR
// 0021 §4): the next such call still parks.
func TestDenyAlwaysMintsNoGrant(t *testing.T) {
	ctx := context.Background()
	agent, ran := refundAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1"}`}),
		wefttest.Say("ok"),
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_2", Args: `{"order_id":"1"}`}),
		wefttest.Say("ok again"),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	parkSend(t, ctx, s, "refund it")
	finish(t, decide(t, ctx, s, denyCall("call_1", "not allowed")))
	if len(mustGrants(t, s)) != 0 || len(ran.snapshot()) != 0 {
		t.Fatalf("grants %+v, ran %v", mustGrants(t, s), ran.snapshot())
	}
	if _, pend := parkSend(t, ctx, s, "refund it again"); len(pend) != 1 {
		t.Fatalf("Pending after re-issuing the call: %d, want 1", len(pend))
	}
}

// A call id the model re-issues is a fresh occurrence: a grant-decided
// second occurrence is not folded together with the first one's denial
// (ADR 0007 lets call ids repeat; ADR 0021 scopes by occurrence).
func TestRepeatedCallIDOccurrencesStaySeparate(t *testing.T) {
	ctx := context.Background()
	agent, ran := refundAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", Args: `{"order_id":"1"}`, ID: "call_9"}),
		wefttest.ToolCalls(wefttest.Call{Name: "refund", Args: `{"order_id":"1"}`, ID: "call_9"}),
		wefttest.Say("done"),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	parkSend(t, ctx, s, "refund it")
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "refund", Args: []thread.Arg{thread.ArgEquals("/order_id", "1")}}); err != nil {
		t.Fatal(err)
	}
	// The first occurrence is denied; the model re-issues call_9 and the
	// grant decides the second.
	finish(t, decide(t, ctx, s, denyCall("call_9", "changed my mind")))
	if got := ran.snapshot(); len(got) != 1 || !got[0] {
		t.Fatalf("granted re-issue: Approved flags %v, want [true]", got)
	}
	var contents []string
	for _, r := range resultParts(mustMessages(t, s)) {
		if r.CallID == "call_9" {
			contents = append(contents, r.Content)
		}
	}
	if len(contents) != 2 || contents[0] != "DENIED: changed my mind" || contents[1] != "refunded 1" {
		t.Fatalf("call_9 results %q", contents)
	}
}

// A resolve beside an approval under a quorum: one approval leaves the
// call open, and a resolve arriving beside it decides. Decisions
// (2026-11-12): resolve and resolve_error decide at once even after
// partial approvals — format 7 denied it as "conflicting decisions" —
// and under a quorum only signed decisions count, so the resolve is
// signed (an unsigned one is refused, ErrSignatureRequired).
func TestResolveBesideApproveConflicts(t *testing.T) {
	ctx := context.Background()
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
	agent, ran := quorumAgent(2,
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1"}`}),
		wefttest.Say("ok"),
	)
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, alice))), agent)
	parkSend(t, ctx, s, "refund it")
	if next, err := submitSigned(ctx, s, signFor(t, ctx, s, alice, approveCall("call_1"))); err != nil || next != nil {
		t.Fatalf("one approval of two: %v, %v", next, err)
	}
	idle(t, ctx, s)
	if _, err := decideAll(ctx, s, bind(s, resolveCall("call_1", "41"))); !errors.Is(err, thread.ErrSignatureRequired) {
		t.Fatalf("an unsigned resolve under a quorum = %v, want ErrSignatureRequired", err)
	}
	if len(mustPending(t, s)) != 1 {
		t.Fatal("an unsigned resolve decided under a quorum")
	}
	next, err := submitSigned(ctx, s, signFor(t, ctx, s, alice, resolveCall("call_1", "42")))
	if err != nil {
		t.Fatal(err)
	}
	finish(t, next)
	if got := ran.snapshot(); len(got) != 0 {
		t.Fatalf("a resolved call ran: %v", got)
	}
	if r, _ := resultOf(s, "call_1"); r.Content != "42" || r.IsError {
		t.Fatalf("approve-then-resolve: %+v", r)
	}
}

// A request's Commitment (its commitment) and arguments are the same in
// the process that parked the call and in one that reopened the session,
// whatever bytes the model wrote ("<", ">", "&", spaces): a decision
// bound before the restart still answers the request after it. Format
// 8: the commitment is the wait's ("m1:…"), not SHA-256 of Args.
func TestRequestArgsHashSurvivesReopen(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		agent, ran := runAgent(
			wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c1", Args: `{"command": "echo <b> & c", "dir": "/ws"}`}),
			wefttest.Say("done"),
		)
		s := mustCreate(t, ctx, st, agent)
		_, pend := parkSend(t, ctx, s, "go")
		live := pend[0]
		var shown runInput
		if err := json.Unmarshal(live.Call.Args, &shown); err != nil || shown.Command != "echo <b> & c" {
			t.Fatalf("the request's arguments are not the model's: %s (%v)", live.Call.Args, err)
		}
		decision := denyCall(live.Call.ID, "no").Bind(live)
		mustClose(t, ctx, s)
		s2 := mustOpen(t, ctx, st, s.Key().ID, agent)
		reopened := mustPending(t, s2)[0]
		if string(reopened.Call.Args) != string(live.Call.Args) || commitmentOf(t, reopened.ID) != commitmentOf(t, live.ID) || waitIDOf(t, reopened.ID) != waitIDOf(t, live.ID) {
			t.Fatalf("the request changed across the reopen:\n live     %+v\n reopened %+v", live, reopened)
		}
		if _, err := decideAll(ctx, s2, decision); err != nil {
			t.Fatalf("a decision bound before the restart: %v", err)
		}
		idle(t, ctx, s2)
		if len(ran.snapshot()) != 0 {
			t.Fatal("a denied call ran")
		}
	})
}

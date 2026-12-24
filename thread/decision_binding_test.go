package thread_test

import (
	"context"
	"errors"
	"testing"

	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/thread"
)

// An answer is bound to what its decider was shown: the approval id
// names the call's occurrence (its wait) and its arguments (their
// commitment). A page left open on an earlier occurrence of a reused
// call id — the refund of order 1, denied since — must not approve the
// later one that reuses the id for order 2: its handle is closed, and
// an id mixing the two occurrences names no approval. Both are checked
// before anything is recorded; the decision record names the wait it
// answers.
func TestDecisionBindsWhatWasShown(t *testing.T) {
	ctx := context.Background()
	call := func(order string) wefttest.Step {
		return wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"` + order + `"}`})
	}
	agent, _ := refundAgent(call("1"), wefttest.Say("ok"), call("2"), wefttest.Say("ok"))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	_, pend := parkSend(t, ctx, s, "refund 1")
	shown := pend[0] // the page an approver left open
	finish(t, decide(t, ctx, s, denyCall("call_1", "no")))
	_, pend = parkSend(t, ctx, s, "refund 2")
	second := pend[0]
	if second.Call.ID != shown.Call.ID || waitIDOf(t, second.ID) == waitIDOf(t, shown.ID) || commitmentOf(t, second.ID) == commitmentOf(t, shown.ID) {
		t.Fatalf("want a second occurrence of call_1: %+v vs %+v", second, shown)
	}
	if _, err := decideAll(ctx, s, approveCall("call_1").Bind(shown)); !errors.Is(err, thread.ErrApprovalClosed) {
		t.Fatalf("approving the occurrence the page showed: err = %v, want ErrApprovalClosed", err)
	}
	mixed := second
	mixed.ID = forged(t, second.ID, func(a *engine.ApprovalRef) { a.WaitID = waitIDOf(t, shown.ID) })
	if _, err := decideAll(ctx, s, approveCall("call_1").Bind(mixed)); !errors.Is(err, thread.ErrNotFound) {
		t.Fatalf("approving the occurrence the page showed, with today's step: err = %v, want ErrNotFound", err)
	}
	mixed.ID = forged(t, second.ID, func(a *engine.ApprovalRef) { a.Commitment = commitmentOf(t, shown.ID) })
	if _, err := decideAll(ctx, s, approveCall("call_1").Bind(mixed)); !errors.Is(err, thread.ErrNotFound) {
		t.Fatalf("approving the arguments the page showed: err = %v, want ErrNotFound", err)
	}
	idle(t, ctx, s)
	if p := mustPending(t, s); len(p) != 1 || countKind(s, "decision") != 1 {
		t.Fatalf("a refused decision recorded something: pending %+v", p)
	}
	ok := approveCall("call_1").Bind(second)
	ok.Who = "merchant:42"
	finish(t, mustDecide(t, ctx, s, ok))
	var recorded *thread.AuditEntry
	for _, e := range audit(t, s) {
		if e.Kind == thread.AuditDecision && e.ApprovalID == second.ID {
			recorded = &e
		}
	}
	if recorded == nil || recorded.Actor != "merchant:42" || !recorded.Applied {
		t.Fatalf("decision row = %+v, want the request the decider saw", recorded)
	}
}

// mustDecide offers already-bound decisions.
func mustDecide(t *testing.T, ctx context.Context, s *thread.Session, ds ...answer) *thread.Turn {
	t.Helper()
	next, err := decideAll(ctx, s, ds...)
	if err != nil {
		t.Fatalf("decide: %v", err)
	}
	return next
}

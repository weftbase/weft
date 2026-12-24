package thread_test

import (
	"context"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// J6: Fork reads no clock. A wait open at the fork point is
// copied open, whatever the local wall clock says; the fork's first wake
// expires it once its deadline passes on the store's clock. The store
// clock is pinned at 2026-10-01, far from the wall clock, and the
// request expiry is 24h.
func TestForkWaitExpiresOnTheStoreClock(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock()
	agent, ran := refundAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1"}`}),
		wefttest.Say("lapsed"),
	)
	// The Storage's clock stays put while the store's moves (NewStorage
	// leaves the store its own clock): the expiry follows the store's.
	// The test wakes both sessions itself.
	st := over(t, memstore.New(clock.Now), thread.WithClock(newFakeClock()))
	s := mustCreateManual(t, ctx, st, agent, thread.ApprovalExpiry(24*time.Hour))
	turn, err := s.Send(ctx, core.User("refund it"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	if st := stateNow(turn); st != thread.TurnAwaitingApproval {
		t.Fatalf("the origin's turn is %v, want parked", st)
	}
	es := mustEntries(t, s)
	f := mustForkManual(t, ctx, s, es[len(es)-1].ID)
	if p := mustPending(t, f); len(p) != 1 {
		t.Fatalf("fork pending %v with no store time passed, want the copied wait open", p)
	}
	wakeOK(t, f)
	if p := mustPending(t, f); len(p) != 1 {
		t.Fatalf("fork pending %v after a wake inside the deadline, want the wait open", p)
	}
	clock.Advance(24*time.Hour + time.Second)
	wakeOK(t, f)
	if p := mustPending(t, f); len(p) != 0 {
		t.Fatalf("fork pending %v after its deadline on the store clock, want it expired", p)
	}
	if n := auditCount(t, f, func(e thread.AuditEntry) bool {
		return e.Kind == thread.AuditDecision && e.Outcome == core.OutcomeExpired
	}); n != 1 {
		t.Fatalf("the fork recorded %d expired decisions, want 1", n)
	}
	if len(mustPending(t, s)) != 1 {
		t.Fatalf("origin pending %d, want its own wait untouched", len(mustPending(t, s)))
	}
	if len(ran.snapshot()) != 0 {
		t.Error("the expired call ran")
	}
}

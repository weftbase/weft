package thread_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// A queued turn canceled through another reference is dropped for the
// sender's handle too: the drop is in the records (the cancel's drop
// mark), and every Session reads it.
func TestCancelQueuedFromAnotherSessionDrops(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	s, first, r := busy(t, ctx, st, []wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("done")})
	queued, err := s.Send(ctx, core.User("later"))
	if err != nil {
		t.Fatal(err)
	}
	other := st.Session(s.Key()) // another reference to the session
	if err := other.Turn(queued.ID()).Cancel(ctx); err != nil {
		t.Fatalf("Cancel from another Session = %v", err)
	}
	r.open()
	if _, err := wait(t, first); err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, queued); !errors.Is(err, thread.ErrDropped) || stateNow(queued) != thread.TurnDropped {
		t.Fatalf("the sender's handle = %v, %v; want ErrDropped, dropped", err, stateNow(queued))
	}
}

// J6: Decide judged a request's expiry on the Session's local
// clock. The store's clock judges it: a local clock past the expiry with
// the store's before it decides; the store's past it fails ErrExpired
// whatever the local clock says.
func TestDecideJudgesExpiryOnTheStoreClock(t *testing.T) {
	ctx := context.Background()
	store, local := newFakeClock(), newFakeClock()
	agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"),
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_2"}), wefttest.Say("late"))
	// The store keeps its own clock under NewStorage: the Storage's clock
	// is the local one.
	s := mustCreate(t, ctx, over(t, memstore.New(store.Now), thread.WithClock(local)), agent, thread.ApprovalExpiry(time.Minute))
	_, pend := parkSend(t, ctx, s, "refund it")
	// The turn reads parked once the park is recorded, before the wake that
	// recorded it releases its lease: the jump waits for that wake to end.
	idle(t, ctx, s)
	local.Advance(time.Hour) // the local clock runs ahead
	finish(t, decide(t, ctx, s, approveCall("call_1").Bind(pend[0])))
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("the call approved before the store's expiry ran %d times", len(got))
	}
	_, pend = parkSend(t, ctx, s, "and another")
	idle(t, ctx, s)            // no wake holds a lease across the jump
	store.Advance(time.Minute) // the store's clock reaches the expiry; the local one is ahead already
	if _, err := decideAll(ctx, s, approveCall("call_2").Bind(pend[0])); !errors.Is(err, thread.ErrApprovalExpired) {
		t.Fatalf("Decide past the store's expiry = %v, want ErrExpired", err)
	}
	idle(t, ctx, s)
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("the lapsed call ran")
	}
}

// A Decide batch is offered row by row, so one that failed part
// way is retried whole: the decisions it already offered (or that the
// wake already applied) are redeliveries, never ErrNotPending, and the
// retry completes the boundary.
func TestDecideBatchRetriesWhole(t *testing.T) {
	ctx := context.Background()
	agent, ran := refundAgent(wefttest.ToolCalls(
		wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"1"}`},
		wefttest.Call{Name: "refund", ID: "c2", Args: `{"order_id":"2"}`},
	), wefttest.Say("both done"))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	parked, pend := parkSend(t, ctx, s, "refund both")
	d1, d2 := approveCall("c1").Bind(pend[0]), denyCall("c2", "no").Bind(pend[1])
	if next, err := decideAll(ctx, s, d1); err != nil || next != nil { // the batch's first row landed, then it failed
		t.Fatalf("first row = %v, %v", next, err)
	}
	idle(t, ctx, s)
	next, err := decideAll(ctx, s, d1, d2)
	if err != nil || next == nil || next.ID() != parked.ID() {
		t.Fatalf("the whole batch again = %v, %v; want the continuation", next, err)
	}
	if res := finish(t, next); res.Text() != "both done" {
		t.Fatalf("continued to %q", res.Text())
	}
	if got := ran.snapshot(); len(got) != 1 || countKind(s, "decision") != 2 {
		t.Fatalf("ran %v, %d decision records; want c1 once, two decisions", got, countKind(s, "decision"))
	}
}

// Thread's exported errors read "thread: …", not the engine's or
// the journal's prefix, and still match what the engine returns.
func TestExportedErrorsReadThread(t *testing.T) {
	for _, err := range []error{thread.ErrBusy, thread.ErrNotFound, thread.ErrCap, thread.ErrLeaseLost,
		thread.ErrBadInput, thread.ErrApprovalClosed, thread.ErrApprovalExpired, thread.ErrBadSignature, thread.ErrUnknownKey, thread.ErrNothingToCompact, thread.ErrSignatureRequired} {
		if !strings.HasPrefix(err.Error(), "thread: ") {
			t.Errorf("%q does not read thread's", err)
		}
	}
	// A Worker acknowledges a fenced wake (nil) and retries a lost lease:
	// the two never match each other.
	if errors.Is(thread.ErrLeaseLost, journal.ErrFenced) {
		t.Error("ErrLeaseLost matches journal.ErrFenced, which a Worker acknowledges")
	}
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(), core.Name("test-agent")))
	if _, err := attach(ctx, thread.StorageOf(s), "nope", core.New(wefttest.Script(), core.Name("test-agent"))); !errors.Is(err, thread.ErrNotFound) {
		t.Errorf("Start of a missing session = %v, want thread.ErrNotFound", err)
	}
}

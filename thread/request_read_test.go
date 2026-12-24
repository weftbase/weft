package thread_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// A decision's actor reads back from Entries: the Actor the answer was
// given as (else the Storage's), of kind "user".
func TestDecisionActorKind(t *testing.T) {
	ctx := context.Background()
	agent, _ := refundAgent(
		wefttest.ToolCalls(
			wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1"}`},
			wefttest.Call{Name: "refund", ID: "call_2", Args: `{"order_id":"2"}`}),
		wefttest.Say("done"),
	)
	s := mustCreate(t, ctx, thread.Memory(thread.Actor("desk")), agent)
	_, pend := parkSend(t, ctx, s, "refund both")
	step := map[string]string{}
	for _, r := range pend {
		step[r.Call.ID] = stepOf(t, r.ID)
	}
	one := approveCall("call_1")
	one.Who = "inbox"
	decide(t, ctx, s, one)
	finish(t, decide(t, ctx, s, approveCall("call_2")))
	actors := map[string]string{}
	for _, e := range mustEntries(t, s) {
		if e.Kind == journal.KindDecision {
			actors[e.Step] = e.ActorKind + ":" + e.Actor
		}
	}
	if actors[step["call_1"]] != "user:inbox" || actors[step["call_2"]] != "user:desk" {
		t.Fatalf("decision actors by step = %v, want user:inbox for %s, user:desk for %s", actors, step["call_1"], step["call_2"])
	}
}

// consumeGate is a Storage that pins a wake against a Decide. It holds
// the next append consuming inbox rows until the next decision Offer
// after arm: the wake is pinned between "row read" and "row consumed"
// while Decide reads the session. Once armed (pin set), that Offer then
// waits until the wake reaches its pin (pinRelease: just after the
// wake's Release returned), and the gate holds the wake there until the
// test closes decided.
type consumeGate struct {
	journal.Store
	mu       sync.Mutex
	hold     bool          // hold the next consuming append
	reached  chan struct{} // closed when the held append is reached
	release  chan struct{} // closed by the armed decision Offer
	appended chan struct{} // closed when the held append returned
	armed    bool
	pin      int           // 0: none; else pinRelease
	pinned   chan struct{} // closed when the wake reaches its pin
	decided  chan struct{} // closed by the test: the wake goes on
}

const pinRelease = 1

func newConsumeGate(st *thread.Storage) *consumeGate {
	return &consumeGate{Store: thread.JournalOf(st), reached: make(chan struct{}), release: make(chan struct{}), appended: make(chan struct{}),
		pinned: make(chan struct{}), decided: make(chan struct{})}
}

func (g *consumeGate) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	g.mu.Lock()
	held := g.hold && len(b.Consume) > 0
	if held {
		g.hold = false
	}
	g.mu.Unlock()
	if !held {
		return g.Store.Append(ctx, k, c, b)
	}
	close(g.reached)
	<-g.release
	defer close(g.appended)
	return g.Store.Append(ctx, k, c, b)
}

func (g *consumeGate) Release(ctx context.Context, k journal.SessionKey, token string, wake time.Time) error {
	err := g.Store.Release(ctx, k, token, wake)
	g.mu.Lock()
	pin := g.pin == pinRelease && err == nil
	if pin {
		g.pin = 0
	}
	g.mu.Unlock()
	if pin {
		close(g.pinned)
		<-g.decided
	}
	return err
}

func (g *consumeGate) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	if m.Kind != engine.RowDecision {
		return g.Store.Offer(ctx, k, m)
	}
	g.mu.Lock()
	armed := g.armed
	g.armed = false
	g.mu.Unlock()
	if armed { // the held append (call_1 consumed) lands after Decide read its view
		close(g.release)
		<-g.appended
	}
	g.mu.Lock()
	wait := g.pin != 0
	g.mu.Unlock()
	if wait {
		<-g.pinned
	}
	return g.Store.Offer(ctx, k, m)
}

// The decision that completes a boundary returns the continuation
// even when the wake consumed an earlier call's decision after this
// Session last read the journal: the cached view still shows that call
// open and its row is no longer in the inbox, so only the store says it
// is decided. The gate pins exactly that order — call_1's decision row
// read by the wake, its consuming append held until Decide(call_2)
// offers its row, after Decide read its view — with no sleep.
//
// That wake then parks on call_2 and releases before call_2's
// decision is offered; the handle Decide returns must not read the turn
// at rest parked: the row decides an open step, so Wait waits for the
// wake that applies it.
func TestDecideCompletesAfterTheWakeConsumedAnEarlierDecision(t *testing.T) {
	for name, pin := range map[string]int{"offered after the release": pinRelease} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			agent, _ := refundAgent(
				wefttest.ToolCalls(
					wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1"}`},
					wefttest.Call{Name: "refund", ID: "call_2", Args: `{"order_id":"2"}`}),
				wefttest.Say("done"),
			)
			g := newConsumeGate(thread.Memory())
			s := mustCreate(t, ctx, over(t, g), agent)
			parkSend(t, ctx, s, "refund both")
			g.mu.Lock()
			g.hold = true
			g.mu.Unlock()
			if next := decide(t, ctx, s, approveCall("call_1")); next != nil {
				t.Fatal("call_1 alone does not complete the boundary")
			}
			select {
			case <-g.reached:
			case <-time.After(time.Minute):
				t.Fatal("the wake never consumed call_1's decision")
			}
			d := bind(s, approveCall("call_2")) // the view still shows call_1 open
			g.mu.Lock()
			g.armed, g.pin = true, pin
			g.mu.Unlock()
			next, err := decideAll(ctx, s, d)
			if err != nil {
				t.Fatalf("Decide: %v", err)
			}
			close(g.decided)
			finish(t, next)
		})
	}
}

// fc108Parked is a session whose turn calls refund (approval) once, then
// answers "done".
func fc108Parked(t *testing.T) (*thread.Session, *thread.Storage) {
	t.Helper()
	ctx := context.Background()
	st := thread.Memory()
	agent, _ := refundAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"o1"}`}),
		wefttest.Say("done"))
	s := mustCreateManual(t, ctx, st, agent)
	if _, err := s.Send(ctx, core.User("go")); err != nil {
		t.Fatal(err)
	}
	return s, st
}

// A wake that loses the claim to another holder ran nothing, so
// it does not judge the session at rest: the continuation Decide returned
// stays running (the holder, or the next wake, settles it), and Wake
// returns nil having written nothing.
func TestLostClaimLeavesTheContinuationRunning(t *testing.T) {
	ctx := context.Background()
	s, st := fc108Parked(t)
	wakeOK(t, s)
	req, err := requestFor(ctx, s, "c1")
	if err != nil {
		t.Fatal(err)
	}
	next, err := decideAll(ctx, s, approveCall("c1").Bind(req))
	if err != nil || next == nil {
		t.Fatalf("Decide = %v, %v", next, err)
	}
	k := journal.SessionKey{ID: s.Key().ID}
	l, err := thread.JournalOf(st).Claim(ctx, k, "other-host", time.Minute, journal.ReaderRange{Lo: 1, Hi: 1})
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	if got := stateNow(next); got.Final() {
		t.Fatalf("after a lost claim the continuation settled %v", got)
	}
	if err := thread.JournalOf(st).Release(ctx, k, l.Token, time.Time{}); !errors.Is(err, journal.ErrInboxNotEmpty) {
		t.Fatalf("the other holder's release: %v, want the decision row still unconsumed", err)
	}

	// No row at all: a wake over a parked turn whose wake loses the
	// claim leaves its handle running too.
	s2, st2 := fc108Parked(t)
	wakeOK(t, s2)
	if _, err := thread.JournalOf(st2).Claim(ctx, journal.SessionKey{ID: s2.Key().ID}, "other-host", time.Minute, journal.ReaderRange{Lo: 1, Hi: 1}); err != nil {
		t.Fatal(err)
	}
	h, err := continueTurn(ctx, s2)
	if err != nil || h == nil {
		t.Fatalf("Continue = %v, %v", h, err)
	}
	if got := stateNow(h); got.Final() {
		t.Fatalf("Continue under another holder's lease settled %v", got)
	}
}

// A decider that answers as soon as the request is
// durable races the end of the wake that parked it; the handle Decide
// returns never settles parked on the call just approved. The two orders
// are pinned in TestDecideCompletesAfterTheWakeConsumedAnEarlierDecision;
// this runs the race unpinned.
func TestPromptDecideNeverSettlesParked(t *testing.T) {
	ctx := context.Background()
	for i := 0; i < 200; i++ {
		agent, _ := refundAgent(
			wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"o1"}`}),
			wefttest.Say("done"))
		s := mustCreate(t, ctx, thread.Memory(), agent) // a Run wakes it
		if _, err := s.Send(ctx, core.User("go")); err != nil {
			t.Fatal(err)
		}
		var req thread.ToolApproval
		eventually(t, func() bool {
			p := mustPending(t, s)
			if len(p) == 1 {
				req = p[0]
			}
			return len(p) == 1
		})
		next, err := decideAll(ctx, s, approveCall("c1").Bind(req))
		if err != nil {
			t.Fatal(err)
		}
		if next != nil {
			if _, err := wait(t, next); err != nil || stateNow(next) != thread.TurnAnswered {
				t.Fatalf("run %d: the continuation settled %v, %v; want answered", i, stateNow(next), err)
			}
		}
		mustClose(t, ctx, s)
	}
}

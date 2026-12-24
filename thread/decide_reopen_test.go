package thread_test

import (
	"context"
	"testing"

	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// parkAndClose parks a refund call on a new session of st and closes
// that Session, as a process that exits with the request waiting does;
// it returns the session id.
func parkAndClose(t *testing.T, ctx context.Context, st *thread.Storage, opts ...any) string {
	t.Helper()
	agent, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"7"}`}))
	s := mustCreate(t, ctx, st, agent, opts...)
	parkSend(t, ctx, s, "refund it")
	mustClose(t, ctx, s)
	return s.Key().ID
}

// A Session opened after the turn parked (another process, a
// restart) holds no handle of it; a decision that completes the
// boundary still returns a handle, and it settles answered.
func TestDecideAfterReopenReturnsAHandle(t *testing.T) {
	eachShared(t, func(t *testing.T, open func(...thread.StorageOption) *thread.Storage) {
		ctx := context.Background()
		key := thread.ApproverKey{ID: "k1", Secret: []byte("sixteen-byte test secret!")}
		for _, signed := range []bool{false, true} {
			st := open(thread.ApproverKeys(mustRing(t, key))) // a process per round: each defines the agent anew
			id := parkAndClose(t, ctx, st)
			agent, ran := refundAgent(wefttest.Say("refund sent"))
			s := mustOpen(t, ctx, st, id, agent)
			var next *thread.Turn
			var err error
			if signed {
				next, err = submitSigned(ctx, s, signFor(t, ctx, s, key, approveCall("call_1")))
			} else {
				next, err = decideAll(ctx, s, bind(s, approveCall("call_1")))
			}
			if err != nil {
				t.Fatalf("signed=%v: %v", signed, err)
			}
			if res := finish(t, next); res.Text() != "refund sent" {
				t.Errorf("signed=%v: continuation answered %q", signed, res.Text())
			}
			if got := ran.snapshot(); len(got) != 1 || !got[0] {
				t.Errorf("signed=%v: refund ran %v", signed, got)
			}
			// The round's process exits: its Worker, serving the
			// definition with a spent script, must not wake the next
			// round's session in the shared store.
			mustClose(t, ctx, s)
		}
	})
}

// With a separate Worker running the turn, the
// handle a reopened Session's Decide returns follows the turn from the
// store: the Session's next Wake (it writes nothing) settles it with
// the outcome the Worker's wake recorded.
func TestDecideThroughAnotherReferenceWithAWorker(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	id := parkAndClose(t, ctx, st)
	s := st.Session(thread.SessionKey{ID: id})
	next := decide(t, ctx, s, approveCall("call_1"))
	if next == nil {
		t.Fatal("a completing decision returned no handle")
	}
	if stateNow(next).Final() {
		t.Fatalf("handle settled %v before any wake", stateNow(next))
	}
	agent, ran := refundAgent(wefttest.Say("worker ran it"))
	if err := workerWake(ctx, st, thread.SessionKey{ID: id}, mustDefine(t, agent)); err != nil {
		t.Fatal(err)
	}
	if got := ran.snapshot(); len(got) != 1 || !got[0] {
		t.Fatalf("the worker's wake ran the refund %v", got)
	}
	wakeOK(t, s)
	if res := finish(t, next); res.Text() != "worker ran it" {
		t.Errorf("continuation answered %q", res.Text())
	}
}

// A decision that leaves the boundary waiting returns nil on a
// reopened Session too; the turn does not continue.
func TestDecideAfterReopenIncompleteReturnsNil(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	agent1, _ := refundAgent(wefttest.ToolCalls(
		wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1"}`},
		wefttest.Call{Name: "refund", ID: "call_2", Args: `{"order_id":"2"}`},
	))
	s1 := mustCreate(t, ctx, st, agent1)
	parkSend(t, ctx, s1, "refund both")
	mustClose(t, ctx, s1)
	agent2, _ := refundAgent(wefttest.Say("never"))
	s := mustOpen(t, ctx, st, s1.Key().ID, agent2)
	if next := decide(t, ctx, s, approveCall("call_1")); next != nil {
		t.Fatalf("Decide = turn %s; want nil: call_2 still waits", next.ID())
	}
	idle(t, ctx, s)
	for _, txt := range contextTexts(s) {
		if txt == "never" {
			t.Error("the turn continued with the boundary still waiting")
		}
	}
	if ps := mustPending(t, s); len(ps) != 1 || ps[0].Call.ID != "call_2" {
		t.Errorf("Pending = %+v; want call_2", ps)
	}
}

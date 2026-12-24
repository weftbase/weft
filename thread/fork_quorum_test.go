package thread_test

import (
	"context"
	"testing"

	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// J14: approvals copied into a fork are evidence. Under
// a quorum of 2, alice's approval in the origin is copied into the fork, yet
// bob's approval in the fork leaves the fork's request open: the copy
// counts toward none of the fork's quorums. Alice approving again in the
// fork meets it, and only there.
func TestForkCopiedApprovalsDoNotCount(t *testing.T) {
	ctx := context.Background()
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
	bob := thread.ApproverKey{ID: "bob", Secret: []byte("bob's sixteen-byte secret!!")}
	ring := mustRing(t, alice, bob)
	agent, ran := quorumAgent(2,
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1"}`}),
		wefttest.Say("refunded"),
	)
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(ring)), agent)
	parkSend(t, ctx, s, "refund it")
	if next, err := submitSigned(ctx, s, signFor(t, ctx, s, alice, approveCall("call_1"))); err != nil || next != nil {
		t.Fatalf("alice in the origin, one approval of two: %v, %v", next, err)
	}
	idle(t, ctx, s)
	es := mustEntries(t, s)
	f := mustFork(t, ctx, s, es[len(es)-1].ID)
	idle(t, ctx, f)
	if p := mustPending(t, f); len(p) != 1 {
		t.Fatalf("fork pending %v, want the copied request open", p)
	}
	if next, err := submitSigned(ctx, f, signFor(t, ctx, f, bob, approveCall("call_1"))); err != nil || next != nil {
		t.Fatalf("bob in the fork beside alice's copied approval: %v, %v; want the request still open", next, err)
	}
	idle(t, ctx, f)
	if p := mustPending(t, f); len(p) != 1 || len(ran.snapshot()) != 0 {
		t.Fatalf("the copied approval counted toward the fork's quorum: pending %v, ran %v", p, ran.snapshot())
	}
	next, err := submitSigned(ctx, f, signFor(t, ctx, f, alice, approveCall("call_1")))
	if err != nil {
		t.Fatal(err)
	}
	finish(t, next)
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("refund ran %v in the fork after bob and alice, want once", got)
	}
	if len(mustPending(t, s)) != 1 {
		t.Fatalf("origin pending %d, want its request still open", len(mustPending(t, s)))
	}
}

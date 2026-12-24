package thread_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// A fork runs under the definition its Worker serves, the approval
// chain included, and keeps its origin's session data (grants, the
// signed-decisions flag). Each test forks after a plain first turn and
// asks for a refund in the fork.

// refundCall is the model asking for refund call id.
func refundCall(id string) wefttest.Step {
	return wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: id, Args: `{"order_id":"1"}`})
}

// forkAtLeaf forks s at its last record with opts.
func forkAtLeaf(t *testing.T, ctx context.Context, s *thread.Session, opts ...thread.DefineOption) *thread.Session {
	t.Helper()
	es := mustEntries(t, s)
	return mustFork(t, ctx, s, es[len(es)-1].ID, opts...)
}

// TestForkKeepsOriginDenyGrant: a grant is session data, so the
// origin's deny grant applies in the fork; the call is denied, never
// parked.
func TestForkKeepsOriginDenyGrant(t *testing.T) {
	ctx := context.Background()
	agent, ran := refundAgent(wefttest.Say("hello"), refundCall("call_1"), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	if _, err := s.Grant(ctx, thread.Grant{Tool: "refund", Deny: true, Reason: "policy"}, thread.IdempotencyKey("never-refund")); err != nil {
		t.Fatal(err)
	}
	talk(t, s, "hi")
	f := forkAtLeaf(t, ctx, s)
	turn, err := f.Send(ctx, core.User("refund"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, turn); err != nil {
		t.Fatal(err)
	}
	if ps := mustPending(t, f); len(ps) != 0 || len(ran.snapshot()) != 0 {
		t.Fatalf("fork pending %v, ran %v; want the origin's deny grant to refuse the call", ps, ran.snapshot())
	}
}

// TestForkKeepsToolQuorum: the fork runs the origin's agent, so its
// tool's quorum (core.RequireApprovers(2)) applies in the fork, under
// the Storage's keyring; an unsigned approval does not run the call.
func TestForkKeepsToolQuorum(t *testing.T) {
	ctx := context.Background()
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
	agent, ran := quorumAgent(2, wefttest.Say("hello"), refundCall("call_1"), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, alice))), agent)
	talk(t, s, "hi")
	f := forkAtLeaf(t, ctx, s)
	_, ps := parkSend(t, ctx, f, "refund")
	if ps[0].Approvers != 2 {
		t.Fatalf("fork request quorum %d, want the tool's 2", ps[0].Approvers)
	}
	if _, err := decideAll(ctx, f, approveCall("call_1").Bind(ps[0])); err == nil {
		idle(t, ctx, f)
	}
	if got := ran.snapshot(); len(got) != 0 {
		t.Fatalf("refund ran %v in the fork on one unsigned approval under the tool's quorum of 2", got)
	}
}

// TestForkRunsTheServingDefinition: a fork runs under the definition
// its Worker serves, so the origin's agent defined again with another
// ApprovalExpiry gives the fork's approvals that expiry.
func TestForkRunsTheServingDefinition(t *testing.T) {
	ctx := context.Background()
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
	agent, _ := refundAgent(wefttest.Say("hello"), refundCall("call_1"), wefttest.Say("done"))
	clock := newFakeClock()
	s := mustCreate(t, ctx, thread.Memory(thread.WithClock(clock), thread.ApproverKeys(mustRing(t, alice))), agent, thread.ApprovalExpiry(time.Hour))
	talk(t, s, "hi")
	f := forkAtLeaf(t, ctx, s, thread.ApprovalExpiry(3*time.Hour))
	if _, ps := parkSend(t, ctx, f, "refund"); ps[0].ExpiresAt.Sub(clock.Now()) != 3*time.Hour {
		t.Fatalf("fork request lifetime %v, want the serving definition's 3h over the origin's 1h", ps[0].ExpiresAt.Sub(clock.Now()))
	}
}

// TestForkKeepsRequireSignedAndKeyring: a fork of a RequireSigned
// session refuses an unsigned decision and verifies a signed one against
// the Storage's keyring, the origin's.
func TestForkKeepsRequireSignedAndKeyring(t *testing.T) {
	ctx := context.Background()
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
	agent, ran := refundAgent(wefttest.Say("hello"), refundCall("call_1"), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, alice))), agent, thread.RequireSignedDecisions())
	talk(t, s, "hi")
	f := forkAtLeaf(t, ctx, s)
	_, ps := parkSend(t, ctx, f, "refund")
	if _, err := decideAll(ctx, f, approveCall("call_1").Bind(ps[0])); err == nil {
		t.Fatal("unsigned approval accepted by a fork of a RequireSigned session")
	}
	next, err := submitSigned(ctx, f, signFor(t, ctx, f, alice, approveCall("call_1")))
	if err != nil {
		t.Fatalf("alice's signed approval in the fork: %v", err)
	}
	finish(t, next)
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("refund ran %v after alice's signed approval, want once", got)
	}
}

// TestForkKeepsTheToolsRule: a fork runs its origin's definition, so a
// tool's approval rule decides the fork's calls as the origin's.
func TestForkKeepsTheToolsRule(t *testing.T) {
	ctx := context.Background()
	ran, asked := &ranLog{}, &atomic.Int32{}
	agent := core.New(wefttest.Script(wefttest.Say("hello"), refundCall("call_1"), wefttest.Say("done")), core.Name("approvals-test"),
		ruledRefund(ran, asked, core.AutoDeny("no refunds")))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	talk(t, s, "hi")
	f := forkAtLeaf(t, ctx, s)
	turn, err := f.Send(ctx, core.User("refund"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, turn); err != nil {
		t.Fatal(err)
	}
	if ps := mustPending(t, f); len(ps) != 0 || len(ran.snapshot()) != 0 || asked.Load() != 1 {
		t.Fatalf("fork pending %v, ran %v, asked %d; want the tool's rule to deny the call", ps, ran.snapshot(), asked.Load())
	}
}

package thread_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// A call parked under a quorum of two needs two approvals however the
// session is reopened: a process whose tool now needs one approval
// (core.RequireApproval, a deploy that lowered the quorum) must not
// resolve it on one. The quorum rides the wait record. Decision
// (2026-11-12): above one only signed approvals count, so the approvers
// are two keys (format 7 used two unsigned Who). Both backends.
func TestQuorumSurvivesRestart(t *testing.T) {
	eachShared(t, func(t *testing.T, open func(...thread.StorageOption) *thread.Storage) {
		ctx := context.Background()
		alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
		bob := thread.ApproverKey{ID: "bob", Secret: []byte("bob's sixteen-byte secret!!")}
		st := open(thread.ApproverKeys(mustRing(t, alice, bob)))
		var ran atomic.Int32
		agent := func(gate core.ToolOption, turns ...wefttest.Step) *core.Agent {
			return core.New(wefttest.Script(turns...), core.Name("quorum"),
				core.Tool("refund", "Refund.", func(ctx context.Context, in refundInput) (string, error) {
					ran.Add(1)
					return "refunded", nil
				}, gate))
		}
		s := mustCreate(t, ctx, st, agent(core.RequireApprovers(2), wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1"}`})))
		parkSend(t, ctx, s, "refund")
		mustClose(t, ctx, s)
		s2 := mustOpen(t, ctx, st, s.Key().ID, agent(core.RequireApproval(), wefttest.Say("done"))) // a quorum of one now
		if p := mustPending(t, s2); len(p) != 1 || p[0].Approvers != 2 {
			t.Fatalf("pending after reopen = %+v, want one request needing 2", p)
		}
		if next, err := submitSigned(ctx, s2, signFor(t, ctx, s2, alice, approveCall("call_1"))); err != nil || next != nil {
			t.Fatalf("the first approval: %v, %v", next, err)
		}
		idle(t, ctx, s2)
		if len(mustPending(t, s2)) != 1 || ran.Load() != 0 {
			t.Fatalf("one approval resolved a call parked under a quorum of 2: pending %+v", mustPending(t, s2))
		}
		if _, err := submitSigned(ctx, s2, signFor(t, ctx, s2, bob, approveCall("call_1"))); err != nil {
			t.Fatal(err)
		}
		idle(t, ctx, s2)
		if n := ran.Load(); n != 1 {
			t.Fatalf("refund ran %d times, want once after two approvals", n)
		}
	})
}

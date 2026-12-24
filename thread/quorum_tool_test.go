package thread_test

import (
	"context"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// The quorum is the tool's (core.RequireApprovers), not the session's:
// in one session a call of a tool needing two approvals asks for two, a
// call of a RequireApproval tool for one, and a session grant matching
// both decides only the second (above one only signed approvals count).
func TestQuorumIsPerTool(t *testing.T) {
	ctx := context.Background()
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
	bob := thread.ApproverKey{ID: "bob", Secret: []byte("bob's sixteen-byte secret!!")}
	refunds, runs := &ranLog{}, &cmdLog{}
	agent := core.New(wefttest.Script(
		wefttest.ToolCalls(
			wefttest.Call{Name: "refund", ID: "r1", Args: `{"order_id":"1"}`},
			wefttest.Call{Name: "run", ID: "c1", Args: `{"command":"ls"}`},
		),
		wefttest.Say("done"),
	), quorumRefundTool(refunds, 2), runTool(runs), core.Name("test-agent"))
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, alice, bob))), agent)
	for _, tool := range []string{"refund", "run"} {
		if err := grantKeyed(ctx, s, thread.Grant{Tool: tool}); err != nil {
			t.Fatal(err)
		}
	}
	_, ps := parkSend(t, ctx, s, "refund and list")
	if len(ps) != 1 || ps[0].Call.ID != "r1" || ps[0].Approvers != 2 {
		t.Fatalf("pending %+v, want only r1 needing 2 (the grant decides run alone)", ps)
	}
	if got := runs.snapshot(); len(got) != 1 {
		t.Fatalf("run executions %v, want one by the grant", got)
	}
	if next, err := submitSigned(ctx, s, signFor(t, ctx, s, alice, approveCall("r1"))); err != nil || next != nil {
		t.Fatalf("one approval of two: %v, %v", next, err)
	}
	idle(t, ctx, s)
	finish(t, mustDecideSigned(t, ctx, s, signFor(t, ctx, s, bob, approveCall("r1"))))
	if got := refunds.snapshot(); len(got) != 1 {
		t.Fatalf("refund executions %v, want one after two approvals", got)
	}
}

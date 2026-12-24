package thread_test

import (
	"context"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// Under a quorum, the same decision again before the quorum is met is a
// no-op: nothing counted twice, the call still waiting.
// Decision (2026-11-12): above one only signed approvals count, so the
// repeat is the same signed decision — one row (inbox dedupe), one
// approver (format 7 used an unsigned Who).
func TestQuorumRepeatIsANoOp(t *testing.T) {
	ctx := context.Background()
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
	gated := core.Tool("wire", "Wire.", func(_ context.Context, _ struct{}) (string, error) { return "wired", nil }, core.RequireApprovers(2))
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, alice))), core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "wire", ID: "w1", Args: `{}`}),
		wefttest.Say("done"),
	), gated, core.Name("test-agent")))
	parkSend(t, ctx, s, "wire")
	sd := signFor(t, ctx, s, alice, approveCall("w1"))
	for range 2 {
		if next, err := submitSigned(ctx, s, sd); err != nil || next != nil {
			t.Fatalf("DecideSigned = %v, %v; want recorded, quorum open", next, err)
		}
		idle(t, ctx, s)
	}
	if n := countKind(s, "decision"); n != 1 {
		t.Fatalf("%d decision records, want 1: the repeat is a no-op", n)
	}
	if len(mustPending(t, s)) != 1 {
		t.Fatal("one approver completed a quorum of two")
	}
}

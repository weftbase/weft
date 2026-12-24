package thread_test

import (
	"context"
	"errors"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// Answering is bound and replay-safe: an answer names its approval by
// id. The same signed decision again — before and after a restart — is
// the same inbox row (replay = inbox dedupe): nil, nothing recorded. The
// same unsigned answer again from the same Actor is a redelivery too:
// nil, nothing new. A signed one over the decided approval is
// ErrApprovalClosed, never a second verdict. Both backends.
func TestDecidingTwiceIsANoOp(t *testing.T) {
	eachShared(t, func(t *testing.T, open func(...thread.StorageOption) *thread.Storage) {
		ctx := context.Background()
		k := thread.ApproverKey{ID: "k1", Secret: []byte("sixteen-byte test secret!")}
		st := open(thread.ApproverKeys(mustRing(t, k)))
		agent := func(turns ...wefttest.Step) *core.Agent {
			a, _ := refundAgent(turns...)
			return a
		}
		s := mustCreate(t, ctx, st, agent(wefttest.ToolCalls(
			wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"1"}`},
			wefttest.Call{Name: "refund", ID: "c2", Args: `{"order_id":"2"}`},
		)))
		parkSend(t, ctx, s, "refund both")
		d := bind(s, approveCall("c1"))
		if _, err := decideAll(ctx, s, d); err != nil {
			t.Fatal(err)
		}
		signed := signFor(t, ctx, s, k, denyCall("c2", "no"))
		if _, err := submitSigned(ctx, s, signed); err != nil {
			t.Fatal(err)
		}
		if _, err := submitSigned(ctx, s, signed); err != nil {
			t.Fatalf("the same signed decision again = %v, want nil", err)
		}
		idle(t, ctx, s)
		before := countKind(s, "decision")
		if before != 2 {
			t.Fatalf("decision records %d, want 2", before)
		}
		if _, err := decideAll(ctx, s, d); err != nil {
			t.Fatalf("the same unsigned decision on the decided request = %v, want nil (a redelivery)", err)
		}
		idle(t, ctx, s)
		mustClose(t, ctx, s)
		s2 := mustOpen(t, ctx, st, s.Key().ID, agent(wefttest.Say("done")))
		if _, err := submitSigned(ctx, s2, signed); err != nil {
			t.Fatalf("the same signed decision after a restart = %v, want nil", err)
		}
		idle(t, ctx, s2)
		if got := countKind(s2, "decision"); got != before {
			t.Fatalf("redeliveries wrote %d decision records", got-before)
		}
		other := d
		other.Reason, other.Kind = "changed my mind", core.OutcomeDeny
		if _, err := decideAll(ctx, s2, other); !errors.Is(err, thread.ErrApprovalClosed) {
			t.Fatalf("another decision on the decided request = %v, want ErrNotPending", err)
		}
		if r, _ := resultOf(s2, "c1"); r.Content != "refunded 1" {
			t.Fatalf("c1 %+v", r)
		}
		if r, _ := resultOf(s2, "c2"); r.Content != "DENIED: no" {
			t.Fatalf("c2 %+v", r)
		}
	})
}

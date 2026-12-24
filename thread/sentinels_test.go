package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/thread"
)

// parkedSession is a session parked on one approval request for call c1.
func parkedSession(t *testing.T, st *thread.Storage, opts ...any) (*thread.Session, thread.ToolApproval) {
	t.Helper()
	ctx := context.Background()
	refund := core.Tool("refund", "refunds", func(ctx context.Context, in struct{}) (string, error) { return "refunded", nil }, core.RequireApproval())
	s := mustCreate(t, ctx, st, core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"order":7}`}), wefttest.Say("done")), refund, core.Name("test-agent")), opts...)
	turn, err := s.Send(ctx, core.User("refund it"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, turn); err != nil || stateNow(turn) != thread.TurnAwaitingApproval {
		t.Fatalf("parked = %v, %v", err, stateNow(turn))
	}
	return s, mustPending(t, s)[0]
}

// Every error the session API returns matches its sentinel through
// errors.Is (or its type through errors.As).
func TestSentinelsAreMatchable(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	s, r := parkedSession(t, st)
	h := st.ToolApproval(r.ID)
	other := thread.SignedDecision{ApprovalID: forged(t, r.ID, func(a *engine.ApprovalRef) { a.Step += "x" })}
	cases := []struct {
		name string
		err  error
		want error
	}{
		{"malformed id, bad input", st.ToolApproval("nope").Approve(ctx), thread.ErrBadInput},
		{"other call", func() error { _, err := testKey.Sign(r, core.ApproveToolCall("c9")); return err }(), core.ErrInvalidDecision},
		{"other request", st.ToolApproval(forged(t, r.ID, func(a *engine.ApprovalRef) { a.WaitID = "wzzzzzzzzzzzzzzzzzzzzzzzzzz" })).Approve(ctx), thread.ErrNotFound},
		{"other args", st.ToolApproval(forged(t, r.ID, func(a *engine.ApprovalRef) { a.Commitment = "m1:00" })).Approve(ctx), thread.ErrNotFound},
		{"edit without args", h.Edit(ctx, nil), core.ErrInvalidDecision},
		{"edit of no object", h.Edit(ctx, json.RawMessage(`[1]`)), thread.ErrBadInput},
		{"steer unknown turn", s.Turn("t:none").Steer(ctx, core.User("x")), thread.ErrNotFound},
		{"another approval's decision", h.Submit(ctx, other), core.ErrInvalidDecision},
		{"unsigned Submit", h.Submit(ctx, thread.SignedDecision{ApprovalID: r.ID}), thread.ErrBadSignature},
		{"bad grant", grantKeyed(ctx, s, thread.Grant{Tool: "refund", Args: []thread.Arg{thread.ArgPrefix("/order", "")}}), thread.ErrGrantPredicate},
		{"revoke unknown", s.Revoke(ctx, "r_none"), thread.ErrNoEntry},
		{"pin unknown", s.Pin(ctx, "r_none"), thread.ErrNoEntry},
		{"branch while parked", s.Branch(ctx, ""), thread.ErrBusy},
	}
	for _, c := range cases {
		if !errors.Is(c.err, c.want) {
			t.Errorf("%s: %v, want %v", c.name, c.err, c.want)
		}
	}
	key := thread.ApproverKey{ID: "k1", Secret: []byte("secret")}
	ring, err := thread.NewKeyring(key)
	if err != nil {
		t.Fatal(err)
	}
	sst := thread.Memory(thread.ApproverKeys(ring))
	signed, sr := parkedSession(t, sst, thread.RequireSignedDecisions())
	if err := sst.ToolApproval(sr.ID).Approve(ctx); !errors.Is(err, thread.ErrSignatureRequired) {
		t.Errorf("unsigned answer on RequireSigned = %v", err)
	}
	unknown, err := (thread.ApproverKey{ID: "k9", Secret: []byte("secret")}).Sign(sr, core.ApproveToolCall("c1"))
	if err != nil {
		t.Fatal(err)
	}
	if err := sst.ToolApproval(sr.ID).Submit(ctx, unknown); !errors.Is(err, thread.ErrUnknownKey) || !errors.Is(err, thread.ErrBadSignature) {
		t.Errorf("Submit under an unknown key = %v", err)
	}
	sd, err := key.Sign(sr, core.ApproveToolCall("c1"))
	if err != nil {
		t.Fatal(err)
	}
	if err := sst.ToolApproval(sr.ID).Submit(ctx, sd); err != nil {
		t.Fatalf("Submit = %v", err)
	}
	if res, err := wait(t, signed.Turn(sr.Turn)); err != nil || res.Text() != "done" {
		t.Fatalf("signed resume = %v, %v", res, err)
	}
}

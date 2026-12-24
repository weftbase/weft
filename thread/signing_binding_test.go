package thread_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// A signature answers one occurrence of a call, not its call id: a
// decision signed over the first occurrence of call_1 and never
// presented does not approve the call_1 a later model step parks again
// with the same arguments. ErrApprovalClosed, no decision recorded, the
// call not run.
func TestSignedDecisionBoundToItsOccurrence(t *testing.T) {
	ctx := context.Background()
	same := wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1234"}`}
	agent, ran := refundAgent(wefttest.ToolCalls(same), wefttest.ToolCalls(same), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(testRing(t))), agent)
	parkSend(t, ctx, s, "refund it")
	first, err := requestFor(ctx, s, "call_1")
	if err != nil {
		t.Fatal(err)
	}
	stale, err := testKey.Sign(first, core.ApproveToolCall("call_1")) // minted, never presented
	if err != nil {
		t.Fatal(err)
	}
	decide(t, ctx, s, denyCall("call_1", "not yet"))
	idle(t, ctx, s)
	pend := mustPending(t, s)
	if len(pend) != 1 || pend[0].Call.ID != "call_1" || waitIDOf(t, pend[0].ID) == waitIDOf(t, first.ID) || stepOf(t, pend[0].ID) == stepOf(t, first.ID) {
		t.Fatalf("the second occurrence did not park as its own request: %+v vs %+v", pend, first)
	}
	if next, err := submitSigned(ctx, s, stale); !errors.Is(err, thread.ErrApprovalClosed) || next != nil {
		t.Fatalf("a stale occurrence's signature: turn %v, err %v; want ErrApprovalClosed", next, err)
	}
	idle(t, ctx, s)
	if n := countKind(s, "decision"); n != 1 || len(mustPending(t, s)) != 1 || len(ran.snapshot()) != 0 {
		t.Fatalf("decisions %d, pending %d, ran %v", n, len(mustPending(t, s)), ran.snapshot())
	}
}

// The session enforces the approval's own expiry: a signed decision
// states none, and one offered once the approval lapsed is
// ErrApprovalExpired, kept as evidence beside the recorded lapse, so
// offering it again is a redelivery that changes nothing.
func TestSignedDecisionCannotChooseItsExpiry(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock()
	agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(thread.WithClock(clock), thread.ApproverKeys(testRing(t))), agent,
		thread.ApprovalExpiry(time.Hour))
	parkSend(t, ctx, s, "refund it")
	r, err := requestFor(ctx, s, "call_1")
	if err != nil {
		t.Fatal(err)
	}
	honest, err := testKey.Sign(r, core.ApproveToolCall("call_1"))
	if err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s) // no wake holds a lease across the jump
	clock.Advance(2 * time.Hour)
	if _, err := submitSigned(ctx, s, honest); !errors.Is(err, thread.ErrApprovalExpired) {
		t.Fatalf("a signature over a lapsed request: got %v, want ErrApprovalExpired", err)
	}
	idle(t, ctx, s)
	before := countKind(s, "decision")
	if _, err := submitSigned(ctx, s, honest); !errors.Is(err, thread.ErrApprovalExpired) {
		t.Fatalf("the same signature after the lapse was recorded: got %v, want ErrApprovalExpired", err)
	}
	idle(t, ctx, s)
	if n := countKind(s, "decision"); n != before {
		t.Fatalf("the refused submit wrote %d decision records", n-before)
	}
	if len(ran.snapshot()) != 0 {
		t.Fatal("the lapsed call ran")
	}
}

// RequireSignedDecisions is the session's rule, kept in its header from
// Start: another process enforces it without being told. Start does not
// refuse a signed session without a keyring (a host that only sends, or
// interrupts, may hold none).
func TestRequireSignedIsDurable(t *testing.T) {
	eachShared(t, func(t *testing.T, open func(...thread.StorageOption) *thread.Storage) {
		ctx := context.Background()
		st := open(thread.ApproverKeys(testRing(t)))
		agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
		s := mustCreate(t, ctx, st, agent, thread.RequireSignedDecisions())
		parkSend(t, ctx, s, "refund it")
		mustClose(t, ctx, s)
		again := mustOpen(t, ctx, st, s.Key().ID, agent)
		if !info(t, context.Background(), again).RequireSignedDecisions {
			t.Fatal("the reopened session lost RequireSigned")
		}
		if _, err := decideAll(ctx, again, bind(again, approveCall("call_1"))); !errors.Is(err, thread.ErrSignatureRequired) {
			t.Fatalf("unsigned Decide after a reopen without RequireSigned: %v, want ErrSignatureRequired", err)
		}
		mustDecideSigned(t, ctx, again, signFor(t, ctx, again, testKey, approveCall("call_1")))
		idle(t, ctx, again)
		if got := ran.snapshot(); len(got) != 1 || !got[0] {
			t.Fatalf("signed approval after the reopen: %v", got)
		}
		plain := mustCreate(t, ctx, st, agent)
		if info(t, context.Background(), plain).RequireSignedDecisions {
			t.Fatal("a session created without the rule requires signatures")
		}
	})
}

// Under a quorum a signed approval counts as its key: one key's
// signature submitted by "alice" and then by "bob" is one approver, and
// the call stays pending until a second key approves.
func TestSignedQuorumCountsKeys(t *testing.T) {
	ctx := context.Background()
	k2 := thread.ApproverKey{ID: "k2", Secret: []byte("the second key's secret!")}
	agent, ran := quorumAgent(2, wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, testKey, k2))), agent)
	parkSend(t, ctx, s, "refund it")
	sd := signFor(t, ctx, s, testKey, approveCall("call_1"))
	for _, who := range []string{"alice", "bob"} {
		if err := thread.StorageOf(s).ToolApproval(sd.ApprovalID).Submit(ctx, sd, thread.Actor(who), thread.WaitApplied()); err != nil {
			t.Fatalf("k1 by %s: %v", who, err)
		}
		idle(t, ctx, s)
	}
	if len(mustPending(t, s)) != 1 || len(ran.snapshot()) != 0 {
		t.Fatal("one key signing twice completed a quorum of two")
	}
	finish(t, mustDecideSigned(t, ctx, s, signFor(t, ctx, s, k2, approveCall("call_1"))))
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("ran %v", got)
	}
}

// Two signed approvals offered before any wake complete a quorum of two
// together: the next wake continues the parked turn, though neither row
// meets the quorum alone.
func TestSignedQuorumMetBeforeTheWake(t *testing.T) {
	ctx := context.Background()
	k2 := thread.ApproverKey{ID: "k2", Secret: []byte("the second key's secret!")}
	agent, ran := quorumAgent(2, wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
	s := mustCreateManual(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, testKey, k2))), agent)
	turn, err := s.Send(ctx, core.User("refund it"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	if _, err := wait(t, turn); err != nil || stateNow(turn) != thread.TurnAwaitingApproval {
		t.Fatalf("parked = %v, %v", err, stateNow(turn))
	}
	for _, k := range []thread.ApproverKey{testKey, k2} {
		sd := signFor(t, ctx, s, k, approveCall("call_1"))
		if err := thread.StorageOf(s).ToolApproval(sd.ApprovalID).Submit(ctx, sd); err != nil {
			t.Fatalf("the approval of %s, offered before any wake: %v", k.ID, err)
		}
	}
	wakeOK(t, s)
	if res := finish(t, turn); res.Text() != "done" {
		t.Fatalf("continued: %q", res.Text())
	}
	if got := ran.snapshot(); len(got) != 1 || !got[0] {
		t.Fatalf("ran %v", got)
	}
}

// ApproverKey.Sign signs over the approval as any reader shows it
// (ToolApprovals), with no store: its key id is the signature's. It
// refuses a key with no secret, a decision for another call and an
// approval id that is not one.
func TestApproverKeySign(t *testing.T) {
	ctx := context.Background()
	agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(testRing(t))), agent)
	_, pend := parkSend(t, ctx, s, "refund it")
	sd, err := testKey.Sign(pend[0], core.ApproveToolCall("call_1"))
	if err != nil || sd.KeyID != "k1" || sd.Sig == "" || sd.ApprovalID != pend[0].ID || sd.Outcome != core.OutcomeApprove {
		t.Fatalf("Sign over a ToolApprovals view = %+v, %v; want k1's", sd, err)
	}
	if _, err := (thread.ApproverKey{ID: "k", Secret: nil}).Sign(pend[0], core.ApproveToolCall("call_1")); !errors.Is(err, thread.ErrBadInput) {
		t.Fatalf("a key with no secret: %v, want ErrBadInput", err)
	}
	if _, err := testKey.Sign(pend[0], core.ApproveToolCall("call_2")); !errors.Is(err, core.ErrInvalidDecision) || !errors.Is(err, thread.ErrBadInput) {
		t.Fatalf("another call's decision: %v, want ErrInvalidDecision and ErrBadInput", err)
	}
	bad := pend[0]
	bad.ID = "not an approval id"
	if _, err := testKey.Sign(bad, core.ApproveToolCall("call_1")); errors.Is(err, core.ErrInvalidDecision) || !errors.Is(err, thread.ErrBadInput) {
		t.Fatalf("a malformed id: %v, want ErrBadInput alone", err)
	}
	bare := thread.ToolApproval{ID: pend[0].ID} // an id shows the signer no call
	bare.Call.ID = "call_1"
	if _, err := testKey.Sign(bare, core.ApproveToolCall("call_1")); !errors.Is(err, thread.ErrBadInput) {
		t.Fatalf("an approval without its call: %v, want ErrBadInput", err)
	}
	if _, err := testKey.SignApproveAlways(bare); !errors.Is(err, thread.ErrBadInput) {
		t.Fatalf("always, an approval without its call: %v, want ErrBadInput", err)
	}
	finish(t, mustDecideSigned(t, ctx, s, sd))
	if got := ran.snapshot(); len(got) != 1 || !got[0] {
		t.Fatalf("approved through ApproverKey.Sign: %v", got)
	}
}

// A ring is one or more keys, every one of which verifies.
func TestKeyringShapes(t *testing.T) {
	ctx := context.Background()
	if _, err := thread.NewKeyring(); err == nil {
		t.Fatal("a ring with no keys was accepted")
	}
	k2 := thread.ApproverKey{ID: "k2", Secret: []byte("the second key's secret!")}
	ring := mustRing(t, thread.ApproverKey{ID: "k1", Secret: testKey.Secret}, k2)
	for _, k := range []thread.ApproverKey{testKey, k2} {
		agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
		s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(ring)), agent)
		parkSend(t, ctx, s, "refund it")
		finish(t, mustDecideSigned(t, ctx, s, signFor(t, ctx, s, k, approveCall("call_1"))))
		if got := ran.snapshot(); len(got) != 1 {
			t.Fatalf("signed with %s: ran %v", k.ID, got)
		}
	}
}

// Rotation for real: the session reopened on a Storage under the rotated
// ring — a new active key, the old one kept — still accepts a decision
// signed over a request read under the old ring. Both backends.
func TestKeyRotationAcrossReopen(t *testing.T) {
	eachShared(t, func(t *testing.T, open func(...thread.StorageOption) *thread.Storage) {
		ctx := context.Background()
		agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
		s := mustCreate(t, ctx, open(thread.ApproverKeys(testRing(t))), agent)
		parkSend(t, ctx, s, "refund it")
		sd := signFor(t, ctx, s, testKey, approveCall("call_1"))
		mustClose(t, ctx, s)
		rotated := mustRing(t, thread.ApproverKey{ID: "k1", Secret: testKey.Secret}, thread.ApproverKey{ID: "k2", Secret: []byte("the new key, also secret!")})
		s2 := mustOpen(t, ctx, open(thread.ApproverKeys(rotated)), s.Key().ID, agent)
		if _, err := submitSigned(ctx, s2, sd); err != nil {
			t.Fatalf("an in-flight signature after rotation: %v", err)
		}
		idle(t, ctx, s2)
		if got := ran.snapshot(); len(got) != 1 || !got[0] {
			t.Fatalf("approved across the rotation: %v", got)
		}
	})
}

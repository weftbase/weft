package thread_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// testKey is the key of testRing.
var testKey = thread.ApproverKey{ID: "k1", Secret: []byte("sixteen-byte test secret!")}

// The whole exchange (ADR 0021 §3): the open approval travels to the
// signer, which signs a decision over it with its own key, Submit
// verifies and offers it, and the boundary continues; the decision
// record carries the signature (its key id is the approver).
func TestSignedDecisionRoundTrip(t *testing.T) {
	ctx := context.Background()
	agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1234"}`}), wefttest.Say("signed and run"))
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(testRing(t))), agent)
	_, pend := parkSend(t, ctx, s, "refund it")
	r, err := requestFor(ctx, s, "call_1")
	if err != nil {
		t.Fatal(err)
	}
	if r.Session != s.Key() || r.ID != pend[0].ID || r.State != thread.ToolApprovalOpen {
		t.Fatalf("request: %+v", r)
	}
	sd, err := testKey.Sign(r, core.ApproveToolCall("call_1"))
	if err != nil {
		t.Fatal(err)
	}
	finish(t, mustDecideSigned(t, ctx, s, sd))
	if got := ran.snapshot(); len(got) != 1 || !got[0] {
		t.Fatalf("approved through a signature: %v", got)
	}
	var rows []thread.AuditEntry
	for _, e := range audit(t, s) {
		if e.Kind == thread.AuditDecision {
			rows = append(rows, e)
		}
	}
	if len(rows) != 1 || !rows[0].Signed || rows[0].Actor != "k1" || !rows[0].Applied || rows[0].ApprovalID != r.ID {
		t.Fatalf("recorded decision: %+v", rows)
	}
}

// mustDecideSigned offers sd, failing the test on an error.
func mustDecideSigned(t *testing.T, ctx context.Context, s *thread.Session, sd thread.SignedDecision) *thread.Turn {
	t.Helper()
	next, err := submitSigned(ctx, s, sd)
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	return next
}

// The error catalogue (ADR 0021 §3): each failure is its own error, and
// nothing is recorded on any of them; a refused signature leaves no
// audit row either.
func TestDecideSignedFailClosed(t *testing.T) {
	ctx := context.Background()
	park := func(t *testing.T, opts ...any) (*thread.Session, thread.ToolApproval) {
		t.Helper()
		agent, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1"}`}), wefttest.Say("done"))
		s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(testRing(t))), agent, opts...)
		parkSend(t, ctx, s, "refund it")
		r, err := requestFor(ctx, s, "call_1")
		if err != nil {
			t.Fatal(err)
		}
		return s, r
	}
	sign := func(t *testing.T, id string, secret []byte, r thread.ToolApproval, d answer) thread.SignedDecision {
		t.Helper()
		sd, err := signAnswer(thread.ApproverKey{ID: id, Secret: secret}, r, d)
		if err != nil {
			t.Fatal(err)
		}
		return sd
	}
	nothing := func(t *testing.T, s *thread.Session) {
		t.Helper()
		idle(t, ctx, s)
		if n := countKind(s, "decision"); n != 0 || len(mustPending(t, s)) != 1 {
			t.Fatalf("a refused signature recorded %d decisions, pending %d", n, len(mustPending(t, s)))
		}
	}

	t.Run("unknown key is a bad signature", func(t *testing.T) {
		s, r := park(t)
		_, errUnknown := submitSigned(ctx, s, sign(t, "k9", []byte("some other secret!!"), r, approveCall("call_1")))
		if !errors.Is(errUnknown, thread.ErrBadSignature) || !errors.Is(errUnknown, thread.ErrUnknownKey) {
			t.Fatalf("unknown key: got %v, want ErrUnknownKey, a bad signature", errUnknown)
		}
		_, errWrong := submitSigned(ctx, s, sign(t, "k1", []byte("some other secret!!"), r, approveCall("call_1")))
		if !errors.Is(errWrong, thread.ErrBadSignature) || errors.Is(errWrong, thread.ErrUnknownKey) {
			t.Fatalf("wrong MAC: got %v, want ErrBadSignature and not ErrUnknownKey", errWrong)
		}
		nothing(t, s)
	})

	t.Run("bad signature", func(t *testing.T) {
		s, r := park(t)
		sd := sign(t, "k1", testKey.Secret, r, denyCall("call_1", "no"))
		sd.Payload = []byte(`{"reason":"yes actually"}`) // tampered in flight
		if _, err := submitSigned(ctx, s, sd); !errors.Is(err, thread.ErrBadSignature) {
			t.Fatalf("tampered: got %v, want ErrBadSignature", err)
		}
		sd = sign(t, "k1", testKey.Secret, r, approveCall("call_1"))
		sd.Outcome = core.OutcomeResolve
		if _, err := submitSigned(ctx, s, sd); !errors.Is(err, thread.ErrBadSignature) {
			t.Fatalf("outcome changed: got %v, want ErrBadSignature", err)
		}
		sd = sign(t, "k1", testKey.Secret, r, approveCall("call_1"))
		sd.ApprovalID = forged(t, r.ID, func(a *engine.ApprovalRef) { a.Session.ID = "s_somebody_else" })
		if err := thread.StorageOf(s).ToolApproval(sd.ApprovalID).Submit(ctx, sd); !errors.Is(err, thread.ErrNotFound) {
			t.Fatalf("retargeted session: got %v, want ErrNotFound", err)
		}
		sd = sign(t, "k1", testKey.Secret, r, approveCall("call_1"))
		sd.Always = true
		if _, err := submitSigned(ctx, s, sd); !errors.Is(err, thread.ErrBadSignature) {
			t.Fatalf("always added: got %v, want ErrBadSignature", err)
		}
		sd = sign(t, "k1", testKey.Secret, r, approveCall("call_1"))
		sd.KeyID = "k2"
		if err := thread.StorageOf(s).ToolApproval(r.ID).Submit(ctx, sd); !errors.Is(err, thread.ErrBadSignature) {
			t.Fatalf("key id changed: got %v, want ErrBadSignature", err)
		}
		for _, scheme := range []int{0, 1, 3} {
			sd = sign(t, "k1", testKey.Secret, r, approveCall("call_1"))
			sd.Scheme = scheme
			if err := thread.StorageOf(s).ToolApproval(r.ID).Submit(ctx, sd); !errors.Is(err, thread.ErrBadSignature) || !strings.Contains(err.Error(), "another weft version") {
				t.Fatalf("scheme %d: got %v, want ErrBadSignature naming the version", scheme, err)
			}
		}
		nothing(t, s)
	})

	t.Run("expired", func(t *testing.T) {
		clock := newFakeClock()
		agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
		s := mustCreate(t, ctx, thread.Memory(thread.WithClock(clock), thread.ApproverKeys(testRing(t))), agent,
			thread.ApprovalExpiry(time.Minute))
		parkSend(t, ctx, s, "refund it")
		r, err := requestFor(ctx, s, "call_1")
		if err != nil {
			t.Fatal(err)
		}
		sd := sign(t, "k1", testKey.Secret, r, approveCall("call_1"))
		idle(t, ctx, s) // no wake holds a lease across the jump
		clock.Advance(time.Minute + time.Millisecond)
		if _, err := submitSigned(ctx, s, sd); !errors.Is(err, thread.ErrApprovalExpired) {
			t.Fatalf("got %v, want ErrApprovalExpired", err)
		}
		idle(t, ctx, s)
		if len(ran.snapshot()) != 0 {
			t.Fatal("an expired request's call ran")
		}
	})

	t.Run("args changed", func(t *testing.T) {
		s, r := park(t)
		other := r
		other.ID = forged(t, r.ID, func(a *engine.ApprovalRef) {
			a.Commitment = "m1:0000000000000000000000000000000000000000000000000000000000000000"
		})
		if _, err := submitSigned(ctx, s, sign(t, "k1", testKey.Secret, other, approveCall("call_1"))); !errors.Is(err, thread.ErrNotFound) {
			t.Fatalf("got %v, want ErrNotFound", err)
		}
		nothing(t, s)
	})

	t.Run("not pending", func(t *testing.T) {
		s, r := park(t)
		other := r
		other.ID = forged(t, r.ID, func(a *engine.ApprovalRef) { a.Step += "x" }) // a call this session never parked
		if _, err := submitSigned(ctx, s, sign(t, "k1", testKey.Secret, other, approveCall("call_1"))); !errors.Is(err, thread.ErrNotFound) {
			t.Fatalf("got %v, want ErrNotFound", err)
		}
		nothing(t, s)
	})
}

// A signed decision delivered again after a restart is the same row:
// nil, nothing new. Another decision over the decided request is
// refused with ErrApprovalClosed. Both backends.
func TestSignedReplayAcrossRestart(t *testing.T) {
	eachShared(t, func(t *testing.T, open func(...thread.StorageOption) *thread.Storage) {
		ctx := context.Background()
		st := open(thread.ApproverKeys(testRing(t)))
		agent, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"7"}`}))
		s := mustCreate(t, ctx, st, agent)
		parkSend(t, ctx, s, "refund it")
		r, err := requestFor(ctx, s, "call_1")
		if err != nil {
			t.Fatal(err)
		}
		deny, err := testKey.Sign(r, core.DenyToolCall("call_1", "first answer stands"))
		if err != nil {
			t.Fatal(err)
		}
		approve, err := testKey.Sign(r, core.ApproveToolCall("call_1"))
		if err != nil {
			t.Fatal(err)
		}
		mustClose(t, ctx, s)
		resumed, ran := refundAgent(wefttest.Say("denied"))
		s2 := mustOpen(t, ctx, st, s.Key().ID, resumed)
		mustDecideSigned(t, ctx, s2, deny)
		idle(t, ctx, s2)
		if _, err := submitSigned(ctx, s2, deny); err != nil {
			t.Fatalf("the same signed decision again: got %v, want nil", err)
		}
		if _, err := submitSigned(ctx, s2, approve); !errors.Is(err, thread.ErrApprovalClosed) {
			t.Fatalf("another signature over the decided request: got %v, want ErrApprovalClosed", err)
		}
		idle(t, ctx, s2)
		if n := countKind(s2, "decision"); n != 1 || len(ran.snapshot()) != 0 {
			t.Fatalf("decision records %d, ran %v", n, ran.snapshot())
		}
	})
}

// A ring that adds a new key still verifies decisions signed under the
// old one — rotation without invalidating approvals in flight (ADR 0021
// §3) — and decisions signed with the new key verify too. The two rings
// are two Storages over one store, as two deployments are.
func TestKeyRotationInFlight(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
	s := mustCreate(t, ctx, over(t, js, thread.ApproverKeys(testRing(t))), agent)
	parkSend(t, ctx, s, "refund it")
	r, err := requestFor(ctx, s, "call_1")
	if err != nil {
		t.Fatal(err)
	}
	sdOld, err := testKey.Sign(r, core.ApproveToolCall("call_1"))
	if err != nil {
		t.Fatal(err)
	}
	newKey := thread.ApproverKey{ID: "k2", Secret: []byte("the new key, also secret!")}
	rotated := mustRing(t, thread.ApproverKey{ID: "k1", Secret: testKey.Secret}, newKey)
	agent2, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
	rotatedSt := over(t, js, thread.ApproverKeys(rotated))
	s2 := mustCreate(t, ctx, rotatedSt, agent2)
	parkSend(t, ctx, s2, "refund it")
	finish(t, mustDecideSigned(t, ctx, s2, signFor(t, ctx, s2, newKey, approveCall("call_1"))))
	mustClose(t, ctx, s)
	s3 := mustOpen(t, ctx, rotatedSt, s.Key().ID, agent)
	mustDecideSigned(t, ctx, s3, sdOld)
	idle(t, ctx, s3)
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("an old-key decision under the rotated ring: ran %v", got)
	}
}

// The unsigned door closes: an unsigned answer and Grant fail with
// ErrSignatureRequired; Submit decides.
func TestRequireSigned(t *testing.T) {
	ctx := context.Background()
	agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"2"}`}), wefttest.Say("run"))
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(testRing(t))), agent, thread.RequireSignedDecisions())
	parkSend(t, ctx, s, "refund it")
	if !info(t, context.Background(), s).RequireSignedDecisions {
		t.Fatal("RequiresSigned = false")
	}
	if _, err := decideAll(ctx, s, bind(s, approveCall("call_1"))); !errors.Is(err, thread.ErrSignatureRequired) {
		t.Fatalf("unsigned Decide: %v, want ErrSignatureRequired", err)
	}
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "refund"}); !errors.Is(err, thread.ErrSignatureRequired) {
		t.Fatalf("Grant: %v, want ErrSignatureRequired", err)
	}
	finish(t, mustDecideSigned(t, ctx, s, signFor(t, ctx, s, testKey, approveCall("call_1"))))
	if got := ran.snapshot(); len(got) != 1 || !got[0] {
		t.Fatalf("signed approval: %v", got)
	}
}

// The ring's own construction rules.
func TestKeyringValidation(t *testing.T) {
	for name, keys := range map[string][]thread.ApproverKey{
		"no keys":      nil,
		"empty id":     {{ID: "", Secret: []byte("sixteen-byte secret!")}},
		"empty secret": {{ID: "k", Secret: nil}},
		"duplicate ids": {
			{ID: "a", Secret: []byte("sixteen-byte secret a")},
			{ID: "a", Secret: []byte("sixteen-byte secret b")},
		},
	} {
		if _, err := thread.NewKeyring(keys...); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

// "Approve and always allow" travels through the signed path too: the
// grant lands with the decision, and the next identical call never
// parks.
func TestSignedApproveAlways(t *testing.T) {
	ctx := context.Background()
	agent, ran := runAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c1", Args: `{"command":"go build"}`}), wefttest.Say("one"),
		wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c2", Args: `{"command":"go build"}`}), wefttest.Say("two"),
	)
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(testRing(t))), agent)
	parkSend(t, ctx, s, "build")
	finish(t, mustDecideSigned(t, ctx, s, signFor(t, ctx, s, testKey, approveAlwaysCall("c1"))))
	if gs := mustGrants(t, s); len(gs) != 1 {
		t.Fatalf("a signed ApproveAlways recorded grants %+v", gs)
	}
	settled(t, ctx, s, "build again")
	if got := ran.snapshot(); len(got) != 2 {
		t.Fatalf("executions: %v", got)
	}
}

// A signed Deny mints no grant: only an approve grants (ADR 0021 §4), on
// the signed door too; a deny with Always set has no way to be signed
// (only SignApproveAlways sets it), and one forged in flight does not
// verify.
func TestSignedDenyAlwaysMintsNoGrant(t *testing.T) {
	ctx := context.Background()
	agent, ran := runAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c1", Args: `{"command":"go build"}`}), wefttest.Say("one"),
		wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c2", Args: `{"command":"go build"}`}), wefttest.Say("two"),
	)
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(testRing(t))), agent)
	parkSend(t, ctx, s, "build")
	r, err := requestFor(ctx, s, "c1")
	if err != nil {
		t.Fatal(err)
	}
	sd, err := testKey.Sign(r, core.DenyToolCall("c1", "not allowed"))
	if err != nil {
		t.Fatal(err)
	}
	sd.Always = true
	if err := thread.StorageOf(s).ToolApproval(r.ID).Submit(ctx, sd); !errors.Is(err, thread.ErrBadSignature) {
		t.Fatalf("a deny always = %v, want ErrBadSignature", err)
	}
	finish(t, mustDecideSigned(t, ctx, s, signFor(t, ctx, s, testKey, denyCall("c1", "not allowed"))))
	if len(mustGrants(t, s)) != 0 {
		t.Fatalf("grants %+v", mustGrants(t, s))
	}
	if _, pend := parkSend(t, ctx, s, "build again"); len(pend) != 1 || len(ran.snapshot()) != 0 {
		t.Fatalf("Pending after re-issuing the call: %d, ran %v", len(pend), ran.snapshot())
	}
}

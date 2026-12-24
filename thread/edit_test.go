package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// An edit is a revision (D1): it closes the request and opens a new one
// for the same call on the edited arguments, in canonical form (sorted
// keys, no space, no HTML escaping), at the next rev; the editor's
// decision is one approval of it. Without a quorum that resolves it: the
// call runs on the edited arguments and the model reads the pinned
// EDITED line. The revision survives a reopen. Both backends. Format 8:
// the session's agent runs the continuation at once (no AutoResume), so
// the reopen reads the finished record; format 7's IdempotencyKey helper
// is gone (the key is the engine's, k1 over the edited rev).
func TestEditOpensARevision(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		pay := &payTool{}
		agent := func(turns ...wefttest.Step) *core.Agent {
			return core.New(wefttest.Script(turns...), pay.def(), core.Name("test-agent"))
		}
		s := mustCreate(t, ctx, st, agent(wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{"to":"bob","amount":900}`}), wefttest.Say("done")))
		_, pend := parkSend(t, ctx, s, "pay bob")
		shown := pend[0]
		finish(t, mustDecide(t, ctx, s, editCall("c1", json.RawMessage(`{ "to": "<b&b>", "amount": 40 }`)).Bind(shown)))
		if p := mustPending(t, s); len(p) != 0 {
			t.Fatalf("an edit under no quorum left %+v pending", p)
		}
		mustClose(t, ctx, s)
		s2 := mustOpen(t, ctx, st, s.Key().ID, agent())
		// Sorted keys, no space, and '<', '>', '&' literal: the wait
		// payload keeps the canonical bytes, never HTML-escaped.
		const canonical = "EDITED: the call ran with the arguments {\"amount\":40,\"to\":\"<b&b>\"}\npaid"
		var waits []thread.AuditEntry
		var edits int
		for _, e := range audit(t, s2) {
			switch {
			case e.Kind == thread.AuditRequested:
				waits = append(waits, e)
			case e.Kind == thread.AuditDecision && e.Outcome == core.OutcomeEdit && e.Applied:
				edits++
			}
		}
		if len(waits) != 2 || waits[0].ApprovalID != shown.ID || revOf(t, waits[1].ApprovalID) == 0 || waits[1].ApprovalID == shown.ID || edits != 1 {
			t.Fatalf("waits %+v, applied edits %d: want the revision of %s at a new rev", waits, edits, shown.ID)
		}
		for _, e := range records(t, s2) {
			if e.Kind != journal.KindWait || e.Rev != revOf(t, waits[1].ApprovalID) {
				continue
			}
			var p struct{ Args payInput }
			if err := json.Unmarshal(e.Payload.Inline, &p); err != nil || p.Args != (payInput{To: "<b&b>", Amount: 40}) {
				t.Fatalf("the revision's arguments are not the edit: %s", e.Payload.Inline)
			}
			if !strings.Contains(string(e.Payload.Inline), `{"amount":40,"to":"<b&b>"}`) {
				t.Fatalf("the revision's payload is not the canonical arguments as written: %s", e.Payload.Inline)
			}
		}
		if runs := pay.snapshot(); len(runs) != 1 || runs[0] != (payInput{To: "<b&b>", Amount: 40}) {
			t.Fatalf("pay ran with %+v, want the edited arguments", runs)
		}
		if r, _ := resultOf(s2, "c1"); r.Content != canonical {
			t.Fatalf("the model read %q, want %q", r.Content, canonical)
		}
	})
}

// Under a quorum of 2 an edit does not decide alone (G1): the revision still
// needs two distinct approvers, the editor counted, and an approval of
// the old arguments does not count. Both backends, the revision read
// back after a reopen. Decision (2026-11-12): above one only signed
// decisions count, so the approvers are keys (format 7: unsigned Who).
func TestEditUnderQuorumNeedsAnotherApprover(t *testing.T) {
	eachShared(t, func(t *testing.T, open func(...thread.StorageOption) *thread.Storage) {
		ctx := context.Background()
		alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
		bob := thread.ApproverKey{ID: "bob", Secret: []byte("bob's sixteen-byte secret!!")}
		carol := thread.ApproverKey{ID: "carol", Secret: []byte("carol's sixteen-byte secret")}
		st := open(thread.ApproverKeys(mustRing(t, alice, bob, carol)))
		pay := &payTool{quorum: 2}
		agent := func(turns ...wefttest.Step) *core.Agent {
			return core.New(wefttest.Script(turns...), pay.def(), core.Name("test-agent"))
		}
		s := mustCreate(t, ctx, st, agent(wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{"to":"bob","amount":900}`})))
		_, pend := parkSend(t, ctx, s, "pay bob")
		old := pend[0]
		if _, err := submitSigned(ctx, s, signFor(t, ctx, s, alice, approveCall("c1"))); err != nil {
			t.Fatal(err)
		}
		idle(t, ctx, s)
		if next, err := submitSigned(ctx, s, signFor(t, ctx, s, bob, editCall("c1", json.RawMessage(`{"to":"bob","amount":40}`)))); err != nil || next != nil {
			t.Fatalf("DecideSigned(edit) = %v, %v; want recorded, nothing continued", next, err)
		}
		idle(t, ctx, s)
		mustClose(t, ctx, s)
		s2 := mustOpen(t, ctx, st, s.Key().ID, agent(wefttest.Say("done")))
		ps := mustPending(t, s2)
		if len(ps) != 1 || waitIDOf(t, ps[0].ID) == waitIDOf(t, old.ID) || revOf(t, ps[0].ID) == revOf(t, old.ID) || ps[0].Approvers != 2 || string(ps[0].Call.Args) != `{"amount":40,"to":"bob"}` {
			t.Fatalf("pending revision = %+v", ps)
		}
		if next, err := submitSigned(ctx, s2, signFor(t, ctx, s2, bob, approveCall("c1"))); err != nil || next != nil {
			t.Fatalf("the editor's second approval = %v, %v; want it counted once", next, err)
		}
		idle(t, ctx, s2)
		if len(mustPending(t, s2)) != 1 || len(pay.snapshot()) != 0 {
			t.Fatal("the editor counted twice")
		}
		if _, err := submitSigned(ctx, s2, signFor(t, ctx, s2, carol, approveCall("c1"))); err != nil {
			t.Fatal(err)
		}
		idle(t, ctx, s2)
		if runs := pay.snapshot(); len(runs) != 1 || runs[0] != (payInput{To: "bob", Amount: 40}) {
			t.Fatalf("pay ran with %+v", runs)
		}
	})
}

// A signed edit verifies, covers its edited arguments, survives a JSON
// round trip that escapes them, and is applied once, however often it is
// redelivered. (Format 7's second
// half — a recovery request takes no edit — is gone with recovery
// requests: an unknown outcome is pinned, J9.)
func TestSignedEditAndRecoveryRefusal(t *testing.T) {
	ctx := context.Background()
	k := thread.ApproverKey{ID: "k1", Secret: []byte("sixteen-byte test secret!")}
	pay := &payTool{}
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, k))), core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{"to":"bob","amount":900}`}),
		wefttest.Say("done"),
	), pay.def(), core.Name("test-agent")))
	parkSend(t, ctx, s, "pay")
	signed := signFor(t, ctx, s, k, editCall("c1", json.RawMessage(`{"to": "<bob>", "amount": 40}`)))
	wire, err := json.Marshal(signed) // escapes "<" in the raw arguments
	if err != nil {
		t.Fatal(err)
	}
	var back thread.SignedDecision
	if err := json.Unmarshal(wire, &back); err != nil {
		t.Fatal(err)
	}
	tampered := back
	tampered.Payload = []byte(strings.Replace(string(back.Payload), "40", "4000", 1))
	if _, err := submitSigned(ctx, s, tampered); !errors.Is(err, thread.ErrBadSignature) {
		t.Fatalf("a tampered edit = %v, want ErrBadSignature", err)
	}
	next, err := submitSigned(ctx, s, back)
	if err != nil {
		t.Fatalf("the signed edit over JSON = %v", err)
	}
	if _, err := submitSigned(ctx, s, back); err != nil {
		t.Fatalf("the same signed edit again = %v, want nil", err)
	}
	finish(t, next)
	idle(t, ctx, s)
	if _, err := submitSigned(ctx, s, back); err != nil { // the wait is at rev 1 now
		t.Fatalf("the same signed edit after it applied = %v, want nil", err)
	}
	idle(t, ctx, s)
	if runs := pay.snapshot(); len(runs) != 1 || runs[0] != (payInput{To: "<bob>", Amount: 40}) {
		t.Fatalf("pay ran with %+v", runs)
	}
}

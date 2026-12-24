package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// auditLine is an AuditEntry as the tests compare it: kind, outcome,
// actor, via, applied.
func auditLine(e thread.AuditEntry) string {
	return fmt.Sprintf("%s %s %s %s %t", e.Kind, e.Outcome, e.Actor, e.Via, e.Applied)
}

// ApprovalAudit holds every open, every answer (applied, or kept as
// evidence and why) and every close with its outcome, actor and channel,
// in record order. Both stores.
func TestApprovalAuditHoldsEveryAnswerAndWhy(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		ran := &argLog{}
		s := mustCreateManual(t, ctx, st, oneCallAgent("audit", typedOrderTool(ran)))
		turn, err := s.Send(ctx, core.User("refund order 7"))
		if err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s)
		a := mustPending(t, s)[0]
		h := st.ToolApproval(a.ID)
		if err := h.Edit(ctx, json.RawMessage(`{"order_id":5}`), thread.Actor("eve")); err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s)
		if err := h.Approve(ctx, thread.Actor("avi")); err != nil {
			t.Fatal(err)
		}
		if err := h.Deny(ctx, "no", thread.Actor("bob")); err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s)
		finish(t, turn)

		got, err := auditOf(ctx, s)
		if err != nil {
			t.Fatal(err)
		}
		var lines []string
		for i, e := range got {
			lines = append(lines, auditLine(e))
			if e.ApprovalID != a.ID || e.Tool != "refund" || e.At.IsZero() || (i > 0 && e.Seq < got[i-1].Seq) {
				t.Errorf("entry %d = %+v: want approval %s of refund, timed, in record order", i, e, a.ID)
			}
		}
		want := []string{
			"requested    false",
			"decision edit eve user false",
			"decision approve avi user true",
			"closed approve avi user true",
			"decision deny bob user false",
		}
		if fmt.Sprint(lines) != fmt.Sprint(want) {
			t.Fatalf("ApprovalAudit =\n%q\nwant\n%q", lines, want)
		}
		if !errors.Is(got[1].Refused, core.ErrInvalidDecision) || got[2].Refused != nil || !errors.Is(got[4].Refused, thread.ErrApprovalClosed) {
			t.Fatalf("Refused = %v, %v, %v; want the edit invalid, the approval none, the late deny closed", got[1].Refused, got[2].Refused, got[4].Refused)
		}
	})
}

// A signed answer the worker could not verify, an unsigned one on a
// session that requires signatures, and a second answer by an approver
// already counted are each kept with the reason.
func TestApprovalAuditSaysWhyASignedAnswerWasRefused(t *testing.T) {
	ctx := context.Background()
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
	bob := thread.ApproverKey{ID: "bob", Secret: []byte("bob's sixteen-byte secret!!")}
	mallory := thread.ApproverKey{ID: "alice", Secret: []byte("not alice's sixteen bytes!!")}
	js := memstore.New(time.Now)
	worker := over(t, js, thread.ApproverKeys(mustRing(t, alice, bob)))
	forger := over(t, js, thread.ApproverKeys(mustRing(t, mallory)), thread.ExternalWorkers())
	ran := &argLog{}
	s := mustCreateManual(t, ctx, worker, oneCallAgent("audit-signed", typedOrderTool(ran, core.RequireApprovers(2))), thread.RequireSignedDecisions())
	turn, err := s.Send(ctx, core.User("refund order 7"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	a := mustPending(t, s)[0]
	sign := func(k thread.ApproverKey) thread.SignedDecision {
		sd, err := k.Sign(a, core.ApproveToolCall("c1"))
		if err != nil {
			t.Fatal(err)
		}
		return sd
	}
	if err := forger.ToolApproval(a.ID).Submit(ctx, sign(mallory)); err != nil {
		t.Fatal(err) // the forger's own ring verifies it; the worker's does not
	}
	if err := worker.ToolApproval(a.ID).Submit(ctx, sign(alice)); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	if err := worker.ToolApproval(a.ID).Submit(ctx, sign(bob)); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	finish(t, turn)

	var why []error
	var lines []string
	for e, err := range s.ApprovalAudit(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		lines = append(lines, auditLine(e))
		if e.Kind == thread.AuditDecision {
			why = append(why, e.Refused)
			if !e.Signed {
				t.Errorf("decision %+v: want signed", e)
			}
		}
	}
	want := []string{
		"requested    false",
		"decision approve alice user false",
		"decision approve alice user true",
		"decision approve bob user true",
		"closed approve bob user true",
	}
	if fmt.Sprint(lines) != fmt.Sprint(want) {
		t.Fatalf("ApprovalAudit =\n%q\nwant\n%q", lines, want)
	}
	if !errors.Is(why[0], thread.ErrBadSignature) || why[1] != nil || why[2] != nil {
		t.Fatalf("Refused = %v; want the forgery a bad signature, the rest none", why)
	}
}

// ApprovalAudit of an erased session yields the entries its remaining
// records hold, then ErrErased; a fork's holds the origin's approval it
// copied.
func TestApprovalAuditOfAnErasedSessionAndAFork(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		ran := &argLog{}
		s := mustCreate(t, ctx, st, oneCallAgent("audit-erase", typedOrderTool(ran)))
		turn, pend := parkSend(t, ctx, s, "refund order 7")
		if err := st.ToolApproval(pend[0].ID).Approve(ctx, thread.Actor("avi")); err != nil {
			t.Fatal(err)
		}
		finish(t, turn)
		idle(t, ctx, s)
		before, err := auditOf(ctx, s)
		if err != nil || len(before) != 3 {
			t.Fatalf("ApprovalAudit = %+v, %v; want requested, decision, closed", before, err)
		}

		f := mustFork(t, ctx, s, mustLeaf(t, s))
		forked, err := auditOf(ctx, f)
		if err != nil || len(forked) != 3 {
			t.Fatalf("the fork's ApprovalAudit = %+v, %v; want the origin's three entries", forked, err)
		}
		for i := range forked {
			if auditLine(forked[i]) != auditLine(before[i]) || forked[i].Tool != "refund" {
				t.Fatalf("the fork's entry %d = %+v, want %+v", i, forked[i], before[i])
			}
		}

		if err := s.Erase(ctx, "dpo"); !erasedAsBackendSays(t, err) {
			t.Fatalf("Erase = %v", err)
		}
		after, err := auditOf(ctx, s)
		if !errors.Is(err, thread.ErrErased) {
			t.Fatalf("ApprovalAudit after Erase ended with %v, want ErrErased", err)
		}
		if len(after) != len(before) {
			t.Fatalf("ApprovalAudit after Erase = %+v, want the %d entries the records still hold", after, len(before))
		}
		for i := range after {
			if auditLine(after[i]) != auditLine(before[i]) || after[i].Seq != before[i].Seq {
				t.Fatalf("entry %d after Erase = %+v, want %+v", i, after[i], before[i])
			}
		}
	})
}

// ApprovalAudit costs one read of the session through the Storage's
// views: the same store calls as another such read (ToolApprovals),
// warm or cold, and no more.
func TestApprovalAuditIsOneRead(t *testing.T) {
	ctx := context.Background()
	calls := &storeCalls{Store: memstore.New(time.Now)}
	st := over(t, calls)
	ran := &argLog{}
	s := mustCreate(t, ctx, st, oneCallAgent("audit-cost", typedOrderTool(ran)))
	parkSend(t, ctx, s, "refund order 7")
	idle(t, ctx, s)
	cost := func(read func() error) int {
		t.Helper()
		before, _, _ := calls.counts()
		if err := read(); err != nil {
			t.Fatal(err)
		}
		after, _, _ := calls.counts()
		return after - before
	}
	audit := func() error { _, err := auditOf(ctx, s); return err }
	approvals := func() error { _, err := s.ToolApprovals(ctx); return err }
	cost(audit) // warm the cache
	// ToolApprovals adds the List of the session's children (it has none).
	if a, v := cost(audit), cost(approvals); a+1 != v || a == 0 {
		t.Fatalf("a warm ApprovalAudit made %d store calls, ToolApprovals %d: want the same one read, and ToolApprovals one List more", a, v)
	}
}

// refusedOf is the Refused of the one answer offered to session k that
// did not apply, as a reader on st reads it.
func refusedOf(t *testing.T, st *thread.Storage, k thread.SessionKey) error {
	t.Helper()
	var out []error
	for e, err := range st.Session(k).ApprovalAudit(context.Background()) {
		if err != nil {
			t.Fatal(err)
		}
		if e.Kind == thread.AuditDecision && !e.Applied && e.Via == thread.ViaUser {
			out = append(out, e.Refused)
		}
	}
	if len(out) != 1 {
		t.Fatalf("refused decisions: %v, want one", out)
	}
	return out[0]
}

// The worker notes why it kept a signed answer as evidence, so every
// reader reads its reason (here, the tool refused the edit), whatever
// approver keys it holds. Records with no note (written before weft
// 0.27) derive it with the reader's keys: a reader with no keys, or
// whose ring lacks the signing key, reads that the reason cannot be
// determined without it, never a bad signature.
func TestRefusedReasonOfASignedAnswerNeedsTheSigningKey(t *testing.T) {
	ctx := context.Background()
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
	bob := thread.ApproverKey{ID: "bob", Secret: []byte("bob's sixteen-byte secret!!")}
	js := memstore.New(time.Now)
	worker := over(t, js, thread.ApproverKeys(mustRing(t, alice)))
	ran := &argLog{}
	s := mustCreateManual(t, ctx, worker, oneCallAgent("refused-keys", typedOrderTool(ran)), thread.RequireSignedDecisions())
	if _, err := s.Send(ctx, core.User("refund order 7")); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	a := mustPending(t, s)[0]
	sd, err := alice.Sign(a, core.EditToolCall("c1", json.RawMessage(`{"order_id":5}`)))
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.ToolApproval(a.ID).Submit(ctx, sd); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)

	right := refusedOf(t, worker, s.Key())
	if !errors.Is(right, core.ErrInvalidDecision) || !strings.Contains(right.Error(), `the tool "refund" does not take them`) {
		t.Fatalf("with the signing key Refused = %v, want the tool's refusal", right)
	}
	for name, st := range map[string]*thread.Storage{
		"no keys": over(t, js, thread.ExternalWorkers()),
		"rotated": over(t, js, thread.ApproverKeys(mustRing(t, bob)), thread.ExternalWorkers()),
	} {
		if got := refusedOf(t, st, s.Key()); got == nil || got.Error() != right.Error() {
			t.Errorf("%s: Refused = %v, want the worker's noted reason %v", name, got, right)
		}
	}

	// The same records with no note, as an older writer left them.
	recs, err := js.Read(ctx, s.Key(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	hdr := journal.Header{Namespace: s.Key().Namespace, ID: s.Key().ID, Flags: map[string]string{engine.FlagRequireSigned: "true"}}
	var dec journal.StoredRecord
	for i, r := range recs {
		if r.Kind == journal.KindDecision {
			dec = r
		}
		if r.Kind == journal.KindInbox && r.Phase == journal.PhaseNote && dec.Seq == r.Seq-1 {
			recs[i].Kind = "unknown" // the note unwritten
		}
	}
	var a1 engine.ApprovalInfo
	for _, ai := range engine.ApprovalsOf(hdr, recs) {
		a1 = ai
	}
	for keys, want := range map[string]engine.Refusal{"": engine.RefusedUnverifiable, "bob": engine.RefusedUnverifiable, "alice": engine.RefusedEditArgs} {
		ring := engine.Keyring{}
		switch keys {
		case "alice":
			ring[alice.ID] = alice.Secret
		case "bob":
			ring[bob.ID] = bob.Secret
		}
		if got := engine.RefusalOf(hdr, recs, a1, dec, time.Time{}, ring); got != want {
			t.Errorf("no note, keys %q: %q, want %q", keys, got, want)
		}
	}
}

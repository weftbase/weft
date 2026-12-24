package thread_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// lifeKey is the dedupe key an approval hook keeps (ID, State,
// len(Approved)): over one approval's life it only grows.
type lifeKey struct {
	state    thread.ToolApprovalState
	approved int
}

// approvalLife records an approval's Info at each step of its life and
// fails the test when the dedupe key goes back: the state leaves open
// once, and the number approved never shrinks.
type approvalLife struct {
	t    *testing.T
	h    *thread.ToolApprovalHandle
	seen []lifeKey
}

func (l *approvalLife) read(ctx context.Context) thread.ToolApproval {
	l.t.Helper()
	a, err := l.h.Info(ctx)
	if err != nil {
		l.t.Fatalf("Info: %v", err)
	}
	k := lifeKey{a.State, len(a.Approved)}
	if n := len(l.seen); n > 0 {
		last := l.seen[n-1]
		if k.approved < last.approved || (last.state != thread.ToolApprovalOpen && k != last) {
			l.t.Fatalf("the dedupe key went back: %v after %v (%+v)", k, last, a)
		}
	}
	l.seen = append(l.seen, k)
	return a
}

func actors(ids ...string) []thread.Actor {
	out := make([]thread.Actor, len(ids))
	for i, id := range ids {
		out[i] = thread.Actor(id)
	}
	return out
}

// A fork's closed approval lists the approvers its own quorum counted:
// alice's approval copied from the origin is evidence there, so bob then
// alice in the fork read Approved [bob alice], decided by alice; the
// dedupe key grows over the approval's life.
func TestForkClosedApprovalLists(t *testing.T) {
	ctx := context.Background()
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
	bob := thread.ApproverKey{ID: "bob", Secret: []byte("bob's sixteen-byte secret!!")}
	agent, _ := quorumAgent(2,
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1"}`}),
		wefttest.Say("refunded"),
	)
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, alice, bob))), agent)
	parkSend(t, ctx, s, "refund it")
	if _, err := submitSigned(ctx, s, signFor(t, ctx, s, alice, approveCall("call_1"))); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	es := mustEntries(t, s)
	f := mustFork(t, ctx, s, es[len(es)-1].ID)
	idle(t, ctx, f)
	r, err := requestFor(ctx, f, "call_1")
	if err != nil {
		t.Fatal(err)
	}
	life := &approvalLife{t: t, h: approvalHandle(f, r.ID)}
	if a := life.read(ctx); len(a.Approved) != 0 {
		t.Fatalf("the fork's open approval lists %v, want none (alice's is the origin's)", a.Approved)
	}
	for _, k := range []thread.ApproverKey{bob, alice} {
		sd, err := signAnswer(k, r, approveCall("call_1"))
		if err != nil {
			t.Fatal(err)
		}
		if err := approvalHandle(f, r.ID).Submit(ctx, sd, thread.WaitApplied()); err != nil {
			t.Fatalf("%s: %v", k.ID, err)
		}
		life.read(ctx)
	}
	a := life.read(ctx)
	if a.State != thread.ToolApprovalApproved || !slices.Equal(a.Approved, actors("bob", "alice")) || a.DecidedBy != "alice" {
		t.Fatalf("the fork's closed approval: %+v; want approved, Approved [bob alice], decided by alice", a)
	}
}

// Without a fork, a quorum of two closed by k2 after k1 lists both, in
// order, and is decided by k2.
func TestQuorumClosedApprovalLists(t *testing.T) {
	ctx := context.Background()
	k1 := thread.ApproverKey{ID: "k1", Secret: []byte("k1's sixteen-byte secret!!")}
	k2 := thread.ApproverKey{ID: "k2", Secret: []byte("k2's sixteen-byte secret!!")}
	agent, ran := quorumAgent(2, refundCalls(1), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, k1, k2))), agent)
	turn, open := parkSend(t, ctx, s, "refund")
	life := &approvalLife{t: t, h: approvalHandle(s, open[0].ID)}
	life.read(ctx)
	for _, k := range []thread.ApproverKey{k1, k2} {
		sd, err := k.Sign(open[0], approveCall("c1").decision())
		if err != nil {
			t.Fatal(err)
		}
		if err := approvalHandle(s, open[0].ID).Submit(ctx, sd, thread.WaitApplied()); err != nil {
			t.Fatalf("%s: %v", k.ID, err)
		}
		life.read(ctx)
	}
	a := life.read(ctx)
	if a.State != thread.ToolApprovalApproved || !slices.Equal(a.Approved, actors("k1", "k2")) || a.DecidedBy != "k2" {
		t.Fatalf("closed approval %+v; want approved, Approved [k1 k2], decided by k2", a)
	}
	if _, err := turn.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("ran %v", got)
	}
}

// Where one approval suffices, the closed approval lists its one
// approver: the Actor of an unsigned answer, the key id of a signed one.
func TestSingleClosedApprovalLists(t *testing.T) {
	ctx := context.Background()
	key := thread.ApproverKey{ID: "k1", Secret: []byte("sixteen-byte test secret!")}
	agent, _ := refundAgent(refundCalls(2), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, key))), agent)
	_, open := parkSend(t, ctx, s, "refund two")
	byCall := map[string]thread.ToolApproval{}
	for _, a := range open {
		byCall[a.Call.ID] = a
	}
	if err := approvalHandle(s, byCall["c1"].ID).Approve(ctx, thread.Actor("user:a"), thread.WaitApplied()); err != nil {
		t.Fatal(err)
	}
	sd, err := key.Sign(byCall["c2"], approveCall("c2").decision())
	if err != nil {
		t.Fatal(err)
	}
	if err := approvalHandle(s, byCall["c2"].ID).Submit(ctx, sd, thread.Actor("user:b"), thread.WaitApplied()); err != nil {
		t.Fatal(err)
	}
	for call, want := range map[string]string{"c1": "user:a", "c2": "k1"} {
		a, err := approvalHandle(s, byCall[call].ID).Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if a.State != thread.ToolApprovalApproved || !slices.Equal(a.Approved, actors(want)) || a.DecidedBy != thread.Actor(want) {
			t.Errorf("%s: %+v; want approved, Approved [%s], decided by %s", call, a, want, want)
		}
	}
}

// One rule for a retried answer, whichever path its first try took: a
// retry of the answer that won is nil; a retry of one that lost is
// ErrApprovalClosed every time, with WaitApplied or without, whether the
// loser was kept as evidence (offered before the winner applied) or
// refused at the write (offered after).
func TestToolApprovalRetryRule(t *testing.T) {
	ctx := context.Background()
	retry := func(t *testing.T, name string, give func(...thread.DecideOption) error, want error) {
		t.Helper()
		for _, opts := range [][]thread.DecideOption{nil, {thread.WaitApplied()}} {
			for range 2 {
				err := give(opts...)
				if (want == nil) != (err == nil) || (want != nil && !errors.Is(err, want)) {
					t.Fatalf("%s retried (WaitApplied %v) = %v, want %v", name, len(opts) > 0, err, want)
				}
			}
		}
	}
	t.Run("evidence", func(t *testing.T) {
		agent, _ := refundAgent(refundCalls(1), wefttest.Say("done"))
		js := memstore.New(time.Now)
		s := mustCreateManual(t, ctx, over(t, js), agent)
		turn, err := s.Send(ctx, core.User("refund"))
		if err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s)
		open, err := s.ToolApprovals(ctx)
		if err != nil || len(open) != 1 {
			t.Fatalf("ToolApprovals = %v, %v", open, err)
		}
		h := approvalHandle(s, open[0].ID)
		alice := func(opts ...thread.DecideOption) error {
			return h.Approve(ctx, append(opts, thread.Actor("user:alice"))...)
		}
		bob := func(opts ...thread.DecideOption) error {
			return h.Deny(ctx, "no", append(opts, thread.Actor("user:bob"))...)
		}
		if err := alice(); err != nil {
			t.Fatal(err)
		}
		if err := bob(); err != nil { // accepted, not won: kept as evidence
			t.Fatal(err)
		}
		wakeOK(t, s)
		if _, err := turn.Wait(ctx); err != nil {
			t.Fatal(err)
		}
		retry(t, "the winner", alice, nil)
		retry(t, "the loser kept as evidence", bob, thread.ErrApprovalClosed)
	})
	t.Run("refused", func(t *testing.T) {
		agent, _ := refundAgent(refundCalls(1), wefttest.Say("done"))
		s := mustCreate(t, ctx, thread.Memory(), agent)
		_, open := parkSend(t, ctx, s, "refund")
		h := approvalHandle(s, open[0].ID)
		alice := func(opts ...thread.DecideOption) error {
			return h.Approve(ctx, append(opts, thread.Actor("user:alice"))...)
		}
		bob := func(opts ...thread.DecideOption) error {
			return h.Deny(ctx, "no", append(opts, thread.Actor("user:bob"))...)
		}
		if err := alice(thread.WaitApplied()); err != nil {
			t.Fatal(err)
		}
		retry(t, "the winner", alice, nil)
		retry(t, "the loser refused at the write", bob, thread.ErrApprovalClosed)
	})
}

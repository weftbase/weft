package thread_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// expiringSession is a session parked on one refund call (call_1)
// under ApprovalExpiry(time.Minute), on a store clock the test moves. The
// Storage's clock stays put (NewStorage leaves the store its own clock),
// so a Worker's Run never wakes it on its own: the
// test's call decides which path records the lapse.
func expiringSession(t *testing.T, ctx context.Context, turns ...wefttest.Step) (*thread.Session, *thread.Turn, thread.ToolApproval, *threadtest.Clock, *ranLog) {
	t.Helper()
	clock := newFakeClock()
	agent, ran := refundAgent(append([]wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"})}, turns...)...)
	s := mustCreate(t, ctx, over(t, memstore.New(clock.Now), thread.WithClock(newFakeClock())), agent, thread.ApprovalExpiry(time.Minute))
	parked, pend := parkSend(t, ctx, s, "refund it")
	idle(t, ctx, s)
	return s, parked, pend[0], clock, ran
}

// A decision for an approval past its expiry never runs the call: the
// answer fails with ErrApprovalExpired (judged by the store's time for its row, J6;
// the row is kept as evidence), the session records the lapse (an
// `expired` decision, the call denied) and, the lapse completing the
// boundary, the turn continues: Wait on the parked handle returns its
// answer.
func TestDecideOnExpiredRequestIsRefused(t *testing.T) {
	ctx := context.Background()
	s, parked, req, clock, ran := expiringSession(t, ctx, wefttest.Say("expired noted"))
	clock.Advance(time.Minute + time.Millisecond)
	if next, err := decideAll(ctx, s, approveCall("call_1").Bind(req)); !errors.Is(err, thread.ErrApprovalExpired) || next != nil {
		t.Fatalf("Decide on an expired request = %v, %v; want ErrApprovalExpired", next, err)
	}
	idle(t, ctx, s) // the wake Decide's refused row kicked records the lapse
	finish(t, parked)
	if got := ran.snapshot(); len(got) != 0 {
		t.Fatalf("an expired request's call ran on a late approval: %v", got)
	}
	if r, _ := resultOf(s, "call_1"); r.Content != "DENIED: expired: no decision before "+req.ExpiresAt.UTC().Format(time.RFC3339) || !r.IsError {
		t.Fatalf("the model saw %+v", r)
	}
	var expired, approved int
	for _, e := range audit(t, s) {
		switch {
		case e.Kind == thread.AuditDecision && e.Outcome == core.OutcomeExpired && e.Applied:
			expired++
		case e.Kind == thread.AuditDecision && e.Outcome == core.OutcomeApprove && e.Applied:
			approved++
		}
	}
	if expired != 1 || approved != 0 {
		t.Fatalf("expired %d, approvals applied %d", expired, approved)
	}
}

// A Send that finds the session parked on nothing but lapsed requests
// does not wait behind a boundary no one will decide: its wake records
// the lapse, the parked turn ends, and the follow-up runs.
func TestSendOverExpiredBoundaryResumes(t *testing.T) {
	ctx := context.Background()
	s, _, _, clock, ran := expiringSession(t, ctx, wefttest.Say("expired noted"), wefttest.Say("follow-up answered"))
	clock.Advance(time.Minute + time.Millisecond)
	if res := settled(t, ctx, s, "anything else?"); res.Text() != "follow-up answered" {
		t.Fatalf("follow-up reply: %q", res.Text())
	}
	if got := ran.snapshot(); len(got) != 0 {
		t.Fatalf("the expired call ran: %v", got)
	}
	if r, _ := resultOf(s, "call_1"); !strings.HasPrefix(r.Content, "DENIED: expired: no decision before ") {
		t.Fatalf("the lapsed call's result: %+v", r)
	}
}

// "Approve and always allow" grants only on an effective approval.
// Decision (2026-11-12): Always is refused on a quorum wait
// (ErrAlwaysUnderQuorum, nothing recorded) — format 7 recorded the first
// approval and minted the grant only when the quorum completed. Where
// one approval suffices the approval mints exactly one grant.
func TestApproveAlwaysGrantsOnlyAnEffectiveApproval(t *testing.T) {
	ctx := context.Background()
	t.Run("refused under a quorum", func(t *testing.T) {
		agent, ran := quorumAgent(2, wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1"}`}), wefttest.Say("refused"))
		s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(testRing(t))), agent)
		parkSend(t, ctx, s, "refund it")
		if _, err := decideAll(ctx, s, bind(s, approveAlwaysCall("call_1"))); !errors.Is(err, thread.ErrAlwaysUnderQuorum) {
			t.Fatalf("approve always under a quorum = %v, want ErrAlwaysUnderQuorum", err)
		}
		finish(t, decide(t, ctx, s, denyCall("call_1", "not this one")))
		if len(mustGrants(t, s)) != 0 || len(ran.snapshot()) != 0 {
			t.Fatalf("grants %+v, ran %v", mustGrants(t, s), ran.snapshot())
		}
	})
	t.Run("an effective approval mints the grant once", func(t *testing.T) {
		agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1"}`}), wefttest.Say("done"))
		s := mustCreate(t, ctx, thread.Memory(), agent)
		parkSend(t, ctx, s, "refund it")
		finish(t, decide(t, ctx, s, approveAlwaysCall("call_1")))
		if got := len(mustGrants(t, s)); got != 1 {
			t.Fatalf("grants after the approval: %d, want 1", got)
		}
		if got := ran.snapshot(); len(got) != 1 || !got[0] {
			t.Fatalf("the approved call: %v", got)
		}
	})
}

// Decide is the unsigned door and says so: its decision is recorded as
// the declared identity's, unsigned, and names the request it answers.
// Format 8 has no caller-written Via (format 7 forced it to "user"):
// the decision's actor is the verified sender, Who when given.
func TestDecideRecordsViaUser(t *testing.T) {
	ctx := context.Background()
	agent, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	_, pend := parkSend(t, ctx, s, "refund it")
	d := denyCall("call_1", "no")
	d.Who = "root"
	finish(t, decide(t, ctx, s, d))
	var got []thread.AuditEntry
	for _, e := range audit(t, s) {
		if e.Kind == thread.AuditDecision {
			got = append(got, e)
		}
	}
	if len(got) != 1 || got[0].Signed || got[0].Actor != "root" || got[0].Via == thread.ViaRule || got[0].Via == thread.ViaGrant || got[0].ApprovalID != pend[0].ID {
		t.Fatalf("recorded decision: %+v", got)
	}
}

// A decided call never runs twice on its one approval. A Branch back to
// the decided boundary — to the decision, or to the wait before it —
// does not open the call again. Format 8 (J12: a step's records are found
// by seq, on every branch): the call stays settled, so there is nothing
// to decide again (format 7 showed it pending and took a new decision).
func TestBranchBackToDecisionNeedsNewDecision(t *testing.T) {
	ctx := context.Background()
	agent, ran := refundAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1234"}`}),
		wefttest.Say("refunded"),
		wefttest.Say("not refunded again"),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	parkSend(t, ctx, s, "refund it")
	finish(t, decide(t, ctx, s, approveCall("call_1")))
	var waitID, decisionID string
	for _, e := range mustEntries(t, s) {
		switch e.Kind {
		case journal.KindWait:
			waitID = e.ID
		case journal.KindDecision:
			decisionID = e.ID
		}
	}
	for _, id := range []string{decisionID, waitID} {
		if err := s.Branch(ctx, id); err != nil {
			t.Fatalf("Branch %s: %v", id, err)
		}
		idle(t, ctx, s)
		if got := mustPending(t, s); len(got) != 0 {
			t.Fatalf("Pending after branching back to %s: %+v", id, got)
		}
		if got := ran.snapshot(); len(got) != 1 {
			t.Fatalf("the call ran %d times on one approval", len(got))
		}
	}
	if _, err := decideAll(ctx, s, bind(s, approveCall("call_1"))); err != nil {
		t.Fatalf("the same approval again = %v, want nil (a retry)", err)
	}
	if _, err := decideAll(ctx, s, bind(s, denyCall("call_1", "late"))); !errors.Is(err, thread.ErrApprovalClosed) {
		t.Fatalf("another answer to the settled call = %v, want ErrApprovalClosed", err)
	}
}

// A decision the origin made is the origin's: a fork taken at the
// decided boundary — at the wait, before the decision (a fork point ends
// an append, and the decision's append runs the call) — holds the call
// pending, runs nothing on the origin's approval, and decides it itself.
func TestForkDoesNotInheritDecisions(t *testing.T) {
	ctx := context.Background()
	agent, ran := refundAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1234"}`}),
		wefttest.Say("origin resumed"),
		wefttest.Say("fork resumed"),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	parkSend(t, ctx, s, "refund it")
	finish(t, decide(t, ctx, s, approveCall("call_1")))
	var waitID string
	for _, e := range mustEntries(t, s) {
		if e.Kind == journal.KindWait {
			waitID = e.ID
		}
	}
	f := mustFork(t, ctx, s, waitID)
	idle(t, ctx, f)
	if got := mustPending(t, f); len(got) != 1 || got[0].Call.ID != "call_1" {
		t.Fatalf("the fork's Pending: %+v, want the call pending", got)
	}
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("the fork ran the call on the origin's approval: %v", got)
	}
	decide(t, ctx, f, denyCall("call_1", "not in the fork"))
	idle(t, ctx, f)
	if r, _ := resultOf(f, "call_1"); r.Content != "DENIED: not in the fork" {
		t.Fatalf("the fork's result: %+v", r)
	}
	if got := len(mustPending(t, s)); got != 0 {
		t.Fatalf("the origin's Pending: %d", got)
	}
}

// Under a quorum a chain step's approval leaves the call open, and the call
// parks like any other: a full request (run, time, expiry), OnApproval
// told. Above one only signed approvals count, so the chain's verdict (a
// session grant, the tool's approval rule) counts for nothing and two
// signed approvals complete it.
func TestQuorumChainApprovalStillParksARequest(t *testing.T) {
	ctx := context.Background()
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
	bob := thread.ApproverKey{ID: "bob", Secret: []byte("bob's sixteen-byte secret!!")}
	approve := core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoApprove() })
	for name, rule := range map[string]core.ToolOption{"grant": nil, "rule": approve} {
		t.Run(name, func(t *testing.T) {
			var mu sync.Mutex
			var notified []thread.ToolApproval
			ran := &ranLog{}
			refund := core.Tool("refund", "Refund an order.", func(ctx context.Context, in refundInput) (string, error) {
				c, _ := core.CallFromContext(ctx)
				ran.add(c.Approved)
				return "refunded " + in.OrderID, nil
			}, core.RequireApprovers(2), rule)
			agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1"}`}), wefttest.Say("done")),
				core.Name("approvals-test"), refund)
			clock := newFakeClock()
			hook := thread.OnApproval(func(_ context.Context, r thread.ToolApproval) {
				mu.Lock()
				notified = append(notified, r)
				mu.Unlock()
			})
			s := mustCreate(t, ctx, thread.Memory(thread.WithClock(clock), thread.ApproverKeys(mustRing(t, alice, bob)), hook), agent, thread.ApprovalExpiry(time.Hour))
			if rule == nil {
				if err := grantKeyed(ctx, s, thread.Grant{Tool: "refund"}); err != nil {
					t.Fatal(err)
				}
			}
			parked, pend := parkSend(t, ctx, s, "refund it")
			idle(t, ctx, s)
			if len(pend) != 1 {
				t.Fatalf("Pending: %d, want the call awaiting its quorum", len(pend))
			}
			r := pend[0]
			if waitIDOf(t, r.ID) == "" || r.Turn != parked.ID() || !r.ExpiresAt.Equal(clock.Now().Add(time.Hour)) || r.Approvers != 2 {
				t.Fatalf("the parked request is not a full request: %+v", r)
			}
			mu.Lock()
			if len(notified) != 1 || notified[0].ID != r.ID || notified[0].State != thread.ToolApprovalOpen {
				t.Fatalf("OnApproval deliveries: %+v", notified)
			}
			mu.Unlock()
			for _, k := range []thread.ApproverKey{alice, bob} {
				if _, err := submitSigned(ctx, s, signFor(t, ctx, s, k, approveCall("call_1"))); err != nil {
					t.Fatal(err)
				}
				idle(t, ctx, s)
			}
			if got := ran.snapshot(); len(got) != 1 || !got[0] {
				t.Fatalf("the call after its quorum: %v", got)
			}
		})
	}
}

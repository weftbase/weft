package thread_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// Expiry is the store's clock to judge (J6): Request returns a
// lapsed request as it stands, its Expiry in the past; a signature over
// it fails with ErrExpired by the store's time for its row, and the lapse
// is recorded as every path records it (an `expired` decision, the call
// denied), so Pending stops offering it, and under RequireSigned (no
// unsigned Decide) the boundary continues over the denial.
//
// The test wakes the session itself: under a Worker's Run, the clock's
// advance makes the wait due and
// a wake of the loop's own may sweep the request before Request reads it.
func TestSignedDecisionSweepsALapsedRequest(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock()
	agent, ran := refundAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1"}`}),
		wefttest.Say("lapsed, not refunded"),
	)
	s := mustCreateManual(t, ctx, thread.Memory(thread.WithClock(clock), thread.ApproverKeys(testRing(t))), agent, thread.RequireSignedDecisions(),
		thread.ApprovalExpiry(time.Hour))
	if _, err := s.Send(ctx, core.User("refund it")); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	if pend := mustPending(t, s); len(pend) != 1 {
		t.Fatalf("Pending = %+v, want the parked call", pend)
	}
	clock.Advance(2 * time.Hour)
	r, err := requestFor(ctx, s, "call_1")
	if err != nil || clock.Now().Before(r.ExpiresAt) {
		t.Fatalf("Request on a lapsed request: %+v, %v; want it, lapsed", r, err)
	}
	sd, err := signAnswer(testKey, r, approveCall("call_1"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := submitSigned(ctx, s, sd); !errors.Is(err, thread.ErrApprovalExpired) {
		t.Fatalf("a signature over a lapsed request: %v, want ErrExpired", err)
	}
	wakeOK(t, s)
	if pend := mustPending(t, s); len(pend) != 0 {
		t.Fatalf("Pending still offers the lapsed request: %+v", pend)
	}
	if n := auditCount(t, s, func(e thread.AuditEntry) bool {
		return e.Kind == thread.AuditDecision && e.Outcome == core.OutcomeExpired
	}); n != 1 {
		t.Fatalf("the lapse recorded %d expired decisions, want 1", n)
	}
	if got := contextTexts(s); len(got) == 0 || got[len(got)-1] != "lapsed, not refunded" {
		t.Errorf("the boundary continued to %v, want the run's end over the denial", got)
	}
	if len(ran.snapshot()) != 0 {
		t.Error("the lapsed call ran")
	}
	if a, err := requestFor(ctx, s, "call_1"); err != nil {
		t.Fatal(err)
	} else if info, err := approvalHandle(s, a.ID).Info(ctx); err != nil || info.State != thread.ToolApprovalExpired {
		t.Errorf("Info after the lapse: %+v, %v, want expired", info, err)
	}
}

// An ApprovalExpiry no wait can carry (under 1ms, or
// above the 90-day open-turn cap) was accepted at session creation; the first
// parked call then failed while building its wait, after the model had
// answered, and every retry asked the model again. Define refuses it
// before anything runs; 0 (the default) and the bounds
// themselves are accepted.
func TestApprovalExpiryOutOfRangeIsRefused(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	agent, _ := refundAgent(wefttest.Say("hi"))
	for _, d := range []time.Duration{-time.Second, 500 * time.Microsecond, 90*24*time.Hour + time.Millisecond, 100 * 24 * time.Hour} {
		if s, err := startNew(ctx, st, agent, thread.ApprovalExpiry(d)); err == nil || s != nil || !strings.Contains(err.Error(), "ApprovalExpiry") {
			t.Fatalf("Define(ApprovalExpiry(%v)) = %v, %v; want refused", d, s, err)
		}
	}
	s := mustCreateManual(t, ctx, st, agent, thread.ApprovalExpiry(90*24*time.Hour))
	if _, err := attach(ctx, st, s.Key().ID, agent, thread.ApprovalExpiry(time.Hour*24*91)); err == nil || !strings.Contains(err.Error(), "ApprovalExpiry") {
		t.Fatal("Define accepted an ApprovalExpiry over the cap")
	}
	if _, err := s.Send(ctx, core.User("go")); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	for _, d := range []time.Duration{0, time.Millisecond} {
		o := mustOpenManual(t, ctx, st, s.Key().ID, agent, thread.ApprovalExpiry(d))
		_ = closeSession(ctx, o)
	}
}

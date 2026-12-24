package thread_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/wefttest"
)

// An answer to an approval that has expired is ErrApprovalExpired
// whether or not a wake already recorded the lapse, signed or not; once
// the lapse is recorded nothing is offered, so answering again is the
// same refusal and writes no decision record. The test
// wakes the session itself, so the lapse is recorded first,
// deterministically: the order a Worker's sweep can take.
func TestDecideAfterRecordedLapse(t *testing.T) {
	for _, signed := range []bool{false, true} {
		name := "Decide"
		if signed {
			name = "DecideSigned"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			clock := newFakeClock()
			agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
			s := mustCreateManual(t, ctx, thread.Memory(thread.WithClock(clock), thread.ApproverKeys(testRing(t))), agent,
				thread.ApprovalExpiry(time.Hour))
			if _, err := s.Send(ctx, core.User("refund it")); err != nil {
				t.Fatal(err)
			}
			wakeOK(t, s)
			r, err := requestFor(ctx, s, "call_1")
			if err != nil {
				t.Fatal(err)
			}
			decide := func() error {
				if !signed {
					_, err := decideAll(ctx, s, approveCall("call_1").Bind(r))
					return err
				}
				sd, err := signAnswer(testKey, r, approveCall("call_1"))
				if err != nil {
					t.Fatal(err)
				}
				_, err = submitSigned(ctx, s, sd)
				return err
			}
			clock.Advance(2 * time.Hour)
			wakeOK(t, s) // records the lapse
			if len(mustPending(t, s)) != 0 {
				t.Fatalf("pending %v after the lapse was recorded", mustPending(t, s))
			}
			if err := decide(); !errors.Is(err, thread.ErrApprovalExpired) {
				t.Fatalf("a decision after the recorded lapse: got %v, want ErrExpired", err)
			}
			wakeOK(t, s)
			before := countKind(s, "decision")
			if err := decide(); !errors.Is(err, thread.ErrApprovalExpired) {
				t.Fatalf("the same decision again: got %v, want ErrApprovalExpired (refused, nothing offered)", err)
			}
			wakeOK(t, s)
			if n := countKind(s, "decision"); n != before {
				t.Fatalf("the refused answers wrote %d decision records", n-before)
			}
			if len(ran.snapshot()) != 0 {
				t.Fatal("the lapsed call ran")
			}
		})
	}
}

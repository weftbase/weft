package core

// settleToolError's order, pinned where the scheduler cannot reorder
// it (P9-errortype-fix): this file is internal because the Timeout
// path's two branches race on an expired deadline, and only the
// settlement itself is deterministic.

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// countedDeadlineErr matches context.DeadlineExceeded; its Error panics
// and is counted.
type countedDeadlineErr struct{ calls *atomic.Int32 }

func (e countedDeadlineErr) Error() string {
	e.calls.Add(1)
	panic("countedDeadlineErr.Error")
}
func (countedDeadlineErr) Is(target error) bool { return target == context.DeadlineExceeded }

// isPanicsErr's Is panics.
type isPanicsErr struct{}

func (isPanicsErr) Error() string { return "is" }
func (isPanicsErr) Is(error) bool { panic("isPanicsErr.Is") }

// The deadline fact comes first on the Timeout path: an error matching
// DeadlineExceeded under an expired deadline is settled expired, with
// Error never called. Off the Timeout path (expired nil), or before the
// deadline, the text is read and a panicking Error is the handler's
// contained panic. A panic in Is is the contained panic either way.
func TestSettleReadsTheDeadlineFirst(t *testing.T) {
	yes := func() bool { return true }
	no := func() bool { return false }
	parkAndDeadline := fmt.Errorf("%w: %w", ErrApprovalRequired, context.DeadlineExceeded)

	if f := settleToolError(context.Background(), "x", parkAndDeadline, new(handlerMark), yes); !f.expired || !f.deadline || f.text != "" {
		t.Errorf("park+deadline, expired: %+v, want expired and nothing else read", f)
	}
	for name, expired := range map[string]func() bool{"no timeout": nil, "not expired": no} {
		if f := settleToolError(context.Background(), "x", parkAndDeadline, new(handlerMark), expired); f.text == "" || f.expired {
			t.Errorf("park+deadline, %s: %+v, want its text read", name, f)
		}
	}

	var calls atomic.Int32
	err := countedDeadlineErr{calls: &calls}
	if f := settleToolError(context.Background(), "x", err, new(handlerMark), yes); !f.expired || calls.Load() != 0 {
		t.Errorf("Error-panicking deadline error, expired: %+v, %d Error calls; want expired, none", f, calls.Load())
	}
	mark := new(handlerMark)
	mark.returning(err)
	f := settleToolError(context.Background(), "x", err, mark, no)
	if want := `tool "x" panicked: countedDeadlineErr.Error`; f.text != want || f.errType != "panic" || f.panicLayer != panicLayerHandler || f.expired {
		t.Errorf("Error-panicking deadline error, not expired: %+v, want %q from the handler", f, want)
	}

	for name, expired := range map[string]func() bool{"no timeout": nil, "expired": yes} {
		f := settleToolError(context.Background(), "x", isPanicsErr{}, new(handlerMark), expired)
		if want := `tool "x" panicked: isPanicsErr.Is`; f.text != want || f.panicLayer != panicLayerMiddleware {
			t.Errorf("Is panics, %s: %+v, want %q from the middleware (the handler returned nothing)", name, f, want)
		}
	}
}

// C9: a handler that answers right at its Timeout keeps its answer.
// When the answer and the deadline are both ready, awaitAnswer takes
// the answer — every time, by construction (a select alone would pick
// at random and throw a real result away for a timeout).
func TestAwaitAnswerPrefersTheAnswerAtTheDeadline(t *testing.T) {
	deadline := make(chan struct{})
	close(deadline)
	dl := time.Now()
	for range 200 {
		done := make(chan timedOutcome, 1)
		done <- timedOutcome{out: "paid", at: dl}
		o, answered := awaitAnswer(done, deadline, dl)
		if !answered || o.out != "paid" {
			t.Fatalf("awaitAnswer = %+v, %v; want the answer that was waiting", o, answered)
		}
	}
	// No answer waiting: the deadline.
	if _, answered := awaitAnswer(make(chan timedOutcome, 1), deadline, dl); answered {
		t.Fatal("awaitAnswer answered with no answer waiting")
	}
	// An answer given after the deadline — the handler reacting to the
	// deadline's cancellation — is a timeout, whichever case is seen.
	for range 200 {
		done := make(chan timedOutcome, 1)
		done <- timedOutcome{out: "never", at: dl.Add(time.Millisecond)}
		if o, answered := awaitAnswer(done, deadline, dl); answered {
			t.Fatalf("awaitAnswer = %+v; want a timeout for an answer after the deadline", o)
		}
	}
}

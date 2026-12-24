package wefttest

import (
	"context"

	"github.com/weftbase/weft/core"
)

// SteerAt is the run option that steers a run deterministically: msgs
// are delivered at step's drain points (core.Steering) and nothing
// drains at any other step. Keyed by step, not by time or channel
// state, so a replayed run (Replay) cannot diverge from its recording:
// the delivered messages are part of the next model request's
// transcript, and a steer that differs from the recorded one misses its
// fixture loudly (ErrNoFixture) instead of drifting (ADR 0017, ADR 0019
// §6). For the same reason a live test steers through SteerAt too: the
// schedule the test ran is the schedule the file shows.
//
//	res, err := agt.Generate(ctx, core.Prompt("which door?"),
//		wefttest.SteerAt(0, core.User("prefer the left door")))
//
// A run has one steering source, so of two SteerAt options the last
// wins. The messages are copied when SteerAt is called and again at
// every delivery: neither the caller's slice nor the run's transcript
// aliases them.
func SteerAt(step int, msgs ...core.Message) core.RunOption {
	held := append([]core.Message(nil), msgs...)
	return core.Steering(func(_ context.Context, at core.SteerPoint) []core.Message {
		if at.Step != step || len(held) == 0 {
			return nil
		}
		return append([]core.Message(nil), held...)
	})
}

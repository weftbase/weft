package engine_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	. "github.com/weftbase/weft/internal/engine"

	"github.com/weftbase/weft/journal"
)

// overflowPlan is a Before hook that replaces the plan with one
// claiming reason overflow whatever the compaction is for.
func overflowPlan(_ context.Context, p *Preparation) (CompactVerdict, error) {
	return Replace(Compaction{Reason: journal.CompactOverflow, Summary: "HOST", FirstKept: p.FirstKept}), nil
}

// Reason overflow is the overflow re-run's alone, since the restart count
// reads it (Turn.Asks): a hook's replacement claiming overflow on a
// threshold compaction records hook, and ApplyCompaction refuses a plan
// of reason overflow with ErrInvalidCompaction.
func TestCompactOverflowReasonIsTheReRuns(t *testing.T) {
	t.Run("hook", func(t *testing.T) {
		e := newCompactEnv(t)
		e.m.answer = measuredSay(1600)
		e.cfg.Window, e.cfg.Reserve = 2000, 500
		e.cfg.Before = overflowPlan
		e.turn("m1", "one")
		e.turn("m2", "two")
		if hs := e.compactions(); len(hs) != 1 || hs[0].Reason != journal.CompactHook {
			t.Fatalf("compactions %+v, want one of reason hook", hs)
		}
	})
	t.Run("apply", func(t *testing.T) {
		e := newCompactEnv(t)
		e.turn("m1", "one")
		e.turn("m2", "two")
		plan, err := e.in.PreviewCompaction(ctx, e.k, e.cfg)
		if err != nil {
			t.Fatal(err)
		}
		plan.Reason = journal.CompactOverflow
		if _, err := e.in.ApplyCompaction(ctx, e.k, user, "a1", plan); !errors.Is(err, ErrInvalidCompaction) {
			t.Fatalf("ApplyCompaction of reason overflow: %v, want ErrInvalidCompaction", err)
		}
		if n := len(e.inbox()); n != 0 {
			t.Fatalf("%d rows stored", n)
		}
	})
}

// A compaction is written only with room for the model step it is for
// (compactRoom: its record, then the step's intent, its result and the
// turn's close). With the turn's room to grow one record short of that,
// the trigger does not compact and the step is asked and recorded (a
// compaction there would leave the answer no room: the model would be
// paid and its answer refused); at that room, the compaction is written
// and the step after it is asked and recorded too.
func TestCompactNeedsRoomForItsStep(t *testing.T) {
	smallSegment(t)
	step := journal.StepRecords()
	for _, grow := range []int64{step, step + 1} {
		t.Run(strings.Repeat("+", int(grow-step)), func(t *testing.T) {
			t.Parallel()
			e := newCompactEnvOn(t, "memory")
			e.m.answer = measuredSay(1600)
			e.cfg.Window, e.cfg.Reserve = 2000, 500
			e.turn("m1", "one")
			// m2's start leaves grow records for the turn to grow into,
			// beyond the record kept for a cancel (journal.CancelRoom).
			head := int64(e.stat().HeadSeq)
			e.fill(int(segmentRecords - head - 1 - journal.CancelRoom - grow))
			e.offer("m2", "two")
			e.wake(e.worker())
			s := e.fold()
			tu := s.Turn()
			if !tu.Ended || tu.Reason != "" || len(tu.Models) != 1 {
				t.Fatalf("turn %+v, want the step answered and recorded", tu)
			}
			compacted := len(e.compactions()) == 1
			if want := grow > step; compacted != want {
				t.Fatalf("compacted %v with %d to grow into, want %v", compacted, grow, want)
			}
		})
	}
}

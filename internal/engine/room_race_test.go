package engine_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
)

// racer is a store that, before each of the first races appends its
// trigger names, offers a message to the session: a row landing between
// the wake's inbox read and its append. It counts the store's
// segment_records refusals of appends.
type racer struct {
	journal.Store
	trigger func(journal.Batch) bool
	races   int
	refused int
}

func (r *racer) Append(c context.Context, k journal.SessionKey, cond journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	if r.races > 0 && r.trigger(b) {
		r.races--
		_, _, _ = (Inbox{Store: r.Store}).Send(c, k, user, "racer"+strconv.Itoa(r.races), core.User("late"))
	}
	seqs, at, err := r.Store.Append(c, k, cond, b)
	var ce *journal.CapError
	if errors.As(err, &ce) && ce.Cap == journal.CapSegmentRecords {
		r.refused++
	}
	return seqs, at, err
}

// hasModel reports a batch holding a model record of phase.
func hasModel(phase string) func(journal.Batch) bool {
	return func(b journal.Batch) bool {
		for _, r := range b.Records {
			if r.Kind == journal.KindModel && r.Phase == phase {
				return true
			}
		}
		return false
	}
}

// A row offered between the wake's last inbox read and a growth append
// (the model intent before the call, the model's answer after it) makes
// the store refuse the append. The wake does not fail: it folds again,
// reads the inbox, and takes the no-room path (the turn ends
// model_error) or records the answer if it still fits. The rooms are
// every room where scenario A's growth fits before the late row and not
// after, and the late row races each of them.
func TestGrowthAppendRace(t *testing.T) {
	smallSegment(t)
	for phase, rooms := range map[string][]int{journal.PhaseIntent: {8}, journal.PhaseResult: {27, 28, 29}} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			for _, room := range rooms {
				e := newEnvOn(t, "memory")
				e.fill(segmentRecords - room)
				e.offer("msg1", "hi")
				st := &racer{Store: e.store, trigger: hasModel(phase), races: 1}
				w := e.worker(ScenarioATools(e.world), nil)
				w.Store = st
				if err := w.Wake(ctx, e.k); err != nil {
					t.Fatalf("room %d: wake failed: %v (refused %d)", room, err, st.refused)
				}
				if st.refused == 0 {
					t.Fatalf("room %d: the late row raced nothing", room)
				}
				s := e.foldTail()
				if tr := s.Turn(); tr == nil || !tr.Ended {
					t.Fatalf("room %d: turn %+v, want ended after the refused append", room, tr)
				}
				if head := e.stat().HeadSeq; head > uint64(segmentRecords) {
					t.Fatalf("room %d: head %d past the cap", room, head)
				}
			}
		})
	}
}

// refuser is a store that refuses, for want of segment room, the first
// refuse appends its trigger names, storing nothing: as the store does
// when rows the wake has not read took the room (CheckBatchRoom).
type refuser struct {
	journal.Store
	trigger func(journal.Batch) bool
	refuse  int
}

func (r *refuser) Append(c context.Context, k journal.SessionKey, cond journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	if r.refuse > 0 && r.trigger(b) {
		r.refuse--
		return nil, time.Time{}, journal.Errorf(journal.CapSegmentRecords.Check(journal.MaxSegmentRecords+1), "refused")
	}
	return r.Store.Append(c, k, cond, b)
}

// A paid answer whose append is refused for room a second time, after
// the wake re-read the inbox and judged it to fit again, ends the turn
// model_error with the no-room cause: the model is not asked again.
func TestAnswerRefusedTwiceEndsTheTurn(t *testing.T) {
	e := newEnvOn(t, "memory")
	e.offer("msg1", "hi")
	w := e.worker(ScenarioATools(e.world), nil)
	w.Store = &refuser{Store: e.store, trigger: hasModel(journal.PhaseResult), refuse: 2}
	if err := w.Wake(ctx, e.k); err != nil {
		t.Fatalf("wake failed: %v", err)
	}
	asks := 0
	for _, r := range e.read() {
		if r.Kind == journal.KindModel && r.Phase == journal.PhaseIntent {
			asks++
		}
	}
	if asks != 1 {
		t.Fatalf("%d model intents, want 1: the paid answer is not asked for again", asks)
	}
	s := e.fold()
	tr := s.Turn()
	if tr == nil || !tr.Ended || tr.Reason != EndModelError || len(tr.Models) != 0 {
		t.Fatalf("turn %+v, want ended model_error with no answer recorded", tr)
	}
	var cause string
	for _, r := range e.read() {
		if r.Kind == journal.KindTurn && r.Phase == journal.PhaseEnd {
			cause = string(r.Payload.Inline)
		}
	}
	if !strings.Contains(cause, "segment_records") {
		t.Fatalf("turn end cause %s, want the no-room cause naming the cap", cause)
	}
}

// hasRecord reports a batch holding a record ok accepts.
func hasRecord(ok func(journal.Record) bool) func(journal.Batch) bool {
	return func(b journal.Batch) bool {
		for _, r := range b.Records {
			if ok(r) {
				return true
			}
		}
		return false
	}
}

// A row racing a re-run's append (the new attempt of a Safe call found
// on resume: reRunRoom judged it to fit) makes the store refuse it; the
// wake re-plans and the call settles as recovery settles one it does
// not run again, never failing the wake. The rooms left are every room
// where the re-run fits before the racing row and not after.
func TestReRunAppendRace(t *testing.T) {
	smallSegment(t)
	for left := int64(5); left <= 6; left++ {
		e := newEnvOn(t, "memory")
		e.fill(segmentRecords - 21)
		e.offer("msg1", "look up")
		tools := []Tool{e.world.SafeTool(ToolLookup)}
		w := e.worker(tools, func(b Boundary) bool { return b.Kind == BToolAfter })
		w.Model = ScriptedModel{World: e.world, Script: manyCalls(ToolLookup, 2)}
		if err := w.Wake(ctx, e.k); !errors.Is(err, ErrKilled) {
			t.Fatalf("left %d: first wake %v, want killed after the handler ran", left, err)
		}
		e.clk.Add(ttl + 1)
		// Rows that apply to nothing (one record each) leave left
		// records beyond the reserve: the re-run's room, which the
		// racing message takes.
		s := e.stat()
		for j := range segmentRecords - int64(s.HeadSeq) - s.Reserve - left {
			if _, err := e.store.Offer(ctx, e.k, journal.InboxMsg{Kind: journal.OfferCancel, DedupeKey: "pad" + strconv.FormatInt(j, 10), From: "api"}); err != nil {
				t.Fatal(err)
			}
		}
		st := &racer{Store: e.store, races: 1, trigger: hasRecord(func(r journal.Record) bool {
			return r.Kind == journal.KindTool && r.Phase == journal.PhaseIntent && r.Attempt > 1
		})}
		w = e.worker(tools, nil)
		w.Model = ScriptedModel{World: e.world, Script: manyCalls(ToolLookup, 2)}
		w.Store = st
		if err := w.Wake(ctx, e.k); err != nil {
			t.Fatalf("left %d: wake failed: %v (refused %d)", left, err, st.refused)
		}
		if st.refused == 0 {
			t.Fatalf("left %d: the racing row raced nothing", left)
		}
		noRoom := false
		for _, ts := range e.foldTail().Steps {
			if r, ok := ts.Settled(); ok && r.Status == journal.ToolUnknown && strings.Contains(string(r.Payload), "no room") {
				noRoom = true
			}
		}
		if !noRoom {
			t.Fatalf("left %d: no call settled unknown for want of room after the refused re-run", left)
		}
		if head := e.stat().HeadSeq; head > uint64(segmentRecords) {
			t.Fatalf("left %d: head %d past the cap", left, head)
		}
	}
}

// A row racing a compaction's append never fails the wake, and the turn
// ends: its answer recorded, or, at the least room where the store takes
// the row, model_error (the record a cancel needs is then the only one
// left beyond the turn's close).
func TestCompactionAppendRace(t *testing.T) {
	smallSegment(t)
	step := journal.StepRecords()
	for extra := int64(3); extra <= 5; extra++ {
		e := newCompactEnvOn(t, "memory")
		e.m.answer = measuredSay(1600)
		e.cfg.Window, e.cfg.Reserve = 2000, 500
		e.turn("m1", "one")
		head := int64(e.stat().HeadSeq)
		e.fill(int(segmentRecords - head - 1 - journal.CancelRoom - step - 1 - extra))
		e.offer("m2", "two")
		st := &racer{Store: e.store, races: 1, trigger: hasRecord(func(r journal.Record) bool { return r.Kind == journal.KindCompaction })}
		w := e.worker()
		w.Store = st
		if err := w.Wake(ctx, e.k); err != nil {
			t.Fatalf("extra %d: wake failed: %v (refused %d)", extra, err, st.refused)
		}
		if st.races != 0 || len(e.inbox()) == 0 && len(e.fold().Turns) < 3 {
			t.Fatalf("extra %d: the racing row raced nothing", extra)
		}
		if tu := e.fold().Turns[1]; len(e.compactions()) != 1 || !tu.Ended || (extra == 3) != (tu.Reason == EndModelError) {
			t.Fatalf("extra %d: refused %d, compactions %d, turn %+v", extra, st.refused, len(e.compactions()), tu)
		}
		if head := e.stat().HeadSeq; head > uint64(segmentRecords) {
			t.Fatalf("extra %d: head %d past the cap", extra, head)
		}
	}
}

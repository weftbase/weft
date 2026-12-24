package engine_test

import (
	"errors"
	"strconv"
	"testing"

	"github.com/weftbase/weft/core"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
)

// A session whose segment is full (room 0:
// HeadSeq at the segment_records cap) can write nothing, so it takes no
// row: a wake with nothing to do succeeds, writes nothing and releases;
// Send and Decide are refused at once with the segment_records cap error
// and store nothing (journal.CheckOfferRoom), so no wake loops on a row
// it cannot consume (docs/limits.md L7; segment rollover is deferred).
func TestSegmentRoomZero(t *testing.T) {
	smallSegment(t)
	full := func(t *testing.T, e *env) {
		t.Helper()
		if st := e.stat(); int64(st.HeadSeq)+st.Reserve != segmentRecords {
			t.Fatalf("head %d, reserve %d: want the segment full", st.HeadSeq, st.Reserve)
		}
	}
	refused := func(t *testing.T, e *env, err error) {
		t.Helper()
		var ce *journal.CapError
		if !errors.As(err, &ce) || ce.Cap != journal.CapSegmentRecords || !errors.Is(err, journal.ErrCap) {
			t.Fatalf("offer = %v, want the segment_records cap error", err)
		}
		if n := len(e.inbox()); n != 0 {
			t.Fatalf("inbox %d, want nothing stored", n)
		}
		full(t, e)
	}
	settled := func(t *testing.T, e *env, w Worker) {
		t.Helper()
		e.wakeOK(w) // nothing to consume: no loop
		full(t, e)
		if st := e.stat(); st.Holder != "" || !st.WakeAt.IsZero() {
			t.Fatalf("not released, or a wake left: %+v", st)
		}
	}
	// The refused send leaves the full segment as it was: the wake after
	// it is the idle wake.
	t.Run("send", func(t *testing.T) {
		t.Parallel()
		e := newEnvOn(t, "memory")
		e.fill(segmentRecords)
		_, _, err := (Inbox{Store: e.store}).Send(ctx, e.k, user, "msg1", core.User("hello"))
		refused(t, e, err)
		settled(t, e, e.worker(nil, nil))
		if s := e.fold(); len(s.Turns) != 0 {
			t.Fatalf("turns %+v", s.Turns)
		}
	})
	t.Run("decide", func(t *testing.T) {
		t.Parallel()
		e := newEnvOn(t, "memory")
		recs, step, args, cm := e.emailCall(LoopProto)
		e.write(et0.Add(deadline), append(recs, e.emailWait(step, args, cm, 0, deadline))...)
		e.fill(segmentRecords - len(recs) - 1 - int(e.stat().Reserve))
		w := stepByName(t, e.fold(), ToolEmail).Wait
		_, err := (Inbox{Store: e.store}).Decide(ctx, e.k, user, "d1", DecisionFor(w, OutcomeApprove), SigningKey{ID: "dk1", Key: decKey})
		refused(t, e, err)
		if n := e.emailRan(); n != 0 {
			t.Fatalf("email ran %d times", n)
		}
	})
}

// Near the segment's limit an open turn still closes. A parked turn
// holds the room of its close (a cancel record, a decision and a result
// for the wait, the end: journal.Batch.Reserve). A decision is accepted
// with room to apply and close beyond it (journal.DecisionRecords) and
// the record kept for a cancel (journal.CancelRoom), and closes the
// turn; one record short it is refused, stores nothing, and a cancel,
// accepted while the kept record is left, ends the turn. At the least
// room the engine parks at, a cancel is accepted and ends the turn.
func TestSegmentRoomCloses(t *testing.T) {
	smallSegment(t)
	const held = 4 // the parked turn's reserve
	ended := func(t *testing.T, e *env, reason string) {
		t.Helper()
		s := e.foldTail()
		if !s.Turn().Ended || s.Turn().Reason != reason {
			t.Fatalf("turn %+v, want ended %s", s.Turn(), reason)
		}
		if st := e.stat(); st.Holder != "" {
			t.Fatalf("not released: %+v", st)
		}
		e.wellFormed()
	}
	decisionRoom := int(held + journal.DecisionRecords() + journal.CancelRoom)
	t.Run("decision at its room", func(t *testing.T) {
		t.Parallel()
		e := parkAt(t, "memory", decisionRoom)
		if st := e.stat(); st.Reserve != held {
			t.Fatalf("reserve %d, want %d", st.Reserve, held)
		}
		w := stepByName(t, e.foldTail(), ToolEmail).Wait
		e.decide("d1", w, OutcomeApprove)
		e.wakeOK(e.workerB(nil))
		if n := e.emailRan(); n != 1 {
			t.Fatalf("email ran %d times", n)
		}
		if s := e.foldTail(); !s.Turn().Ended || s.Turn().Reason == EndCanceled {
			t.Fatalf("turn %+v, want it closed by the decision", s.Turn())
		}
		if st := e.stat(); st.Holder != "" {
			t.Fatalf("not released: %+v", st)
		}
		e.wellFormed()
	})
	t.Run("decision short, cancel", func(t *testing.T) {
		t.Parallel()
		e := parkAt(t, "memory", decisionRoom-1)
		pads := len(e.inbox())
		w := stepByName(t, e.foldTail(), ToolEmail).Wait
		_, err := (Inbox{Store: e.store}).Decide(ctx, e.k, user, "d1", DecisionFor(w, OutcomeApprove), SigningKey{ID: "dk1", Key: decKey})
		var ce *journal.CapError
		if !errors.As(err, &ce) || ce.Cap != journal.CapSegmentRecords {
			t.Fatalf("decide = %v, want the segment_records cap error", err)
		}
		if n := len(e.inbox()); n != pads {
			t.Fatalf("inbox %d, want nothing stored", n)
		}
		e.cancel("cancel1")
		e.wakeOK(e.workerB(nil))
		if n := e.emailRan(); n != 0 {
			t.Fatalf("email ran %d times", n)
		}
		ended(t, e, EndCanceled)
	})
	t.Run("cancel at low room", func(t *testing.T) {
		t.Parallel()
		room := int(held + journal.CancelRoom + 1) // the least the engine parks at
		e := parkAt(t, "memory", room)
		e.cancel("cancel1")
		e.wakeOK(e.workerB(nil))
		ended(t, e, EndCanceled)
		// The cancel record, the email's result and the end.
		if st := e.stat(); st.HeadSeq != uint64(segmentRecords-room+3) {
			t.Fatalf("head %d, want %d", st.HeadSeq, segmentRecords-room+3)
		}
	})
}

// A burst of messages near the limit never makes a wake fail.
// Each waiting message holds the room of its turn, in the inbox
// (journal.OfferRoom) and once queued (the open turn's model steps leave
// it), so the store takes only as many as can start and close, and every
// turn it took ends.
func TestSegmentRoomBurst(t *testing.T) {
	smallSegment(t)
	for _, room := range []int{5, 9, 13} {
		t.Run(strconv.Itoa(room), func(t *testing.T) {
			t.Parallel()
			e := newEnvOn(t, "memory")
			e.fill(segmentRecords - room)
			took := 0
			for i := range 5 {
				_, _, err := (Inbox{Store: e.store}).Send(ctx, e.k, user, "m"+strconv.Itoa(i), core.User("hi"))
				switch {
				case err == nil:
					took++
				case !errors.Is(err, journal.ErrCap):
					t.Fatal(err)
				}
			}
			if want := (room - int(journal.CancelRoom)) / int(journal.OfferRoom(journal.OfferMessage)); took != want {
				t.Fatalf("took %d messages, want %d", took, want)
			}
			w := e.worker(nil, nil)
			w.Model = textModel(e.world) // a turn asks once and answers
			e.wakeOK(w)
			s := e.fold()
			if len(s.Turns) != took || len(s.Queued) != 0 || len(e.inbox()) != 0 {
				t.Fatalf("%d turns, %d queued, %d rows; want %d turns", len(s.Turns), len(s.Queued), len(e.inbox()), took)
			}
			for _, tu := range s.Turns {
				if !tu.Ended {
					t.Fatalf("turn %+v open", tu)
				}
			}
			if st := e.stat(); st.Holder != "" {
				t.Fatalf("not released: %+v", st)
			}
			e.wellFormed()
		})
	}
}

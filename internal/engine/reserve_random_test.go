package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"

	"github.com/weftbase/weft/core"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
)

// isSegmentCap reports a segment_records cap error.
func isSegmentCap(err error) bool {
	var ce *journal.CapError
	return errors.As(err, &ce) && ce.Cap == journal.CapSegmentRecords
}

// randomSession drives scenario B on one session with random offers
// (stray cancels among them) and wakes, killed or not, with and without
// an approval rule, quorum 1 or 2: the random session generator of
// TestReserveRandom and of the fold split tests.
type randomSession struct {
	t    *testing.T
	e    *env
	r    *rand.Rand
	in   Inbox
	seed int
	room int // parkAt's room, for failure messages; 0 if unset
	log  []string
	n    int
	// outcomes are the decisions step offers on an open wait; an edit
	// offers editArgs.
	outcomes []string
}

// editArgs are the corrected arguments of a random edit.
const editArgs = `{"to":"b@example.com"}`

func newRandomSession(t *testing.T, e *env, r *rand.Rand, seed int) *randomSession {
	return &randomSession{t: t, e: e, r: r, in: Inbox{Store: e.store}, seed: seed, outcomes: []string{OutcomeApprove, OutcomeDeny}}
}

func (d *randomSession) key(p string) string { d.n++; return p + strconv.Itoa(d.n) }

func (d *randomSession) worker(kill bool) Worker {
	var hook func(Boundary) bool
	if kill {
		left := 1 + d.r.IntN(12)
		hook = func(Boundary) bool { left--; return left == 0 }
	}
	w := d.e.workerB(hook)
	if d.r.IntN(3) == 0 {
		setQuorum(&w, 2)
	}
	if d.r.IntN(2) == 0 {
		v := d.r.IntN(3)
		setRule(&w, func(context.Context, core.ToolCallPart) (string, string) {
			switch v {
			case 0:
				return OutcomeApprove, ""
			case 1:
				return OutcomeDeny, "no"
			}
			return "", ""
		})
	}
	return w
}

// wake wakes the session; a killed wake moves the clock past the lease.
func (d *randomSession) wake(kill bool) {
	d.t.Helper()
	err := d.worker(kill).Wake(ctx, d.e.k)
	d.log = append(d.log, fmt.Sprintf("wake kill=%v -> %v", kill, err))
	switch {
	case err == nil:
	case errors.Is(err, ErrKilled):
		d.e.clk.Add(ttl + 1)
	default:
		d.t.Fatalf("seed %d room %d: wake failed: %v\nlog %v", d.seed, d.room, err, d.log)
	}
}

func (d *randomSession) openTurn() *Turn {
	s := d.e.foldTail()
	if tt := s.Turn(); tt != nil && !tt.Ended {
		return tt
	}
	return nil
}

// step runs one random operation: no wake fails on anything but a
// kill, the head never passes the segment cap, and a cancel of the open
// turn is always taken.
func (d *randomSession) step() {
	d.t.Helper()
	e, r, in := d.e, d.r, d.in
	var err error
	op := r.IntN(10)
	switch op {
	case 0, 1:
		busy := []Busy{BusyQueue, BusyInterrupt, BusyRollback, BusyReject, BusySteer}[r.IntN(5)]
		_, _, err = in.SendAs(ctx, e.k, user, d.key("m"), core.User("more"), busy)
	case 2:
		if tt := d.openTurn(); tt != nil {
			_, err = in.Steer(ctx, e.k, user, d.key("s"), tt.ID, core.User("also"))
		}
	case 3:
		// the open wait with the lowest step id, so a seed replays
		s := e.foldTail()
		var open *ToolStep
		for _, id := range slices.Sorted(maps.Keys(s.Steps)) {
			if ts := s.Steps[id]; ts.Open() && ts.Wait != nil {
				open = ts
				break
			}
		}
		if open != nil {
			dec := DecisionFor(open.Wait, d.outcomes[r.IntN(len(d.outcomes))])
			if dec.Outcome == OutcomeEdit {
				dec.Args = json.RawMessage(editArgs)
			}
			_, err = in.Decide(ctx, e.k, user, d.key("d"), dec, SigningKey{ID: "dk1", Key: decKey})
		}
	case 4:
		if tt := d.openTurn(); tt != nil {
			_, err = in.Cancel(ctx, e.k, user, d.key("c"), tt.ID)
			pending := false
			for _, row := range e.inbox() {
				if row.Kind == RowCancel && row.Target == tt.ID {
					pending = true
				}
			}
			if isSegmentCap(err) && !pending {
				d.t.Fatalf("seed %d: cancel of open turn refused: %v\nlog %v", d.seed, err, d.log)
			}
		}
	case 5:
		_, err = in.Grant(ctx, e.k, user, d.key("g"), Grant{Tool: ToolLookup})
	case 6, 7:
		d.wake(r.IntN(3) == 0)
	case 8:
		d.wake(false)
	case 9: // a cancel of a turn that may never start
		_, err = in.Cancel(ctx, e.k, user, d.key("x"), turnOf(d.key("someday")))
	}
	st := e.stat()
	d.log = append(d.log, fmt.Sprintf("op %d -> %v [head %d res %d inbox %d]\n", op, err, st.HeadSeq, st.Reserve, len(e.inbox())))
	if st.HeadSeq > uint64(journal.CapSegmentRecords.Limit()) {
		d.t.Fatalf("over cap %+v", st)
	}
}

// drain cancels every open turn and wakes until the session is idle.
func (d *randomSession) drain() {
	d.t.Helper()
	for range 40 {
		d.wake(false)
		tt := d.openTurn()
		if tt == nil && len(d.e.inbox()) == 0 {
			return
		}
		if tt != nil {
			if _, err := d.in.Cancel(ctx, d.e.k, user, d.key("dc"), tt.ID); err != nil {
				d.t.Fatalf("seed %d: drain cancel: %v\nlog %v", d.seed, err, d.log)
			}
		}
	}
	d.t.Fatalf("seed %d: never drained: turn %+v inbox %d\nlog %v", d.seed, d.openTurn(), len(d.e.inbox()), d.log)
}

// Random offers, wakes killed or not, near the segment cap: no wake
// fails on anything but a kill, the head never passes the cap, a cancel
// of the open turn is always taken, and the session drains. Seeds 0 and
// 2 on memory and 0 on SQLite (each wake reads the full segment): they
// cover every statement of the engine and the stores that seeds 0 to 3
// on memory and 0 to 1 on SQLite did.
func TestReserveRandom(t *testing.T) {
	smallSegment(t)
	for _, seed := range []int{0, 2} {
		for _, backend := range backends {
			if backend == "sqlite" && seed != 0 {
				continue
			}
			t.Run(fmt.Sprintf("%s/%d", backend, seed), func(t *testing.T) {
				t.Parallel()
				r := rand.New(rand.NewPCG(uint64(seed), 7))
				room := 5 + r.IntN(36)
				d := newRandomSession(t, parkAt(t, backend, room), r, seed)
				d.room = room
				for range 30 {
					d.step()
				}
				d.drain()
			})
		}
	}
}

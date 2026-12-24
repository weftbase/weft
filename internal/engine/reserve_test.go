package engine_test

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
)

// parkCost is the records a scenario B turn writes from its message to
// its park on the email call's approval wait.
func parkCost(t *testing.T) int {
	t.Helper()
	e := newEnvOn(t, "memory")
	e.offer("msg1", "hi")
	e.wake(e.workerB(nil))
	return int(e.stat().HeadSeq)
}

// leastPark is the least room a scenario B turn can park with: its
// answer is recorded with room for the answer, the close of its three
// calls, a started mark and the decision chain's records each
// (chainRoom: 4) and the record kept for a cancel (25), and its park then
// took 7 of them (the answer, two intents, the wait, a mark, two
// results).
const leastPark = 18

// parkAt is a scenario B turn the engine parked on the email call's
// approval wait with room records left in the segment beyond the rows
// waiting in its inbox. Below leastPark, rows that apply to nothing (a
// cancel naming no turn: one record each, consumed as evidence) take
// the rest. The session is a copy of parked's: the SQLite files, or the
// memory store's export imported; foldTail starts from the park's
// records without reading them again.
func parkAt(t *testing.T, backend string, room int) *env {
	t.Helper()
	p := parked(t, backend, max(room, leastPark))
	e := storeEnv(t, backend, p.at, p.db)
	if p.db == nil {
		if _, err := e.store.Import(ctx, p.x); err != nil {
			t.Fatal(err)
		}
	}
	e.k, e.n, e.tail.base = p.k, p.n, p.recs
	for i := range p.room - room {
		if _, err := e.store.Offer(ctx, e.k, journal.InboxMsg{Kind: journal.OfferCancel, DedupeKey: "pad" + strconv.Itoa(i), From: "api"}); err != nil {
			t.Fatal(err)
		}
	}
	return e
}

// park is a scenario B turn parked with room records left in its
// segment (parked): its SQLite files (db), or its export from a memory
// store (x); its records, which every copy holds (recs: shared, never changed); and the env state a test
// goes on from: the session, the clock and the workers made so far.
// The world is not carried: the park leaves nothing in it a later step
// reads (the email has not run, and the model is next asked at a
// position it was never asked at).
type park struct {
	db   map[string][]byte
	x    journal.Exported
	recs []journal.StoredRecord
	k    journal.SessionKey
	at   time.Time
	n    int
	room int
}

// parks holds the parks built, per backend and room: each segment of
// segmentRecords records is built and parked once, and copied into
// every test that parks at that room.
var parks struct {
	mu sync.Mutex
	m  map[parkKey]*parkOnce
}

type parkKey struct {
	backend string
	room    int
}

type parkOnce struct {
	once sync.Once
	p    *park
}

// parked is the park of a scenario B turn with room records left in the
// segment, built on first use: the turn's message and its run to the
// email call's approval wait, after rows filling the segment to that
// room.
func parked(t *testing.T, backend string, room int) park {
	t.Helper()
	atSmallSegment(t)
	parks.mu.Lock()
	if parks.m == nil {
		parks.m = map[parkKey]*parkOnce{}
	}
	o := parks.m[parkKey{backend, room}]
	if o == nil {
		o = &parkOnce{}
		parks.m[parkKey{backend, room}] = o
	}
	parks.mu.Unlock()
	o.once.Do(func() {
		cost := parkCost(t)
		e := newEnvOn(t, backend)
		e.fill(segmentRecords - cost - room)
		e.offer("msg1", "hi")
		e.wake(e.workerB(nil))
		e.tail.base = e.read()
		if got := segmentRecords - int64(e.stat().HeadSeq); got != int64(room) || !idleOn(e) {
			t.Fatalf("room %d, want %d parked", got, room)
		}
		p := &park{recs: e.tail.base, k: e.k, at: e.clk.Now(), n: e.n, room: room}
		if e.file != "" {
			if err := e.raw.(io.Closer).Close(); err != nil {
				t.Fatal(err)
			}
			p.db = map[string][]byte{}
			for _, suffix := range []string{"", "-wal"} {
				b, err := os.ReadFile(e.file + suffix)
				switch {
				case err == nil:
					p.db[suffix] = b
				case !errors.Is(err, fs.ErrNotExist):
					t.Fatal(err)
				}
			}
		} else {
			var b bytes.Buffer
			if err := journal.Export(ctx, e.store, e.k, &b); err != nil {
				t.Fatal(err)
			}
			x, err := journal.ReadExport(&b)
			if err != nil {
				t.Fatal(err)
			}
			p.x = x
		}
		o.p = p
	})
	if o.p == nil {
		t.Fatalf("the %s park at room %d failed to build", backend, room)
	}
	return *o.p
}

// idleOn reports the open turn parked on the email call's open wait.
func idleOn(e *env) bool {
	s := e.foldTail()
	if s.Turn() == nil || s.Turn().Ended {
		return false
	}
	ts := stepByName(e.t, s, ToolEmail)
	return ts.Open()
}

// accepted reports err nil, and a segment_records cap error false; any
// other error fails t.
func acceptedOffer(t *testing.T, err error) bool {
	t.Helper()
	var ce *journal.CapError
	switch {
	case err == nil:
		return true
	case errors.As(err, &ce) && ce.Cap == journal.CapSegmentRecords:
		return false
	}
	t.Fatal(err)
	return false
}

// Near the segment's limit, no sequence of accepted offers wedges a
// session whose turn is parked: every message the store takes is
// consumed, a cancel the store takes ends the open turn, and every wake
// succeeds and releases (docs/limits.md L7).
func TestReserveParkedTurn(t *testing.T) {
	smallSegment(t)
	for _, backend := range []string{"memory", "sqlite"} {
		t.Run(backend, func(t *testing.T) {
			t.Parallel()
			// A message queued behind the parked turn, then a cancel: at
			// the last room that refuses the message and the first that
			// takes it (rooms below and above take the same paths).
			t.Run("queue then cancel", func(t *testing.T) {
				t.Parallel()
				for _, room := range []int{8, 9} {
					t.Run(strconv.Itoa(room), func(t *testing.T) {
						t.Parallel()
						e := parkAt(t, backend, room)
						_, _, err := (Inbox{Store: e.store}).Send(ctx, e.k, user, "msg2", core.User("more"))
						if took := acceptedOffer(t, err); took != (room == 9) {
							t.Fatalf("message taken %v at room %d", took, room)
						}
						e.wakeOK(e.workerB(nil))
						_, err = (Inbox{Store: e.store}).Cancel(ctx, e.k, user, "cancel1", turnOf("msg1"))
						if acceptedOffer(t, err) {
							e.wakeOK(e.workerB(nil))
							if s := e.foldTail(); !s.Turns[len(s.Turns)-1].Ended && len(s.Turns) == 1 {
								t.Fatalf("turn %+v not canceled", s.Turn())
							}
						} else if !idleOn(e) {
							s := e.foldTail()
							t.Fatalf("cancel refused while the turn %+v is not parked", s.Turn())
						}
						settledOK(t, e)
					})
				}
			})
			// Messages sent and woken one by one until the store refuses
			// one; then a cancel ends the parked turn.
			t.Run("burst then cancel", func(t *testing.T) {
				t.Parallel()
				e := parkAt(t, backend, 12)
				took := 0
				for i := range 12 {
					_, _, err := (Inbox{Store: e.store}).Send(ctx, e.k, user, "m"+strconv.Itoa(i), core.User("more"))
					if !acceptedOffer(t, err) {
						break
					}
					took++
					e.wakeOK(e.workerB(nil))
				}
				if took == 0 {
					t.Fatal("no message taken")
				}
				_, err := (Inbox{Store: e.store}).Cancel(ctx, e.k, user, "cancel1", turnOf("msg1"))
				if !acceptedOffer(t, err) {
					t.Fatal("cancel refused")
				}
				e.wakeOK(e.workerB(nil))
				if s := e.foldTail(); !s.Turns[0].Ended || s.Turns[0].Reason != EndCanceled {
					t.Fatalf("turn %+v, want canceled", s.Turns[0])
				}
				settledOK(t, e)
			})
		})
	}
}

// settledOK wakes e until it is released with nothing due, at most a
// few times, each wake succeeding; every turn either ended or parked.
func settledOK(t *testing.T, e *env) {
	t.Helper()
	for range 8 {
		if st := e.stat(); len(e.inbox()) == 0 && (st.WakeAt.IsZero() || st.WakeAt.After(e.clk.Now())) {
			break
		}
		e.wakeOK(e.workerB(nil))
	}
	if n := len(e.inbox()); n != 0 {
		t.Fatalf("%d rows left unconsumed", n)
	}
	if st := e.stat(); st.Holder != "" || st.HeadSeq > uint64(segmentRecords) {
		t.Fatalf("stat %+v", st)
	}
}

// A re-run grows the open turn's reserve, so recovery runs a call again
// only with room for it; past that room the call settles as recovery
// settles one it does not run again: a call that may have started
// `unknown`, one that never started `canceled`. A worker killed each time
// the call runs never makes a wake fail on the cap: every wake is killed
// or succeeds, and the turn ends.
func TestReserveReRuns(t *testing.T) {
	smallSegment(t)
	for _, c := range []struct {
		name   string
		status string
		kill   func(Boundary) bool
		par    int
	}{
		// Killed once the handler ran: a Safe call is run again.
		{"may have started", journal.ToolUnknown, func(b Boundary) bool { return b.Kind == BToolAfter }, 0},
		// Killed before the started mark of a separate dispatch group
		// (the first append naming a tool step): the call never
		// started and is dispatched again.
		{"never started", journal.ToolCanceled, func(b Boundary) bool { return b.Kind == BAppendBefore && strings.Contains(b.Step, ".c") }, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newEnvOn(t, "memory")
			// The answer of two calls is recorded with no room to spare
			// (the answer, the close of two calls, a mark and the
			// decision chain's records each, the record kept for a
			// cancel); the re-runs then share what its chain room left.
			e.fill(segmentRecords - 21)
			e.offer("msg1", "look up")
			ended := false
			for i := 0; i < 2*MaxAutoRetries+2 && !ended; i++ {
				if i == 1 {
					// Rows that apply to nothing (consumed as evidence,
					// one record each) take all but one record of what
					// is left beyond the reserve and the kept record.
					st := e.stat()
					left := segmentRecords - int64(st.HeadSeq) - st.Reserve
					for j := range left - journal.CancelRoom - 1 {
						if _, err := e.store.Offer(ctx, e.k, journal.InboxMsg{Kind: journal.OfferCancel, DedupeKey: "pad" + strconv.FormatInt(j, 10), From: "api"}); err != nil {
							t.Fatal(err)
						}
					}
				}
				w := e.worker([]Tool{e.world.SafeTool(ToolLookup)}, c.kill)
				w.Model = ScriptedModel{World: e.world, Script: manyCalls(ToolLookup, 2)}
				w.Parallelism = c.par
				switch err := w.Wake(ctx, e.k); {
				case errors.Is(err, ErrKilled):
					e.clk.Add(ttl + 1)
				case err != nil:
					t.Fatalf("wake %d: %v", i, err)
				default:
					s := e.foldTail()
					ended = s.Turn().Ended
				}
			}
			s := e.foldTail()
			if !s.Turn().Ended {
				t.Fatalf("turn %+v open", s.Turn())
			}
			found := false
			for _, ts := range s.Steps {
				if r, ok := ts.Settled(); ok && r.Status == c.status && strings.Contains(string(r.Payload), "no room") {
					found = true
				}
			}
			if !found {
				rs := e.read()
				t.Fatalf("no call settled %s for want of room: %v", c.status, shape(rs[len(rs)-20:]))
			}
			if st := e.stat(); st.HeadSeq > uint64(segmentRecords) || st.Holder != "" {
				t.Fatalf("stat %+v", st)
			}
		})
	}
}

// Each row kind near the cap while a parked turn holds its close
// (journal.Batch.Reserve): a row is taken only with its own room
// (journal.OfferRoom) and the record kept for a cancel
// (journal.CancelRoom) left beyond the reserve; one record short it is
// refused with the segment_records cap error. A row taken is consumed,
// and a cancel after it is still taken and ends the parked turn.
func TestReserveOfferKinds(t *testing.T) {
	smallSegment(t)
	const held = 4 // the parked turn's reserve
	in := func(e *env) Inbox { return Inbox{Store: e.store} }
	for _, c := range []struct {
		kind  string
		offer func(e *env) error
	}{
		{journal.OfferMessage, func(e *env) error {
			_, _, err := in(e).Send(ctx, e.k, user, "m2", core.User("more"))
			return err
		}},
		{journal.OfferSteer, func(e *env) error {
			_, err := in(e).Steer(ctx, e.k, user, "s1", turnOf("msg1"), core.User("also"))
			return err
		}},
		{RowGrant, func(e *env) error {
			_, err := in(e).Grant(ctx, e.k, user, "g1", Grant{Tool: ToolLookup})
			return err
		}},
		{RowLabel, func(e *env) error {
			s := e.foldTail()
			_, err := in(e).Label(ctx, e.k, user, "l1", s.Turn().Start, "here")
			return err
		}},
	} {
		need := int(journal.OfferRoom(c.kind) + journal.CancelRoom)
		t.Run(c.kind, func(t *testing.T) {
			t.Parallel()
			short := parkAt(t, "memory", held+need-1)
			pads := len(short.inbox())
			if acceptedOffer(t, c.offer(short)) {
				t.Fatalf("%s taken one record short", c.kind)
			}
			if n := len(short.inbox()); n != pads {
				t.Fatalf("inbox %d, want nothing stored", n)
			}
			e := parkAt(t, "memory", held+need)
			if !acceptedOffer(t, c.offer(e)) {
				t.Fatalf("%s refused at its room", c.kind)
			}
			e.wakeOK(e.workerB(nil))
			if n := len(e.inbox()); n != 0 {
				t.Fatalf("inbox %d, want the row consumed", n)
			}
			e.cancel("cancel1")
			e.wakeOK(e.workerB(nil))
			if s := e.foldTail(); !s.Turns[0].Ended || s.Turns[0].Reason != EndCanceled {
				t.Fatalf("turn %+v, want canceled", s.Turns[0])
			}
			settledOK(t, e)
		})
	}
}

// A fork holds the reserve of what it copied: a parked turn's close
// (Stat.Reserve); a fork of an ended turn holds none.
func TestReserveFork(t *testing.T) {
	smallSegment(t)
	e := parkAt(t, "memory", leastPark)
	head := e.stat().HeadSeq
	k := e.fork(head, "f1")
	if st, err := e.store.Stat(ctx, k); err != nil || st.Reserve != 4 {
		t.Fatalf("fork of a parked turn: reserve %d (%v), want 4", st.Reserve, err)
	}
	e.cancel("cancel1")
	e.wakeOK(e.workerB(nil))
	k2 := e.fork(e.stat().HeadSeq, "f2")
	if st, err := e.store.Stat(ctx, k2); err != nil || st.Reserve != 0 {
		t.Fatalf("fork of an ended turn: reserve %d (%v), want 0", st.Reserve, err)
	}
}

// An adopt grows the open turn by its record. With room for it the turn
// is adopted and goes on parked; with none left (a waiting row holds the
// last record beyond the reserve and the one kept for a cancel), the
// adopt record takes a cancel record's place and the turn ends
// EndModelError naming the room, its parked call `canceled`. No wake
// fails.
func TestReserveAdopt(t *testing.T) {
	smallSegment(t)
	for _, room := range []bool{true, false} {
		t.Run(strconv.FormatBool(room), func(t *testing.T) {
			t.Parallel()
			e := parkAt(t, "memory", 6) // 2 beyond the reserve: one to grow by, one kept for a cancel
			if !room {
				if _, err := e.store.Offer(ctx, e.k, journal.InboxMsg{Kind: journal.OfferCancel, DedupeKey: "pad", From: "api"}); err != nil {
					t.Fatal(err)
				}
			}
			e.wakeOK(e.deployed("v2", "b2", nil))
			s := e.foldTail()
			adopts := 0
			for _, r := range recsOf(e.read(), journal.KindTurn) {
				if r.Phase == journal.PhaseAdopt {
					adopts++
				}
			}
			if adopts != 1 || s.Turn().Stamp.Build != "b2" {
				t.Fatalf("%d adopts, stamp %+v", adopts, s.Turn().Stamp)
			}
			email := stepByName(t, s, ToolEmail)
			if room {
				if s.Turn().Ended || !email.Open() {
					t.Fatalf("turn %+v, want it adopted and parked", s.Turn())
				}
				return
			}
			r, _ := email.Settled()
			if !s.Turn().Ended || s.Turn().Reason != EndModelError || !strings.Contains(string(s.Turn().EndPayload), "room") || r.Status != journal.ToolCanceled {
				t.Fatalf("turn %+v, email %+v", s.Turn(), r)
			}
			settledOK(t, e)
		})
	}
}

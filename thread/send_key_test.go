package thread_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// A Send that carries a caller key offers its row
// under a key and mints a turn id derived from the key, so a
// retried Send names the original turn and never starts a second one.

// sendOK sends msg with opts, failing the test on an error.
func sendOK(t *testing.T, s *thread.Session, msg string, opts ...thread.SendOption) *thread.Turn {
	t.Helper()
	turn, err := s.Send(context.Background(), core.User(msg), opts...)
	if err != nil {
		t.Fatalf("Send %q: %v", msg, err)
	}
	return turn
}

// settledText waits for turn and returns its text, failing on an error.
func settledText(t *testing.T, turn *thread.Turn) string {
	t.Helper()
	res, err := wait(t, turn)
	if err != nil {
		t.Fatalf("turn %s: %v", turn.ID(), err)
	}
	return res.Text()
}

// The same key twice: one row, one turn, the same turn id, the
// model asked once; a retry after the turn ended is the same turn still.
func TestSendKeyRepeat(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		m := wefttest.Script(wefttest.Say("one"))
		s := mustCreateManual(t, ctx, st, core.New(m, core.Name("test-agent")))
		t1 := sendOK(t, s, "hi", thread.IdempotencyKey("req-1"))
		t2 := sendOK(t, s, "hi", thread.IdempotencyKey("req-1"))
		if t1.ID() != t2.ID() {
			t.Fatalf("turn ids %s and %s, want one", t1.ID(), t2.ID())
		}
		if rows, err := thread.JournalOf(st).Inbox(ctx, thread.SessionKey{ID: s.Key().ID}, 0); err != nil || len(rows) != 1 {
			t.Fatalf("inbox holds %d rows (%v), want 1", len(rows), err)
		}
		wakeOK(t, s)
		if got := settledText(t, t1); got != "one" {
			t.Errorf("first handle: %q", got)
		}
		if got := settledText(t, t2); got != "one" {
			t.Errorf("second handle: %q", got)
		}
		t3 := sendOK(t, s, "hi", thread.IdempotencyKey("req-1"))
		if t3.ID() != t1.ID() {
			t.Fatalf("a retry after the turn ended names turn %s, want %s", t3.ID(), t1.ID())
		}
		wakeOK(t, s)
		if got := settledText(t, t3); got != "one" {
			t.Errorf("retry after the end: %q", got)
		}
		if n := len(m.Requests()); n != 1 {
			t.Errorf("the model was asked %d times, want 1", n)
		}
		if n := turnEnds(s); n != 1 {
			t.Errorf("%d turn ends, want 1", n)
		}
	})
}

// The same key through two references on one storage (two processes on
// SQLite: two storage handles on one file): one turn.
func TestSendKeyAcrossSessions(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		m := wefttest.Script(wefttest.Say("one"))
		s1 := mustCreateManual(t, ctx, st, core.New(m, core.Name("test-agent")))
		s2 := st.Session(s1.Key()) // a second reference
		t1 := sendOK(t, s1, "hi", thread.IdempotencyKey("req-x"))
		t2 := sendOK(t, s2, "hi", thread.IdempotencyKey("req-x"))
		if t1.ID() != t2.ID() {
			t.Fatalf("turn ids %s and %s, want one", t1.ID(), t2.ID())
		}
		wakeOK(t, s1)
		wakeOK(t, s2)
		if got := settledText(t, t1); got != "one" {
			t.Errorf("s1: %q", got)
		}
		if got := settledText(t, t2); got != "one" {
			t.Errorf("s2: %q", got)
		}
		if n := len(m.Requests()); n != 1 {
			t.Errorf("the model was asked %d times, want 1", n)
		}
		if n := turnEnds(s2); n != 1 {
			t.Errorf("%d turn ends, want 1", n)
		}
	})
	t.Run("sqlite-two-handles", func(t *testing.T) {
		ctx := context.Background()
		path := filepath.Join(t.TempDir(), "s.db")
		stA, stB := openSQLite(t, path), openSQLite(t, path)
		m := wefttest.Script(wefttest.Say("one"))
		sA := mustCreateManual(t, ctx, stA, core.New(m, core.Name("test-agent")))
		sB := reopenManual(t, ctx, stB, sA)
		tA := sendOK(t, sA, "hi", thread.IdempotencyKey("req-y"))
		tB := sendOK(t, sB, "hi", thread.IdempotencyKey("req-y"))
		if tA.ID() != tB.ID() {
			t.Fatalf("turn ids %s and %s, want one", tA.ID(), tB.ID())
		}
		wakeOK(t, sA)
		wakeOK(t, sB)
		if settledText(t, tA) != "one" || settledText(t, tB) != "one" {
			t.Error("a handle did not settle with the one answer")
		}
		if n := len(m.Requests()); n != 1 {
			t.Errorf("the model was asked %d times, want 1", n)
		}
	})
}

// The same key after a restart: the retry in the new process
// names the turn the first process ran, and runs nothing.
func TestSendKeyAfterRestart(t *testing.T) {
	ctx := context.Background()
	run := func(t *testing.T, first, second func(t *testing.T) *thread.Storage) {
		m := wefttest.Script(wefttest.Say("one"))
		s1 := mustCreateManual(t, ctx, first(t), core.New(m, core.Name("test-agent")))
		t1 := sendOK(t, s1, "hi", thread.IdempotencyKey("req-r"))
		wakeOK(t, s1)
		if got := settledText(t, t1); got != "one" {
			t.Fatalf("first process: %q", got)
		}
		mustClose(t, ctx, s1)
		s2 := reopenManual(t, ctx, second(t), s1) // its agent's script is empty
		t2 := sendOK(t, s2, "hi", thread.IdempotencyKey("req-r"))
		if t2.ID() != t1.ID() {
			t.Fatalf("after the restart the retry names turn %s, want %s", t2.ID(), t1.ID())
		}
		wakeOK(t, s2)
		if got := settledText(t, t2); got != "one" {
			t.Errorf("after the restart: %q", got)
		}
		if n := turnEnds(s2); n != 1 {
			t.Errorf("%d turn ends, want 1", n)
		}
	}
	t.Run("memory", func(t *testing.T) {
		st := thread.Memory()
		same := func(*testing.T) *thread.Storage { return st }
		run(t, same, same)
	})
	t.Run("sqlite", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "s.db")
		var st *thread.Storage
		run(t, func(t *testing.T) *thread.Storage {
			var err error
			if st, err = thread.SQLite(path, thread.InsecureDerivedKeys()); err != nil {
				t.Fatal(err)
			}
			return st
		}, func(t *testing.T) *thread.Storage {
			if err := st.Close(); err != nil { // the first process is gone
				t.Fatal(err)
			}
			return openSQLite(t, path)
		})
	})
}

// The same key with another message is a conflict, offers
// nothing, and leaves the first turn as it was.
func TestSendKeyConflict(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		m := wefttest.Script(wefttest.Say("one"))
		s := mustCreateManual(t, ctx, st, core.New(m, core.Name("test-agent")))
		t1 := sendOK(t, s, "first", thread.IdempotencyKey("req-c"))
		_, err := s.Send(ctx, core.User("second"), thread.IdempotencyKey("req-c"))
		if !errors.Is(err, thread.ErrConflict) || !errors.Is(err, journal.ErrConflict) {
			t.Fatalf("Send with the same id and another message = %v, want ErrConflict", err)
		}
		if msg := err.Error(); !strings.HasPrefix(msg, "thread: ") {
			t.Errorf("err reads %q", msg)
		}
		if rows, err := thread.JournalOf(st).Inbox(ctx, thread.SessionKey{ID: s.Key().ID}, 0); err != nil || len(rows) != 1 {
			t.Fatalf("inbox holds %d rows (%v), want 1", len(rows), err)
		}
		wakeOK(t, s)
		if got := settledText(t, t1); got != "one" {
			t.Errorf("first turn: %q", got)
		}
		if n := len(m.Requests()); n != 1 {
			t.Errorf("the model was asked %d times, want 1", n)
		}
	})
}

// Without a key nothing changes: the same message sent twice is
// two turns, each with its own minted id.
func TestSendNoKeyTwoTurns(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		m := wefttest.Script(wefttest.Say("one"), wefttest.Say("two"))
		s := mustCreateManual(t, ctx, st, core.New(m, core.Name("test-agent")))
		t1 := sendOK(t, s, "hi")
		t2 := sendOK(t, s, "hi")
		if t1.ID() == t2.ID() {
			t.Fatalf("two Sends with no key share turn %s", t1.ID())
		}
		wakeOK(t, s)
		if a, b := settledText(t, t1), settledText(t, t2); a != "one" || b != "two" {
			t.Errorf("turns answered %q, %q", a, b)
		}
		if n := len(m.Requests()); n != 2 {
			t.Errorf("the model was asked %d times, want 2", n)
		}
	})
}

// Under Reject a retry is not busy with its own turn: once the turn has
// run and another message waits, the retry still returns the original
// turn instead of ErrBusy.
func TestSendKeyRetryUnderReject(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		m := wefttest.Script(wefttest.Say("one"), wefttest.Say("two"))
		s := mustCreateManual(t, ctx, st, core.New(m, core.Name("test-agent")))
		t1 := sendOK(t, s, "hi", thread.IdempotencyKey("req-j"), thread.BusyReject)
		wakeOK(t, s)
		if got := settledText(t, t1); got != "one" {
			t.Fatalf("first turn: %q", got)
		}
		other := sendOK(t, s, "next", thread.BusyReject)
		again := sendOK(t, s, "hi", thread.IdempotencyKey("req-j"), thread.BusyReject)
		if again.ID() != t1.ID() {
			t.Fatalf("the retry names turn %s, want %s", again.ID(), t1.ID())
		}
		if _, err := s.Send(ctx, core.User("third"), thread.BusyReject); !errors.Is(err, thread.ErrBusy) {
			t.Fatalf("a new message while one waits = %v, want ErrBusy", err)
		}
		wakeOK(t, s)
		if got := settledText(t, again); got != "one" {
			t.Errorf("retry: %q", got)
		}
		if got := settledText(t, other); got != "two" {
			t.Errorf("other: %q", got)
		}
	})
}

// A key is 1 to 128 bytes of [A-Za-z0-9._:-]
// starting with [A-Za-z0-9]; anything else is ErrBadInput and offers
// nothing.
func TestSendKeyInvalid(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
	for _, id := range []string{"", "-lead", ".", "has space", "é", "a/b", strings.Repeat("a", 128+1)} {
		if _, err := s.Send(ctx, core.User("hi"), thread.IdempotencyKey(id)); !errors.Is(err, thread.ErrBadInput) {
			t.Errorf("IdempotencyKey(%.20q) = %v, want ErrBadInput", id, err)
		}
	}
	if rows, err := thread.JournalOf(st).Inbox(ctx, thread.SessionKey{ID: s.Key().ID}, 0); err != nil || len(rows) != 0 {
		t.Fatalf("inbox holds %d rows (%v), want none", len(rows), err)
	}
	for _, id := range []string{"a", "A9._:-z", "01J9ZQ4V0M8Y4C6X3W2T1R0P9N", strings.Repeat("a", 128)} {
		if _, err := s.Send(ctx, core.User("hi "+id), thread.IdempotencyKey(id)); err != nil {
			t.Errorf("IdempotencyKey(%.20q) = %v", id, err)
		}
	}
}

// The turn id a key mints derives from the session too.
// A fork copies the origin's turns, so the same sender's same key
// in the fork is a new message there: its own turn, its own answer, never
// the origin's copied turn (J3: one id, one turn).
func TestSendKeyInForkIsNewTurn(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		m := wefttest.Script(wefttest.Say("one"), wefttest.Say("A"), wefttest.Say("two"))
		s := mustCreate(t, ctx, st, core.New(m, core.Name("test-agent")))
		t1 := sendOK(t, s, "hi", thread.IdempotencyKey("req-1"))
		if got := settledText(t, t1); got != "one" {
			t.Fatalf("origin: %q", got)
		}
		f := mustFork(t, ctx, s, mustLeaf(t, s))
		ta := sendOK(t, f, "a", thread.IdempotencyKey("req-2"))
		t2 := sendOK(t, f, "new question", thread.IdempotencyKey("req-1"))
		if t2.ID() == t1.ID() {
			t.Fatalf("the fork's key minted the origin's turn id %s", t1.ID())
		}
		again := sendOK(t, f, "new question", thread.IdempotencyKey("req-1"))
		if again.ID() != t2.ID() {
			t.Fatalf("a retry in the fork names turn %s, want %s", again.ID(), t2.ID())
		}
		if got := settledText(t, ta); got != "A" { // the Run serving the fork runs its turns
			t.Errorf("fresh id in the fork: %q", got)
		}
		if got := settledText(t, t2); got != "two" {
			t.Errorf("the fork's handle settled with %q, want \"two\"", got)
		}
		if n := turnEnds(f); n != 3 {
			t.Errorf("the fork holds %d turn ends, want 3", n)
		}
		ids := map[string]int{}
		for _, e := range records(t, f) {
			if e.Kind == journal.KindTurn && e.Phase == journal.PhaseEnd {
				var h struct {
					TurnID string `json:"turn_id"`
				}
				if err := json.Unmarshal(e.Head, &h); err != nil || h.TurnID == "" {
					t.Fatalf("turn end head %s: %v", e.Head, err)
				}
				ids[h.TurnID]++
			}
		}
		for id, n := range ids {
			if n != 1 {
				t.Errorf("turn %s ends %d times", id, n)
			}
		}
	})
}

// Under Reject the fork's reuse of an origin key is a new message,
// so the busy check applies: with another message waiting it is ErrBusy.
func TestSendKeyInForkRejectBusy(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		m := wefttest.Script(wefttest.Say("one"))
		s := mustCreateManual(t, ctx, st, core.New(m, core.Name("test-agent")))
		t1 := sendOK(t, s, "hi", thread.IdempotencyKey("req-1"))
		wakeOK(t, s)
		settledText(t, t1)
		f := mustForkManual(t, ctx, s, mustLeaf(t, s))
		sendOK(t, f, "waiting")
		if _, err := f.Send(ctx, core.User("hi"), thread.IdempotencyKey("req-1"), thread.BusyReject); !errors.Is(err, thread.ErrBusy) {
			t.Fatalf("the origin's key in a busy fork = %v, want ErrBusy", err)
		}
	})
}

// Export and Import carry no inbox: a retry of a finished key on
// the imported session finds its turn in the records, settles from it,
// and runs nothing.
func TestSendKeyRetryAfterImport(t *testing.T) {
	ctx := context.Background()
	memory := func(*testing.T) *thread.Storage { return thread.Memory() }
	sqlite := func(t *testing.T) *thread.Storage { return openSQLite(t, filepath.Join(t.TempDir(), "s.db")) }
	for _, c := range []struct {
		name     string
		src, dst func(*testing.T) *thread.Storage
	}{{"memory-to-sqlite", memory, sqlite}, {"sqlite-to-memory", sqlite, memory}, {"memory-to-memory", memory, memory}} {
		t.Run(c.name, func(t *testing.T) {
			src := c.src(t)
			m := wefttest.Script(wefttest.Say("one"), wefttest.Say("two"))
			s := mustCreate(t, ctx, src, core.New(m, core.Name("test-agent")))
			t1 := sendOK(t, s, "hi", thread.IdempotencyKey("req-1"))
			settledText(t, t1)
			k := thread.SessionKey{ID: s.Key().ID}
			var buf bytes.Buffer
			if err := journal.Export(ctx, thread.JournalOf(src), k, &buf); err != nil {
				t.Fatal(err)
			}
			x, err := journal.ReadExport(&buf)
			if err != nil {
				t.Fatal(err)
			}
			dst := c.dst(t)
			if _, err := thread.JournalOf(dst).Import(ctx, x); err != nil {
				t.Fatal(err)
			}
			s2 := mustOpenManual(t, ctx, dst, s.Key().ID, core.New(m, core.Name("test-agent")))
			t2 := sendOK(t, s2, "hi", thread.IdempotencyKey("req-1"))
			if t2.ID() != t1.ID() {
				t.Fatalf("the retry names turn %s, want %s", t2.ID(), t1.ID())
			}
			wakeOK(t, s2)
			if got := settledText(t, t2); got != "one" {
				t.Errorf("the retry settled with %q, want the original \"one\"", got)
			}
			if n := len(m.Requests()); n != 1 {
				t.Errorf("the model was asked %d times, want 1", n)
			}
			if n := turnEnds(s2); n != 1 {
				t.Errorf("%d turn ends, want 1", n)
			}
			if rows, err := thread.JournalOf(dst).Inbox(ctx, k, 0); err != nil || len(rows) != 0 {
				t.Errorf("the retry's row still waits: %d rows (%v)", len(rows), err)
			}
		})
	}
}

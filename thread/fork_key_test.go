package thread_test

import (
	"context"
	"errors"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// forkRig is session "s1", started with the options given, with two
// answered turns, served by one process; first and second are the
// leaves after each turn: two fork points.
type forkRig struct {
	ctx           context.Context
	js            journal.Store
	st            *thread.Storage
	s             *thread.Session
	def           *thread.Definition
	w             *thread.Worker
	first, second string
}

func newForkRig(t *testing.T, open openJournal, opts ...thread.StartOption) *forkRig {
	t.Helper()
	ctx := t.Context()
	clock := newFakeClock()
	js := open(t, clock.Now)
	st := over(t, js, thread.WithClock(clock))
	def, err := thread.Define("talker", core.New(wefttest.Script(wefttest.Say("one"), wefttest.Say("two"))))
	if err != nil {
		t.Fatal(err)
	}
	w, err := thread.NewWorker(st, def)
	if err != nil {
		t.Fatal(err)
	}
	threadtest.RunWorker(t, w)
	s := st.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(ctx, def, opts...); err != nil {
		t.Fatal(err)
	}
	leaf := func(msg string) string {
		turn, err := s.Send(ctx, core.User(msg))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := turn.Wait(ctx); err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, w)
		stat, err := s.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return stat.Leaf
	}
	r := &forkRig{ctx: ctx, js: js, st: st, s: s, def: def, w: w}
	r.first, r.second = leaf("hello"), leaf("again")
	return r
}

// forksOf lists the sessions forked from s.
func forksOf(t *testing.T, ctx context.Context, st *thread.Storage, s *thread.Session) []string {
	t.Helper()
	var out []string
	for info, err := range st.Sessions(ctx, thread.SessionQuery{}) {
		if err != nil {
			t.Fatal(err)
		}
		if info.ForkOf.ID == s.Key().ID {
			out = append(out, info.Key.ID)
		}
	}
	return out
}

// With an IdempotencyKey the fork's id comes from the origin and the
// key: a retry, from this process or another, returns the same fork and
// copies nothing again; the same key at another fork point is
// ErrConflict. Without a key every Fork is a new fork.
func TestForkIdempotencyKey(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newForkRig(t, open)
		f, err := r.s.Fork(r.ctx, r.first, thread.IdempotencyKey("try-1"))
		if err != nil {
			t.Fatalf("Fork: %v", err)
		}
		head := mustStatus(t, f).Head
		again, err := over(t, r.js, thread.ExternalWorkers()).Session(r.s.Key()).Fork(r.ctx, r.first, thread.IdempotencyKey("try-1"))
		if err != nil {
			t.Fatalf("retried Fork: %v", err)
		}
		if again.Key() != f.Key() {
			t.Fatalf("retry forked %v, want %v", again.Key(), f.Key())
		}
		if got := mustStatus(t, f).Head; got != head {
			t.Fatalf("the fork's head moved from %d to %d: the retry copied again", head, got)
		}
		if _, err := r.s.Fork(r.ctx, r.second, thread.IdempotencyKey("try-1")); !errors.Is(err, thread.ErrConflict) {
			t.Fatalf("same key, another fork point: %v, want ErrConflict", err)
		}
		if got := forksOf(t, r.ctx, r.st, r.s); len(got) != 1 {
			t.Fatalf("forks = %v, want one", got)
		}
		other, err := r.s.Fork(r.ctx, r.first, thread.IdempotencyKey("try-2"))
		if err != nil || other.Key() == f.Key() {
			t.Fatalf("another key: %v, %v; want a fork of its own", other, err)
		}
		a, err := r.s.Fork(r.ctx, r.first)
		if err != nil {
			t.Fatal(err)
		}
		b, err := r.s.Fork(r.ctx, r.first)
		if err != nil || a.Key() == b.Key() {
			t.Fatalf("two Forks without a key: %v and %v, %v; want two forks", a.Key(), b, err)
		}
		if _, err := r.s.Fork(r.ctx, r.first, thread.IdempotencyKey("no spaces")); !errors.Is(err, thread.ErrBadInput) {
			t.Fatalf("a bad key: %v, want ErrBadInput", err)
		}
	})
}

// importCrash is a process whose Import lands and whose reply is lost.
type importCrash struct{ journal.Store }

func (c importCrash) Import(ctx context.Context, x journal.Exported) (journal.Header, error) {
	if _, err := c.Store.Import(ctx, x); err != nil {
		return journal.Header{}, err
	}
	return journal.Header{}, errCrashed
}

// A keyed Fork whose reply was lost after the fork was stored is
// completed by a retry: the same fork, nothing copied twice.
func TestForkRetryAfterLostReply(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newForkRig(t, open)
		lost := over(t, importCrash{r.js}, thread.ExternalWorkers())
		if _, err := lost.Session(r.s.Key()).Fork(r.ctx, r.first, thread.IdempotencyKey("try-1")); !errors.Is(err, errCrashed) {
			t.Fatalf("the lost Fork: %v, want the crash", err)
		}
		f, err := r.s.Fork(r.ctx, r.first, thread.IdempotencyKey("try-1"))
		if err != nil {
			t.Fatalf("retried Fork: %v", err)
		}
		if got := forksOf(t, r.ctx, r.st, r.s); len(got) != 1 || got[0] != f.Key().ID {
			t.Fatalf("forks = %v, want %v alone", got, f.Key().ID)
		}
		if got := contextTexts(f); !equalStrings(got, []string{"hello", "one"}) {
			t.Fatalf("fork context = %v", got)
		}
	})
}

// mustStatus reads s's Status, or fails the test.
func mustStatus(t *testing.T, s *thread.Session) thread.Status {
	t.Helper()
	st, err := s.Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return st
}

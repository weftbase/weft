package thread_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// Watch yields every record after the given seq once, in seq order, then
// the records later appends land, and ends with ErrNotFound when the
// session is deleted under it.
func TestWatch(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("one"), wefttest.Say("two")), core.Name("test-agent")))
		turn, err := s.Send(ctx, core.User("first"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wait(t, turn); err != nil {
			t.Fatal(err)
		}
		wctx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		seq := s.Watch(wctx)
		var got []thread.Entry
		ends, sent, deleted := 0, false, false
		var end error
		for e, err := range seq {
			if err != nil {
				end = err
				break
			}
			if n := len(got); e.Seq != uint64(n+1) {
				t.Fatalf("entry %d has seq %d, want %d", n, e.Seq, n+1)
			}
			got = append(got, e)
			if e.Kind != journal.KindTurn || e.Phase != journal.PhaseEnd {
				continue
			}
			ends++
			switch {
			case ends == 1 && !sent:
				// The first turn's end: append more while watching.
				sent = true
				next, err := s.Send(ctx, core.User("second"))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := wait(t, next); err != nil {
					t.Fatal(err)
				}
			case ends == 2 && !deleted:
				deleted = true
				mustClose(t, ctx, s)
				if err := st.Session(thread.SessionKey{ID: s.Key().ID}).Delete(ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
		if !deleted || !errors.Is(end, thread.ErrNotFound) {
			t.Fatalf("watch ended with %v after %d entries (%d turn ends), want ErrNotFound after the delete", end, len(got), ends)
		}
	})
}

// Watch of a session the storage does not hold yields ErrNotFound alone,
// before any entry, and a watch whose context ends yields its error
// alone.
func TestWatchMissingAndCancel(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	gone := mustCreate(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
	mustClose(t, ctx, gone)
	if err := st.Session(thread.SessionKey{ID: gone.Key().ID}).Delete(ctx); err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, err := range gone.Watch(ctx) {
		if n++; !errors.Is(err, thread.ErrNotFound) {
			t.Fatalf("Watch of a missing session yielded %v, want ErrNotFound", err)
		}
	}
	if n != 1 {
		t.Fatalf("Watch of a missing session yielded %d elements, want ErrNotFound alone", n)
	}
	s := mustCreate(t, ctx, st, core.New(wefttest.Script(), core.Name("watched")))
	cctx, cancel := context.WithCancel(ctx)
	seq := s.Watch(cctx)
	cancel()
	n = 0
	for _, err := range seq {
		if n++; !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled watch yielded %v, want context.Canceled", err)
		}
	}
	if n != 1 {
		t.Fatalf("canceled watch yielded %d elements, want its ctx's error alone", n)
	}
}

// Watch ends with ErrNotFound when the session it tails is
// deleted and created again between two reads, instead of tailing the
// new session from the old one's seq.
func TestWatchEndsOnRecreate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st := thread.Memory()
	s1 := mustCreateAt(t, ctx, st, thread.SessionKey{ID: "w"}, core.New(wefttest.Script(wefttest.Say("a1"), wefttest.Say("a2")), core.Name("test-agent")))
	talk(t, s1, "one", "two")
	n1 := len(mustEntries(t, s1))
	k := thread.SessionKey{ID: "w"}
	seq := s1.Watch(ctx)
	got := 0
	for _, err := range seq {
		if err != nil {
			if !errors.Is(err, thread.ErrNotFound) {
				t.Errorf("watch ended with %v, want ErrNotFound", err)
			}
			if got != n1 {
				t.Errorf("watch yielded %d entries, want the old session's %d", got, n1)
			}
			return
		}
		got++
		if got == n1 {
			_ = closeSession(ctx, s1)
			if err := st.Session(k).Delete(ctx); err != nil {
				t.Fatal(err)
			}
			s2 := mustCreateAt(t, ctx, st, thread.SessionKey{ID: "w"}, core.New(wefttest.Script(wefttest.Say("b1"), wefttest.Say("b2")), core.Name("recreated")))
			talk(t, s2, "new one", "new two")
		}
	}
	t.Errorf("watch ended without an error (ctx %v) after %d entries", ctx.Err(), got)
}

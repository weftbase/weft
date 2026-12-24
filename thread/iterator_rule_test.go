package thread_test

import (
	"context"
	"errors"
	"iter"
	"sync"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// ending ranges seq to its end and returns the values it yielded and
// the error of its last element; it fails the test when an element
// other than the last carries an error.
func ending[V any](t *testing.T, seq iter.Seq2[V, error]) ([]V, error) {
	t.Helper()
	var (
		vs  []V
		end error
	)
	for v, err := range seq {
		if end != nil {
			t.Fatalf("an element follows the error %v", end)
		}
		if err != nil {
			end = err
			continue
		}
		vs = append(vs, v)
	}
	return vs, end
}

// Every iterator of the package ends without an error only at its
// natural end or when the caller breaks; a ctx that ends is one last
// element carrying ctx's error. Each is re-rangeable: ranging the same
// value again starts a new read with the same options.
func TestIteratorRule(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("one"), wefttest.Say("two")), core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("first"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, turn); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	head := mustEntries(t, s)[len(mustEntries(t, s))-1].Seq

	t.Run("Sessions", func(t *testing.T) {
		for range 2 {
			seq := st.Sessions(ctx, thread.SessionQuery{})
			for i := range 2 {
				infos, err := ending(t, seq)
				if err != nil || len(infos) != 1 || infos[0].Key.ID != s.Key().ID {
					t.Fatalf("range %d: %d sessions, %v; want the one, no error", i, len(infos), err)
				}
			}
		}
		done, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := ending(t, st.Sessions(done, thread.SessionQuery{})); !errors.Is(err, context.Canceled) {
			t.Fatalf("Sessions on an ended ctx = %v, want context.Canceled", err)
		}
	})
	t.Run("Events", func(t *testing.T) {
		seq := turn.Events(ctx)
		for i := range 2 {
			evs, err := ending(t, seq)
			if err != nil || len(evs) == 0 {
				t.Fatalf("range %d: %d events, %v; want the turn's, no error", i, len(evs), err)
			}
		}
	})
	t.Run("Watch", func(t *testing.T) {
		for i := range 2 {
			wctx, cancel := context.WithCancel(ctx)
			thread.SetTestHookWaiting(s, cancel)
			seq := s.Watch(wctx)
			es, err := ending(t, seq)
			thread.SetTestHookWaiting(s, nil)
			if !errors.Is(err, context.Canceled) || len(es) == 0 || es[len(es)-1].Seq != head {
				t.Fatalf("range %d: %d entries, ended with %v; want every entry, then context.Canceled", i, len(es), err)
			}
			if es, err := ending(t, seq); !errors.Is(err, context.Canceled) || len(es) != 0 {
				t.Fatalf("range %d again on its ended ctx: %d entries, %v; want context.Canceled alone", i, len(es), err)
			}
		}
		n := 0
		for _, err := range s.Watch(ctx) {
			n++
			if err != nil {
				t.Fatal(err)
			}
			break
		}
		if n != 1 {
			t.Fatalf("a broken Watch yielded %d elements", n)
		}
	})
}

// A follower whose ctx has ended when its Storage closes under it
// reports ctx's error, whichever it sees first: Wait, Events and Watch
// alike.
func TestFollowersReportContextBeforeClose(t *testing.T) {
	ctx := context.Background()
	verbs := map[string]func(ctx context.Context, s *thread.Session, turn *thread.Turn) error{
		"Wait": func(ctx context.Context, _ *thread.Session, turn *thread.Turn) error {
			_, err := turn.Wait(ctx)
			return err
		},
		"Events": func(ctx context.Context, _ *thread.Session, turn *thread.Turn) error {
			_, err := ending(t, turn.Events(ctx))
			return err
		},
		"Watch": func(ctx context.Context, s *thread.Session, _ *thread.Turn) error {
			_, err := ending(t, s.Watch(ctx))
			return err
		},
	}
	for name, verb := range verbs {
		t.Run(name, func(t *testing.T) {
			for i := range 20 {
				st := thread.Memory()
				s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
				turn, err := s.Send(ctx, core.User("held"))
				if err != nil {
					t.Fatal(err)
				}
				vctx, cancel := context.WithCancel(ctx)
				var once sync.Once
				thread.SetTestHookWaiting(s, func() {
					once.Do(func() {
						cancel()
						_ = st.Close()
					})
				})
				err = verb(vctx, s, turn)
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("try %d: %s with its ctx ended and its Storage closed = %v, want context.Canceled", i, name, err)
				}
				if errors.Is(err, thread.ErrClosed) {
					t.Fatalf("try %d: %s = %v: ctx's error alone, not ErrClosed", i, name, err)
				}
			}
		})
	}
}

package thread_test

import (
	"context"
	"errors"
	"iter"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/thread"
)

// A Session is a reference: it never goes stale. A session deleted and
// started again under its key from another definition is the one the
// same reference reaches next: Info and the header read the new life,
// a Send lands in it, and the old life's records are gone. A Watch
// started on the old life ends with ErrNotFound instead of yielding a
// record of the new one.
func TestReferenceNeverGoesStale(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		k := thread.SessionKey{ID: "same"}
		alpha := mustDefineAs(t, "alpha", core.New(wefttest.Script(wefttest.Say("a1")), core.Name("alpha")))
		s := st.Session(k)
		if created, err := s.Start(ctx, alpha, thread.Title("first life")); err != nil || !created {
			t.Fatalf("Start alpha = %v, %v", created, err)
		}
		mustWorker(t, st, alpha) // the process wakes by hand: its Worker is built first
		if _, err := s.Send(ctx, core.User("one")); err != nil {
			t.Fatal(err)
		}
		if err := workerWake(ctx, st, k, alpha); err != nil {
			t.Fatal(err)
		}
		next, stop := iter.Pull2(s.Watch(ctx))
		defer stop()
		if _, err, ok := next(); err != nil || !ok {
			t.Fatalf("the first life's first entry: %v, %v", err, ok)
		}

		if err := st.Session(k).Delete(ctx); err != nil {
			t.Fatal(err)
		}
		beta := mustDefineAs(t, "beta", core.New(wefttest.Script(wefttest.Say("b1")), core.Name("beta")))
		if created, err := st.Session(k).Start(ctx, beta); err != nil || !created {
			t.Fatalf("Start beta after the delete = %v, %v", created, err)
		}

		in, err := s.Info(ctx)
		if err != nil || in.Definition != "beta" || in.Title != "" {
			t.Fatalf("Info through the old reference = %+v, %v; want the new life's", in, err)
		}
		if got := engine.HeaderAgent(headerOf(t, s)); got != "beta" {
			t.Fatalf("header agent = %q, want beta", got)
		}
		if es := mustEntries(t, s); len(es) != 0 {
			t.Fatalf("the new life shows %d entries of the old one", len(es))
		}
		for {
			_, err, ok := next()
			if !ok {
				t.Fatal("the old life's Watch ended without an error")
			}
			if err != nil {
				if !errors.Is(err, thread.ErrNotFound) {
					t.Fatalf("the old life's Watch ended with %v, want ErrNotFound", err)
				}
				break
			}
		}
		turn, err := s.Send(ctx, core.User("two"))
		if err != nil {
			t.Fatal(err)
		}
		if err := workerWake(ctx, st, k, beta); err != nil {
			t.Fatal(err)
		}
		if res, err := wait(t, turn); err != nil || res.Text() != "b1" {
			t.Fatalf("the new life's turn = %v, %v; want beta's answer", res, err)
		}
	})
}

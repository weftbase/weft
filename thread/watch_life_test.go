package thread_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// A watcher follows one life of a session: deleted and imported again
// from an older export between two reads (the same Gen, another life),
// the session is not the one watched, and the watch ends with
// ErrNotFound instead of yielding the new life's records after the old
// one's.
func TestWatchEndsWhenAnImportReplacesTheSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	js := memstore.New(time.Now)
	a, b := over(t, js), over(t, js)
	agent := func(says ...string) *core.Agent {
		var steps []wefttest.Step
		for _, s := range says {
			steps = append(steps, wefttest.Say(s))
		}
		return core.New(wefttest.Script(steps...), core.Name("test-agent"))
	}
	s := mustCreateAt(t, ctx, a, thread.SessionKey{ID: "w"}, agent("a1", "a2", "a3"))
	k := thread.SessionKey{ID: "w"}
	talk(t, s, "one")
	var export bytes.Buffer
	if err := a.Session(k).Export(ctx, &export); err != nil {
		t.Fatal(err)
	}
	talk(t, s, "two", "three")
	n1 := len(mustEntries(t, s))

	seq := reopenManual(t, ctx, b, s).Watch(ctx)
	got := 0
	for _, err := range seq {
		if err != nil {
			if !errors.Is(err, thread.ErrNotFound) {
				t.Errorf("watch ended with %v, want ErrNotFound", err)
			}
			if got != n1 {
				t.Errorf("watch yielded %d entries, want the first life's %d", got, n1)
			}
			return
		}
		if got++; got > n1 {
			t.Fatalf("watch yielded entry %d of the session's next life after the %d of the one watched", got, n1)
		}
		if got == n1 {
			_ = closeSession(ctx, s)
			if err := a.Session(k).Delete(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := a.Import(ctx, bytes.NewReader(export.Bytes())); err != nil {
				t.Fatal(err)
			}
			again := mustOpen(t, ctx, a, "w", agent("b1", "b2", "b3"))
			talk(t, again, "new one", "new two", "new three")
		}
	}
	t.Errorf("watch ended without an error (ctx %v) after %d entries", ctx.Err(), got)
}

// A watch of an erased session yields what the session holds and ends
// with ErrErased, whether the session was erased before the watch began
// or while it ran.
func TestWatchEndsOnAnErasedSession(t *testing.T) {
	for _, when := range []string{"before", "while"} {
		t.Run(when, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			st := thread.Memory()
			s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("a1")), core.Name("test-agent")))
			talk(t, s, "one")
			k := thread.SessionKey{ID: s.Key().ID}
			n := len(mustEntries(t, s))
			if when == "before" {
				if err := st.Session(k).Erase(ctx, "op1"); err != nil {
					t.Fatal(err)
				}
			}
			got := 0
			for _, err := range s.Watch(ctx) {
				if err != nil {
					if !errors.Is(err, thread.ErrErased) {
						t.Errorf("watch ended with %v, want ErrErased", err)
					}
					if got != n+1 {
						t.Errorf("watch yielded %d entries, want the %d records and the erasure", got, n)
					}
					return
				}
				got++
				if got == n && when == "while" {
					if err := st.Session(k).Erase(ctx, "op1"); err != nil {
						t.Fatal(err)
					}
				}
			}
			t.Errorf("watch of an erased session ended without an error (ctx %v) after %d entries", ctx.Err(), got)
		})
	}
}

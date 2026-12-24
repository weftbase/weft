package thread

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/weftbase/weft/journal"
)

func headOf(ns, id, parent string) journal.Header {
	h := journal.Header{Namespace: ns, ID: id}
	if parent != "" {
		h.Lineage = &journal.Lineage{ParentSession: parent}
	}
	return h
}

func isOver(ctx context.Context) bool {
	w := ctx.Value(runKey{}).(*run)
	select {
	case <-w.ended:
		return true
	default:
		return false
	}
}

// A run is over when the last thing of it is, once, whatever is called
// twice; what starts after that counts nowhere.
func TestRunIsOverOnce(t *testing.T) {
	var r running
	ctx, done := r.start(t.Context(), headOf("", "s", ""), nil)
	w := ctx.Value(runKey{}).(*run)
	left := w.more()
	done()
	done()
	if isOver(ctx) || len(r.runs) != 1 {
		t.Fatal("over while a goroutine of it runs")
	}
	left()
	if !isOver(ctx) || len(r.runs) != 0 || ctx.Err() == nil {
		t.Fatalf("over %v, %d registered, context %v; want over, none and ended", isOver(ctx), len(r.runs), ctx.Err())
	}
	left()
	for range 2 {
		late := w.more()
		if w.n != 0 {
			t.Fatal("work of a run that is over was counted")
		}
		late()
		late()
	}
}

// Erase and Delete end the work on the session and its children in its
// namespace, but for what they are called from, however deep.
func TestEndPicksTheWork(t *testing.T) {
	var r running
	start := func(ctx context.Context, h journal.Header) context.Context {
		ctx, done := r.start(ctx, h, nil)
		t.Cleanup(done)
		return ctx
	}
	bg := t.Context()
	s, kid := start(bg, headOf("a", "s", "")), start(bg, headOf("a", "k", "s"))
	others := []context.Context{start(bg, headOf("b", "s", "")), start(bg, headOf("b", "k", "s")), start(bg, headOf("a", "o", "")), start(bg, headOf("a", "ok", "o"))}
	outer := start(bg, headOf("a", "s", ""))
	inner := start(start(outer, headOf("a", "x", "")), headOf("a", "y", ""))
	cause := errors.New("gone")
	e := r.end(inner, SessionKey{Namespace: "a", ID: "s"}, cause)
	if context.Cause(s) != cause || context.Cause(kid) != cause {
		t.Errorf("the session's work ended with %v, its child's with %v", context.Cause(s), context.Cause(kid))
	}
	for i, ctx := range others {
		if ctx.Err() != nil {
			t.Errorf("work %d of another session was canceled", i)
		}
	}
	if len(e.runs) != 2 || len(e.own) != 1 || outer.Err() != nil {
		t.Fatalf("%d to wait for, %d of the call's own, which says %v; want 2, 1, running", len(e.runs), len(e.own), outer.Err())
	}
	e.self()
	if context.Cause(outer) != cause {
		t.Errorf("the call's own work ended with %v", context.Cause(outer))
	}
}

// The wait ends after 10 seconds, or with ctx, which the error then says;
// work that has ended is waited for under no ctx.
func TestEndWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var r running
		k := SessionKey{ID: "s"}
		_, done := r.start(t.Context(), headOf("", "s", ""), nil)
		e := r.end(t.Context(), k, errErasedRun)
		began := time.Now()
		if err := e.wait(t.Context()); !errors.Is(err, ErrStillRunning) || errors.Is(err, context.DeadlineExceeded) || time.Since(began) != 10*time.Second {
			t.Errorf("after %v: %v, want ErrStillRunning after 10s", time.Since(began), err)
		}
		short, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := e.wait(short); !errors.Is(err, ErrStillRunning) || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("under a ctx of 1s: %v, want ErrStillRunning and its error", err)
		}
		done()
		for range 100 { // a select alone picks at random
			if err := e.wait(short); err != nil {
				t.Fatalf("once it ended: %v", err)
			}
		}
	})
}

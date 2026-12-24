package engine_test

import (
	"bytes"
	"slices"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
)

// What Inbox.Queue returns is the caller's: changing a queued input's
// bytes changes nothing a later read of the session shows.
func TestQueueCopiesInput(t *testing.T) {
	e := newEnvOn(t, "memory")
	parkB(t, e, nil)
	e.offer("q1", "second")
	e.wake(e.workerB(nil))
	in := Inbox{Store: e.store}
	q, err := in.Queue(ctx, e.k)
	if err != nil || len(q) != 1 || len(q[0].Input) == 0 {
		t.Fatalf("queue %+v, %v", q, err)
	}
	want := slices.Clone(q[0].Input)
	for i := range q[0].Input {
		q[0].Input[i] = 'X'
	}
	again, err := in.Queue(ctx, e.k)
	if err != nil || len(again) != 1 || !bytes.Equal(again[0].Input, want) {
		t.Fatalf("queue after the caller changed its copy: %q, %v; want %q", again[0].Input, err, want)
	}
}

// Close drops every entry and stops the idle sweep at once; the Views
// still serves reads, from the store, and caches nothing again.
func TestViewsClose(t *testing.T) {
	st, k1 := storeFixed(t, "memory", "a", "a1", endedB())
	k2 := importFixed(t, st, "a2", threeIntents())
	clk := NewManualClock(pt0)
	ts := &fakeTimers{clk: clk}
	v := NewViews(st)
	v.SetClock(clk.Now, ts.after)
	for _, k := range []journal.SessionKey{k1, k2} {
		if _, err := serve(v, k); err != nil {
			t.Fatal(err)
		}
	}
	if v.Len() != 2 || ts.armed() != 1 {
		t.Fatalf("before Close: %d entries, %d sweeps armed; want 2, 1", v.Len(), ts.armed())
	}
	v.Close()
	if v.Len() != 0 || ts.armed() != 0 {
		t.Fatalf("after Close: %d entries, %d sweeps armed; want none", v.Len(), ts.armed())
	}
	if _, err := serve(v, k1); err != nil {
		t.Fatalf("a read after Close: %v", err)
	}
	if v.Len() != 0 || ts.armed() != 0 {
		t.Fatalf("a read after Close cached: %d entries, %d sweeps armed", v.Len(), ts.armed())
	}
	v.Close()
}

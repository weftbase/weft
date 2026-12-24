package thread

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// timerClock is a clock that stands still and counts the timers armed
// on it and not stopped.
type timerClock struct {
	mu   sync.Mutex
	now  time.Time
	live int
}

func (c *timerClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *timerClock) TimerAt(time.Time) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.live++
	return &countedTimer{c: c, ch: make(chan time.Time)}
}

func (c *timerClock) armed() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.live
}

type countedTimer struct {
	c       *timerClock
	ch      chan time.Time
	stopped bool
}

func (t *countedTimer) C() <-chan time.Time { return t.ch }

func (t *countedTimer) Stop() bool {
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	if t.stopped {
		return false
	}
	t.stopped = true
	t.c.live--
	return true
}

// Closing the Storage drops every fold the cache holds and stops its
// idle sweep. Close is idempotent, and every later call that reaches the
// store fails with ErrClosed.
func TestStorageCloseReleasesItsViews(t *testing.T) {
	ctx := context.Background()
	clk := &timerClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	st, rc := countedStorage(t, WithClock(clk))
	agent := core.New(wefttest.Script(), core.Name("test-agent"))
	a, def := startTest(t, st, agent)
	b, _ := startTest(t, st, agent)
	_, _ = a.Usage(context.Background())
	_, _ = b.Usage(context.Background())
	if !cached(a, rc) || !cached(b, rc) {
		t.Fatal("after two reads the cache does not hold both folds")
	}
	if n := clk.armed(); n != 1 {
		t.Fatalf("%d idle sweeps armed on the Storage's clock, want 1", n)
	}
	worker, err := NewWorker(st, def)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if n := clk.armed(); n != 0 {
		t.Fatalf("a closed Storage left %d idle sweeps armed", n)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("a second Close: %v, want nil", err)
	}

	k := journal.SessionKey{ID: b.Key().ID}
	calls := map[string]error{}
	_, calls["Session.Start"] = st.Session(SessionKey{ID: "new"}).Start(ctx, def)
	_, calls["Session.Start attach"] = b.Start(ctx, def)
	for _, err := range st.Sessions(ctx, SessionQuery{}) {
		calls["Sessions"] = err
	}
	calls["read"] = st.views.View(ctx, k, func(*engine.View) error { return nil })
	calls["Delete"] = st.Session(k).Delete(ctx)
	calls["Erase"] = st.Session(k).Erase(ctx, "op-1")
	calls["Export"] = st.Session(k).Export(ctx, io.Discard)
	_, calls["Import"] = st.Import(ctx, strings.NewReader(""))
	for _, err := range b.Watch(ctx) {
		calls["Session.Watch"] = err
	}
	_, calls["Worker.Wake"] = worker.Wake(ctx, k)
	_, calls["Worker.Due"] = worker.Due(ctx)
	calls["Worker.Run"] = worker.Run(ctx)
	_, calls["NewWorker"] = NewWorker(st, def)
	_, calls["Session.Send"] = b.Send(ctx, core.User("hi"))
	_, calls["Session.Fork"] = b.Fork(ctx, "x")
	_, calls["Session.Info"] = b.Info(ctx)
	for name, err := range calls {
		if !errors.Is(err, ErrClosed) {
			t.Errorf("%s on a closed Storage: %v, want ErrClosed", name, err)
		}
	}
}

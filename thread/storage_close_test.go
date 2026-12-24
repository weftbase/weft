package thread_test

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/journal/sqlitestore"
	"github.com/weftbase/weft/thread"
)

// closeWorld is a Storage over a store the test reads behind it, on
// memory and on SQLite: count reads the session's records from the
// store itself, so it sees what was written after the Storage closed.
type closeWorld struct {
	st    *thread.Storage
	count func(t *testing.T, k journal.SessionKey) int
}

func eachCloseWorld(t *testing.T, test func(t *testing.T, w closeWorld)) {
	t.Helper()
	t.Run("memory", func(t *testing.T) {
		js := memstore.New(time.Now)
		test(t, closeWorld{st: over(t, js), count: func(t *testing.T, k journal.SessionKey) int {
			t.Helper()
			recs, err := js.Read(context.Background(), k, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			return len(recs)
		}})
	})
	t.Run("sqlite", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "s.db")
		test(t, closeWorld{st: openSQLite(t, path), count: func(t *testing.T, k journal.SessionKey) int {
			t.Helper()
			js, err := sqlitestore.Open(path, time.Now)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = js.Close() }()
			recs, err := js.Read(context.Background(), k, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			return len(recs)
		}})
	})
}

// A Storage closed while a wake runs a tool writes nothing more: the
// handler finishes, its result is not written, and the turn's handle
// settles at once with ErrClosed. Child of a closed Storage is
// ErrClosed too.
func TestClosedStorageRunsNothing(t *testing.T) {
	eachCloseWorld(t, func(t *testing.T, w closeWorld) {
		ctx := context.Background()
		tool, started, release := slowTool()
		agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "research"}), wefttest.Say("done")), tool, core.Name("test-agent"))
		s, err := startNewAuto(t, ctx, w.st, agent)
		if err != nil {
			t.Fatal(err)
		}
		turn, err := s.Send(ctx, core.User("go"))
		if err != nil {
			t.Fatal(err)
		}
		<-started
		k := journal.SessionKey{ID: s.Key().ID}
		if err := w.st.Close(); err != nil {
			t.Fatal(err)
		}
		at := w.count(t, k)
		close(release)
		wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if _, err := runOf(turn.Wait(wctx)); !errors.Is(err, thread.ErrClosed) {
			t.Fatalf("Wait after the Storage closed = %v, want ErrClosed", err)
		}
		if _, err := openChild(ctx, s, "s_any"); !errors.Is(err, thread.ErrClosed) {
			t.Fatalf("Child after the Storage closed = %v, want ErrClosed", err)
		}
		_ = closeSession(ctx, s) // the process is done
		if got := w.count(t, k); got != at {
			t.Fatalf("%d records written after Close returned", got-at)
		}
	})
}

// Sends racing Close each either complete or fail with ErrClosed: never
// with the store's own error.
func TestSendsRacingCloseFailWithErrClosed(t *testing.T) {
	ctx := context.Background()
	for range 30 {
		st := openSQLite(t, filepath.Join(t.TempDir(), "s.db"))
		s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
		var wg sync.WaitGroup
		errs := make(chan error, 8)
		for range 8 {
			wg.Go(func() {
				_, err := s.Send(ctx, core.User("hi"))
				errs <- err
			})
		}
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil && !errors.Is(err, thread.ErrClosed) {
				t.Fatalf("a Send racing Close = %v, want nil or ErrClosed", err)
			}
		}
	}
}

// The turn a Close cut off is held open by the session: a Storage
// opened on the same store again resumes it once the lease has lapsed.
func TestTurnCutOffByCloseResumes(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	js := memstore.New(clk.Now)
	tool, started, release := slowTool()
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "research"}), wefttest.Say("done")), tool, core.Name("test-agent"))
	st := over(t, js, thread.WithClock(clk))
	s, err := startNewAuto(t, ctx, st, agent)
	if err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	<-started
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	close(release)
	if _, err := waitRun(turn); !errors.Is(err, thread.ErrClosed) {
		t.Fatalf("Wait = %v, want ErrClosed", err)
	}
	_ = closeSession(ctx, s)
	clk.Advance(time.Hour) // the cut-off wake's lease lapses
	again, err := attach(ctx, over(t, js, thread.WithClock(clk)), s.Key().ID, agent)
	if err != nil {
		t.Fatal(err)
	}
	resumed, err := continueTurn(ctx, again)
	if err != nil || resumed == nil || resumed.ID() != turn.ID() {
		t.Fatalf("Continue = %v, %v; want the cut-off turn %s", resumed, err, turn.ID())
	}
	if err := wakeOnce(ctx, again); err != nil {
		t.Fatal(err)
	}
	res, err := waitRun(resumed)
	if err != nil || res.Text() != "done" {
		t.Fatalf("the resumed turn = %v, %v; want done", res, err)
	}
}

// A wake cut off by an intended Close is not a failure to warn about:
// the Run logs no WARN for it, and the error it ends with names
// ErrClosed once.
func TestCloseCutsOffAWakeWithoutAWarning(t *testing.T) {
	ctx := context.Background()
	var logs syncBuffer
	tool, started, release := slowTool()
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "research"}), wefttest.Say("done")), tool,
		core.Name("test-agent"), core.Logger(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))))
	st := over(t, memstore.New(time.Now))
	s, err := startNewAuto(t, ctx, st, agent)
	if err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	<-started
	before := logs.String()
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	close(release)
	wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if _, err := runOf(turn.Wait(wctx)); !errors.Is(err, thread.ErrClosed) {
		t.Fatalf("Wait = %v, want ErrClosed", err)
	}
	_ = closeSession(ctx, s) // the process is done
	got := strings.TrimPrefix(logs.String(), before)
	if strings.Contains(got, "level=WARN") {
		t.Errorf("Close of the Storage logged a warning:\n%s", got)
	}
	if strings.Count(got, "the Storage is closed") > 1 {
		t.Errorf("the cut-off wake's error names ErrClosed twice:\n%s", got)
	}
}

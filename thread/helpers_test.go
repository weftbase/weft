package thread_test

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/journal/sqlitestore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// newFakeClock is a clock that moves only when the test moves it, for
// a Storage (WithClock).
func newFakeClock() *threadtest.Clock {
	return threadtest.NewClock(time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC))
}

// eachBackend runs test once per format-8 store: memory and SQLite.
func eachBackend(t *testing.T, test func(t *testing.T, st *thread.Storage)) {
	t.Helper()
	for _, b := range []struct {
		name string
		open func(t *testing.T) *thread.Storage
	}{
		{"memory", func(t *testing.T) *thread.Storage { return thread.Memory() }},
		{"sqlite", func(t *testing.T) *thread.Storage { return openSQLite(t, filepath.Join(t.TempDir(), "s.db")) }},
	} {
		t.Run(b.name, func(t *testing.T) { test(t, b.open(t)) })
	}
}

// openJournal opens a format-8 store on clock now, closed at the test's
// end.
type openJournal func(t *testing.T, now func() time.Time) journal.Store

// eachJournal runs test once per format-8 store, memory and SQLite, with
// the store's opener: the processes of one test share the store it
// returns, each over a Storage of its own.
func eachJournal(t *testing.T, test func(t *testing.T, open openJournal)) {
	t.Helper()
	t.Run("memory", func(t *testing.T) {
		test(t, func(_ *testing.T, now func() time.Time) journal.Store { return memstore.New(now) })
	})
	t.Run("sqlite", func(t *testing.T) {
		test(t, func(t *testing.T, now func() time.Time) journal.Store {
			js, err := sqlitestore.Open(filepath.Join(t.TempDir(), "s.db"), now)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = js.Close() })
			return js
		})
	})
}

// eachShared runs test once per format-8 store, memory and SQLite, with
// open: each call returns a Storage of its own over the test's one store,
// with opts, as another process opens it (memory: over one memstore).
func eachShared(t *testing.T, test func(t *testing.T, open func(opts ...thread.StorageOption) *thread.Storage)) {
	t.Helper()
	t.Run("memory", func(t *testing.T) {
		js := memstore.New(time.Now)
		test(t, func(opts ...thread.StorageOption) *thread.Storage { return over(t, js, opts...) })
	})
	t.Run("sqlite", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "s.db")
		test(t, func(opts ...thread.StorageOption) *thread.Storage { return openSQLite(t, path, opts...) })
	})
}

// openSQLite opens a SQLite storage closed at the test's end.
func openSQLite(t *testing.T, path string, opts ...thread.StorageOption) *thread.Storage {
	t.Helper()
	st, err := thread.SQLite(path, append([]thread.StorageOption{thread.InsecureDerivedKeys()}, opts...)...)
	if err != nil {
		t.Fatalf("SQLite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

// secrets is a KeySource over a function.
type secrets func(ctx context.Context, keyRef string) ([]byte, error)

func (f secrets) Secret(ctx context.Context, keyRef string) ([]byte, error) { return f(ctx, keyRef) }

// over returns a Storage of its own over js, with the derived keys, as
// another process would open the same store: its own cache, the same
// sessions. It is closed at the test's end; js is not.
func over(t testing.TB, js journal.Store, opts ...thread.StorageOption) *thread.Storage {
	t.Helper()
	st, err := thread.NewStorage(js, append([]thread.StorageOption{thread.InsecureDerivedKeys()}, opts...)...)
	if err != nil {
		t.Fatalf("NewStorage: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

// contextTexts lists the non-empty message texts of the session's
// context, top to bottom.
func contextTexts(s *thread.Session) []string {
	var out []string
	for _, m := range messagesOf(s) {
		if m.Text() != "" {
			out = append(out, m.Text())
		}
	}
	return out
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// wait waits for t's settlement, bounded so a broken test fails instead
// of hanging (the bound is not a sleep: nothing waits for it to pass).
func wait(t *testing.T, turn *thread.Turn) (*core.RunResult, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	res, err := turn.Wait(ctx)
	if ctx.Err() != nil {
		t.Fatalf("turn %s did not settle", turn.ID())
	}
	return res.Run, err
}

// waitRun is turn.Wait with no bound: the run it returns, and its error.
func waitRun(turn *thread.Turn) (*core.RunResult, error) {
	res, err := turn.Wait(context.Background())
	return res.Run, err
}

// stateNow is turn's state as read now; TurnUnknown when the read fails.
func stateNow(turn *thread.Turn) thread.TurnState {
	st, _ := turn.State(context.Background())
	return st
}

// queueOf is s's queue, failing the test when the read fails.
func queueOf(t testing.TB, s *thread.Session) []thread.QueuedTurn {
	t.Helper()
	q, err := s.Queue(context.Background())
	if err != nil {
		t.Fatalf("Queue: %v", err)
	}
	return q
}

// eventuallyBound is how long eventually waits for its condition: far
// above any wait a passing test makes, short enough that a hang fails
// fast with its caller's line.
const eventuallyBound = 20 * time.Second

// eventually polls cond until it holds (a row another goroutine offers,
// a wake's records), parking between checks with a backoff from 50µs to
// 5ms so the goroutines it waits for run. Past eventuallyBound it fails
// the test at its caller's line, saying how long and how often it
// looked.
func eventually(t *testing.T, cond func() bool) {
	t.Helper()
	start, pause, n := time.Now(), 50*time.Microsecond, 0
	for ; !cond(); n++ {
		if time.Since(start) > eventuallyBound {
			t.Fatalf("condition never held: checked %d times over %v", n+1, eventuallyBound)
		}
		time.Sleep(pause)
		pause = min(2*pause, 5*time.Millisecond)
	}
}

// blockingTool returns a tool that blocks until released, a Safe probe
// with no side effect.
func blockingTool() (*core.ToolDef, *release) {
	r := &release{ch: make(chan struct{}), entered: make(chan struct{}, 16)}
	return core.Tool("wait", "blocks until released", func(ctx context.Context, in struct{}) (string, error) {
		r.entered <- struct{}{}
		select {
		case <-r.ch:
			return "released", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}, core.Idempotent(), core.NoApproval()), r
}

type release struct {
	ch      chan struct{}
	entered chan struct{}
	once    sync.Once
}

func (r *release) open() { r.once.Do(func() { close(r.ch) }) }

// listSessions ranges over st.Sessions(ctx, q) to its end: every
// session it yields, or the error it yields.
func listSessions(ctx context.Context, st *thread.Storage, q thread.SessionQuery) ([]thread.SessionInfo, error) {
	var out []thread.SessionInfo
	for info, err := range st.Sessions(ctx, q) {
		if err != nil {
			return nil, err
		}
		out = append(out, info)
	}
	return out, nil
}

// runOf is the run of a Wait's result, and its error.
func runOf(res thread.Result, err error) (*core.RunResult, error) { return res.Run, err }

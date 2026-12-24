package thread_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/sqlitestore"
	"github.com/weftbase/weft/thread"
)

// holdLog opens a read transaction on the SQLite database at path and
// reads from it, so the write-ahead log stays in use until the returned
// function ends the transaction.
func holdLog(t *testing.T, path string) (release func()) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if err := tx.QueryRow(`SELECT count(*) FROM records`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	release = func() {
		once.Do(func() {
			_ = tx.Rollback()
			_ = db.Close()
		})
	}
	t.Cleanup(release)
	return release
}

// decorated is a store that wraps another one, as a tracing or metrics
// store does: it has journal.Store's methods and no other.
type decorated struct{ journal.Store }

// Over a wrapped SQLite store, Erase and Delete say so while a reader
// keeps removed bytes in the write-ahead log, on a repeat as on the
// first call, and a repeat once the reader is gone clears it.
func TestRemovalThroughAWrappedStoreClearsTheLog(t *testing.T) {
	const marker = "TOPSECRETANSWER"
	for _, verb := range []string{"erase", "delete"} {
		t.Run(verb, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "s.db")
			js, err := sqlitestore.Open(path, time.Now)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = js.Close() })
			st, err := thread.NewStorage(decorated{js}, thread.Keys(newKMS()))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = st.Close() })
			s := mustCreate(t, context.Background(), st, core.New(wefttest.Script(wefttest.Say(marker)), core.Name("test-agent")))
			exampleTalk(s, "hello")
			remove := func(d time.Duration) error {
				ctx, cancel := context.WithTimeout(context.Background(), d)
				defer cancel()
				if verb == "erase" {
					return st.Session(s.Key()).Erase(ctx, "op1")
				}
				return st.Session(s.Key()).Delete(ctx)
			}
			inLog := func() bool {
				b, err := os.ReadFile(path + "-wal")
				if err != nil {
					t.Fatal(err)
				}
				return bytes.Contains(b, []byte(marker))
			}

			release := holdLog(t, path)
			for _, call := range []string{"first", "second"} {
				if err := remove(300 * time.Millisecond); !errors.Is(err, thread.ErrErasureIncomplete) {
					t.Errorf("%s %s under a reader = %v, want ErrErasureIncomplete", call, verb, err)
				}
				if !inLog() {
					t.Fatal("the log holds no removed bytes: the test holds no reader")
				}
			}
			release()
			if err := remove(10 * time.Second); err != nil || inLog() {
				t.Errorf("%s once the reader is gone = %v, removed bytes in the log: %v; want nil and none", verb, err, inLog())
			}
		})
	}
}

// A reader on the write-ahead log before Erase starts, and a deadline:
// Erase returns at the deadline, not the store's busy timeout; the
// content is erased, Destroy is still called (and fails: the key service
// answers past the deadline, so the outcome does not hang on whether the
// store's checkpoint gave up just before the deadline or after it), and
// the error says both what is left: the log and the secret. Once the
// reader is gone a repeat finishes both.
func TestEraseUnderAReaderReportsWhatIsLeft(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.db")
	src := newKMS()
	src.ctxBound = true
	st, err := thread.SQLite(path, thread.Keys(src))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	s := mustCreate(t, context.Background(), st, core.New(wefttest.Script(wefttest.Say("secret")), core.Name("test-agent")))
	exampleTalk(s, "hello")
	k := thread.SessionKey{ID: s.Key().ID}

	release := holdLog(t, path)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = st.Session(k).Erase(ctx, "op1")
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("Erase took %v past a 200ms deadline", took)
	}
	if !errors.Is(err, thread.ErrErasureIncomplete) || !errors.Is(err, thread.ErrKeyNotDestroyed) {
		t.Errorf("Erase under a reader past its deadline = %v, want ErrErasureIncomplete and ErrKeyNotDestroyed", err)
	}
	if n := src.tries(); n != 1 {
		t.Errorf("Destroy called %d times, want once", n)
	}
	release()
	erased(t, context.Background(), st, k, "op1")
	if err := st.Session(k).Erase(context.Background(), "op1"); err != nil {
		t.Fatalf("Erase once the reader is gone: %v", err)
	}
	if got := src.calls(); len(got) != 1 {
		t.Errorf("secrets destroyed %q, want one", got)
	}
}

// heldLog is a SQLite store whose Erase and Delete report the erasure
// incomplete until free is closed, as they do while another connection
// reads the log. busy is closed at the first such report.
type heldLog struct {
	*sqlitestore.Store
	free, busy chan struct{}
	once       sync.Once
}

func (h *heldLog) log(err error) error {
	select {
	case <-h.free:
		return err
	default:
		h.once.Do(func() { close(h.busy) })
		return fmt.Errorf("%w: a reader kept the log in use", sqlitestore.ErrErasureIncomplete)
	}
}

func (h *heldLog) Erase(ctx context.Context, k journal.SessionKey, r journal.Record) (uint64, time.Time, error) {
	seq, at, err := h.Store.Erase(ctx, k, r)
	return seq, at, h.log(err)
}

func (h *heldLog) Delete(ctx context.Context, k journal.SessionKey) error {
	return h.log(h.Store.Delete(ctx, k))
}

// stillClock is a Clock that never moves: its timers never fire.
type stillClock struct{}

func (stillClock) Now() time.Time                 { return time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC) }
func (stillClock) TimerAt(time.Time) thread.Timer { return stillTimer{} }

type stillTimer struct{}

func (stillTimer) C() <-chan time.Time { return nil }
func (stillTimer) Stop() bool          { return true }

// Erase waits between two tries for the reader to let go of the
// log, which is no time rule of the Storage's clock: with a clock no one
// moves, Erase still ends once the reader is gone.
func TestEraseCheckpointWaitIsNotTheStoragesClock(t *testing.T) {
	js, err := sqlitestore.Open(filepath.Join(t.TempDir(), "s.db"), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = js.Close() })
	h := &heldLog{Store: js, free: make(chan struct{}), busy: make(chan struct{})}
	st, err := thread.NewStorage(h, thread.Keys(newKMS()), thread.WithClock(stillClock{}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	s := mustCreate(t, context.Background(), st, core.New(wefttest.Script(wefttest.Say("secret")), core.Name("test-agent")))
	exampleTalk(s, "hello")
	go func() {
		<-h.busy
		close(h.free)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := st.Session(thread.SessionKey{ID: s.Key().ID}).Erase(ctx, "op1"); err != nil {
		t.Fatalf("Erase once the reader let go: %v", err)
	}
}

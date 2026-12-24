package thread_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// betweenSettle is a storage that runs hook once, inside the first full
// inbox read after a lease is released: the read a Wait of a parked turn
// makes between its two reads of the records.
type betweenSettle struct {
	journal.Store
	released atomic.Bool
	mu       sync.Mutex
	hook     func()
}

func (b *betweenSettle) Release(ctx context.Context, k journal.SessionKey, token string, wake time.Time) error {
	err := b.Store.Release(ctx, k, token, wake)
	if err == nil {
		b.released.Store(true)
	}
	return err
}

func (b *betweenSettle) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	rows, err := b.Store.Inbox(ctx, k, limit)
	if limit == 0 && b.released.Load() {
		b.mu.Lock()
		hook := b.hook
		b.hook = nil
		b.mu.Unlock()
		if hook != nil {
			hook()
		}
	}
	return rows, err
}

// A decision that completes a parked boundary between a Wait's reads
// never lets a Wait begun after Decide return the turn parked: it waits
// for the wake that applies the decision.
func TestDecideBetweenSettleReadsIsNeverParked(t *testing.T) {
	ctx := context.Background()
	st := &betweenSettle{Store: thread.JournalOf(thread.Memory())}
	agent, _ := refundAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"o1"}`}),
		wefttest.Say("done"))
	s := mustCreateManual(t, ctx, over(t, st), agent)
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	var next *thread.Turn
	st.hook = func() {
		req, err := requestFor(ctx, s, "c1")
		if err != nil {
			t.Errorf("Request inside the settle: %v", err)
			return
		}
		if next, err = decideAll(ctx, s, approveCall("c1").Bind(req)); err != nil {
			t.Errorf("Decide: %v", err)
		}
	}
	wakeOK(t, s)
	raced, _ := waitAsync(ctx, s, turn)
	if w := recv(t, raced, "the Wait begun before Decide"); w.err != nil || w.res.State != thread.TurnAwaitingApproval {
		t.Fatalf("the Wait the decision raced = %+v, %v; want awaiting approval", w.res, w.err)
	}
	if next == nil {
		t.Fatal("the decision did not land between the Wait's reads")
	}
	done, parked := waitAsync(ctx, s, next)
	recv(t, parked, "a Wait after Decide finds the decision not applied")
	wakeOK(t, s)
	if w := recv(t, done, "the Wait after the applying wake"); w.err != nil || w.res.State != thread.TurnAnswered {
		t.Fatalf("the Wait = %+v, %v; want answered", w.res, w.err)
	}
	if res, err := wait(t, next); err != nil || stateNow(next) != thread.TurnAnswered || res.Text() != "done" {
		t.Fatalf("the continuation settled %v (%v, %v); want answered", stateNow(next), res, err)
	}
}

// failing is a storage whose Stat fails once fail is set.
type failing struct {
	journal.Store
	fail atomic.Bool
}

var errStoreDown = errors.New("store down")

func (f *failing) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	if f.fail.Load() {
		return journal.Stat{}, errStoreDown
	}
	return f.Store.Stat(ctx, k)
}

// Request on a read that fails returns that failure, never
// ErrNotPending: a signer must not drop a request it could not read.
func TestRequestReturnsAFailedRead(t *testing.T) {
	ctx := context.Background()
	st := &failing{Store: thread.JournalOf(thread.Memory())}
	s, _ := parkedOn(t, ctx, over(t, st))
	st.fail.Store(true)
	_, err := requestFor(ctx, s, "c1")
	st.fail.Store(false)
	if !errors.Is(err, errStoreDown) || errors.Is(err, thread.ErrApprovalClosed) {
		t.Fatalf("Request on a failed read = %v, want the read's error", err)
	}
}

// parkedOn creates a session on st whose turn parks on call c1.
func parkedOn(t *testing.T, ctx context.Context, st *thread.Storage) (*thread.Session, *thread.Turn) {
	t.Helper()
	agent, _ := refundAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"o1"}`}),
		wefttest.Say("done"))
	s := mustCreateManual(t, ctx, st, agent)
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	if stateNow(turn) != thread.TurnAwaitingApproval {
		t.Fatalf("turn %v, want parked", stateNow(turn))
	}
	return s, turn
}

// A read that fails returns its error to the caller and nothing else:
// no entry, and no line on the agent's logger.
func TestFailedReadIsReturned(t *testing.T) {
	ctx := context.Background()
	st := &failing{Store: thread.JournalOf(thread.Memory())}
	var buf bytes.Buffer
	agent := core.New(wefttest.Script(), core.Name("test-agent"),
		core.Logger(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))))
	s := mustCreateManual(t, ctx, over(t, st), agent)
	buf.Reset() // the Worker's own line: no context window
	st.fail.Store(true)
	es, err := ranged(s.Entries(ctx))
	st.fail.Store(false)
	if len(es) != 0 || err == nil || !strings.Contains(err.Error(), "store down") || !strings.Contains(err.Error(), s.Key().ID) {
		t.Fatalf("Entries on a failed read = %d entries, %v; want none and the store's error naming the session", len(es), err)
	}
	if got := buf.String(); got != "" {
		t.Fatalf("the failed read logged %q", got)
	}
}

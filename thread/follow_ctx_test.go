package thread_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// An iterator never yields after the loop body returned false, also
// when the body ended the iterator's ctx before it broke out: the break
// is the end, and ctx's end is nobody's to report.
func TestIteratorsCancelThenBreak(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("one")), core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("first"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, turn); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	for _, c := range []struct {
		name      string
		rangeOnce func(context.Context, context.CancelFunc) int
	}{
		{"Watch", func(c context.Context, cancel context.CancelFunc) (n int) {
			for range s.Watch(c) {
				n++
				cancel()
				break
			}
			return n
		}},
		{"Events", func(c context.Context, cancel context.CancelFunc) (n int) {
			for range turn.Events(c) {
				n++
				cancel()
				break
			}
			return n
		}},
		{"Sessions", func(c context.Context, cancel context.CancelFunc) (n int) {
			for range st.Sessions(c, thread.SessionQuery{}) {
				n++
				cancel()
				break
			}
			return n
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			cctx, cancel := context.WithCancel(ctx)
			defer cancel()
			if n := c.rangeOnce(cctx, cancel); n != 1 {
				t.Fatalf("the loop body ran %d times, want once", n)
			}
		})
	}
}

// cancelAfter is a store that counts the reads it answers (Stat, Read,
// Inbox) and, with at set, calls cancel right after the at-th one.
type cancelAfter struct {
	journal.Store
	mu     sync.Mutex
	calls  int
	at     int
	cancel func()
}

func (c *cancelAfter) hit() {
	c.mu.Lock()
	c.calls++
	fire := c.at > 0 && c.calls == c.at
	c.mu.Unlock()
	if fire {
		c.cancel()
	}
}

func (c *cancelAfter) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	defer c.hit()
	return c.Store.Stat(ctx, k)
}

func (c *cancelAfter) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	defer c.hit()
	return c.Store.Read(ctx, k, after, limit)
}

func (c *cancelAfter) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	defer c.hit()
	return c.Store.Inbox(ctx, k, limit)
}

// A Wait whose read finds the turn ended as its ctx ends returns the
// turn's Result: a ready answer beats a canceled context. The ctx ends
// right after the last store read of the Wait's one step, counted by a
// first Wait that is not canceled.
func TestWaitReadyBeatsCanceledContext(t *testing.T) {
	ctx := context.Background()
	waitOnce := func(at int) (*cancelAfter, thread.Result, context.Context, error) {
		js := &cancelAfter{Store: memstore.New(time.Now)}
		s := mustCreateManual(t, ctx, over(t, js, thread.WithClock(newFakeClock()), thread.CacheIdleTTL(time.Hour)), core.New(wefttest.Script(wefttest.Say("done")), core.Name("test-agent")))
		turn, err := s.Send(ctx, core.User("hi"))
		if err != nil {
			t.Fatal(err)
		}
		// Another process opened the session before the turn ran, so its
		// Wait reads the turn's records.
		other := reopenManual(t, ctx, over(t, js, thread.WithClock(newFakeClock()), thread.CacheIdleTTL(time.Hour)), s)
		wakeOK(t, s)
		wctx, cancel := context.WithCancel(ctx)
		t.Cleanup(cancel)
		js.mu.Lock()
		js.calls, js.at, js.cancel = 0, at, cancel
		js.mu.Unlock()
		res, err := other.Turn(turn.ID()).Wait(wctx)
		return js, res, wctx, err
	}
	js, res, _, err := waitOnce(0)
	if err != nil || res.State != thread.TurnAnswered {
		t.Fatalf("the uncanceled Wait = %+v, %v; want answered", res, err)
	}
	js.mu.Lock()
	n := js.calls
	js.mu.Unlock()
	if n < 2 {
		t.Fatalf("the Wait made %d store reads, want its Stat and the step's reads", n)
	}
	_, res, wctx, err := waitOnce(n)
	if wctx.Err() == nil {
		t.Fatal("the Wait's ctx did not end: the test proves nothing")
	}
	if err != nil || res.State != thread.TurnAnswered || res.Run.Text() != "done" {
		t.Fatalf("Wait = %+v, %v; want the answered turn", res, err)
	}
}

// A Wait whose ctx ends names the lease as it stands then, not as the
// Wait last read it: a change of the lease alone wakes no Wait, so the
// diagnosis reads the Stat once more.
func TestWaitDiagnosisReadsTheLeaseNow(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	s := mustCreateManual(t, ctx, over(t, js, thread.WithClock(newFakeClock()), thread.CacheIdleTTL(time.Hour)), core.New(wefttest.Script(wefttest.Say("done")), core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("hi"))
	if err != nil {
		t.Fatal(err)
	}
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done, parked := waitAsync(wctx, s, turn)
	recv(t, parked, "the Wait parks on the queued turn")
	// Another process's wake takes the lease after the Wait's last read.
	if _, err := js.Claim(ctx, thread.SessionKey{ID: s.Key().ID}, "other-worker", time.Hour, journal.ReaderRange{Hi: journal.Proto(^uint32(0))}); err != nil {
		t.Fatal(err)
	}
	cancel()
	w := recv(t, done, "the canceled Wait")
	if !errors.Is(w.err, context.Canceled) || !strings.Contains(w.err.Error(), `holder "other-worker"`) {
		t.Fatalf("the canceled Wait = %v; want context.Canceled naming the holder other-worker", w.err)
	}
}

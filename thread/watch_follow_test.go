package thread_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"reflect"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// countingStore is a store that counts its Stat and Read calls.
type countingStore struct {
	journal.Store
	stats, reads atomic.Int64
}

func (c *countingStore) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	c.stats.Add(1)
	return c.Store.Stat(ctx, k)
}

func (c *countingStore) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	c.reads.Add(1)
	return c.Store.Read(ctx, k, after, limit)
}

// followEntries ranges seq on its own goroutine, sending each entry on
// the first channel and the error it ended with (nil when it ended
// without one) on the second.
func followEntries(seq iter.Seq2[thread.Entry, error]) (<-chan thread.Entry, <-chan error) {
	got, done := make(chan thread.Entry, 256), make(chan error, 1)
	go func() {
		for e, err := range seq {
			if err != nil {
				done <- err
				return
			}
			got <- e
		}
		done <- nil
	}()
	return got, done
}

// until spins, yielding the processor, until cond holds, failing the
// test with what past the guard.
func until(t *testing.T, what string, cond func() bool) {
	t.Helper()
	start := time.Now()
	for !cond() {
		if time.Since(start) > guard {
			t.Fatalf("%s: not within %v", what, guard)
		}
		runtime.Gosched()
	}
}

// takeEntries receives want entries from got, failing the test past the
// guard (a bound that only ever fails it).
func takeEntries(t *testing.T, got <-chan thread.Entry, want int) []thread.Entry {
	t.Helper()
	have := make([]thread.Entry, 0, want)
	for len(have) < want {
		have = append(have, recv(t, got, fmt.Sprintf("entry %d of %d", len(have)+1, want)))
	}
	return have
}

// wakeTalk sends each text to s, a session the test wakes itself, and runs its
// turn with one wake: every write is done when it returns, the lease
// released.
func wakeTalk(t *testing.T, ctx context.Context, s *thread.Session, texts ...string) {
	t.Helper()
	for _, x := range texts {
		turn, err := s.Send(ctx, core.User(x))
		if err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s)
		if _, err := wait(t, turn); err != nil {
			t.Fatalf("turn %q: %v", x, err)
		}
	}
}

// seqsOf lists the entries' Seqs.
func seqsOf(es []thread.Entry) []uint64 {
	out := make([]uint64, len(es))
	for i, e := range es {
		out[i] = e.Seq
	}
	return out
}

// Watchers on Storage B follow what Storage A (another process over the
// same store) appends: each yields every entry after its After, in
// order, with no gap and no repeat. While nothing changes they make no
// store call of their own: the only Stats are the shared poll's, one per
// poll for every watcher of the key, and no Read runs. Canceled, they
// leave no goroutine, timer or waiter behind.
func TestSessionWatchFollowsAnotherProcess(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	cs := &countingStore{Store: js}
	clk := newFakeClock()
	a := mustCreateManual(t, ctx, over(t, js), core.New(wefttest.Script(wefttest.Say("one"), wefttest.Say("two"), wefttest.Say("three")), core.Name("test-agent")))
	wakeTalk(t, ctx, a, "first")
	b := reopenManual(t, ctx, over(t, cs, thread.WithClock(clk), thread.CacheIdleTTL(time.Hour)), a)
	st, err := b.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	from := st.Head
	runtime.GC()
	goroutines, timers := runtime.NumGoroutine(), len(clk.Pending())

	var gating atomic.Bool
	gating.Store(true)
	parked, proceed := make(chan struct{}), make(chan struct{})
	thread.SetTestHookWaiting(b, func() {
		if gating.Load() {
			parked <- struct{}{}
			<-proceed
		}
	})
	const watchers = 3
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	gots, dones := make([]<-chan thread.Entry, watchers), make([]<-chan error, watchers)
	for i := range watchers {
		gots[i], dones[i] = followEntries(b.Watch(wctx, thread.After(from)))
		recv(t, parked, "the watcher reaches the head")
		before := cs.stats.Load()
		proceed <- struct{}{}
		if n := cs.stats.Load() - before; n != 0 {
			t.Fatalf("the watcher made %d Stats to park, want none: the Stat it read is the one it parks on", n)
		}
	}
	gating.Store(false)
	every := engine.PollMin
	waitTimer(t, clk, clk.Now().Add(every))
	if n := len(clk.Pending()); n != timers+1 {
		t.Fatalf("%d timers armed for %d watchers of one key, want one poll", n-timers, watchers)
	}

	stats, reads := cs.stats.Load(), cs.reads.Load()
	const polls = 8
	for i := int64(1); i <= polls; i++ {
		clk.Advance(engine.PollMax) // the poll's longest interval
		every = min(2*every, engine.PollMax)
		waitTimer(t, clk, clk.Now().Add(every)) // the poll ran and is armed again
		if n := len(clk.Pending()); n != timers+1 {
			t.Fatalf("%d timers armed after poll %d, want one poll", n-timers, i)
		}
		if n := cs.stats.Load() - stats; n != i {
			t.Fatalf("%d idle watchers made %d Stats in %d polls, want one per poll", watchers, n, i)
		}
	}
	if n := cs.reads.Load() - reads; n != 0 {
		t.Fatalf("idle watchers read the records %d times", n)
	}

	wakeTalk(t, ctx, a, "second", "third")
	all := mustEntries(t, a)
	want := seqsOf(all[from:])
	clk.Advance(every) // the one poll armed: it finds the head moved and kicks every watcher
	for i := range watchers {
		got := takeEntries(t, gots[i], len(want))
		if !reflect.DeepEqual(seqsOf(got), want) {
			t.Fatalf("watcher %d yielded seqs %v, want %v", i, seqsOf(got), want)
		}
		for j, e := range got {
			if e.ID != all[int(from)+j].ID {
				t.Fatalf("watcher %d entry %d is %s, want %s", i, j, e.ID, all[int(from)+j].ID)
			}
		}
	}
	cancel()
	for i := range watchers {
		if err := recv(t, dones[i], "the canceled watch ends"); !errors.Is(err, context.Canceled) {
			t.Fatalf("a canceled watch ended with %v, want context.Canceled", err)
		}
	}
	settleGoroutines(t, goroutines)
	if n := len(clk.Pending()); n > timers {
		t.Fatalf("%d timers armed on the reader's clock once every watch ended, want at most %d", n, timers)
	}
	stats = cs.stats.Load()
	for range 3 {
		clk.Advance(time.Second)
	}
	settleGoroutines(t, goroutines)
	if n := cs.stats.Load() - stats; n != 0 {
		t.Fatalf("%d Stats after the last watch ended: its poll goes on", n)
	}
}

// After resumes a watch exactly: after every prefix of what a watch
// yielded it yields the rest, no more, and then waits at the head. An
// After past the session's head fails with ErrBadInput.
func TestSessionWatchAfterEveryPrefix(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Say("one"), wefttest.Say("two")), core.Name("test-agent")))
	talk(t, s, "first", "second")
	all := mustEntries(t, s)
	if len(all) == 0 {
		t.Fatal("no entries")
	}
	for k := 0; k <= len(all); k++ {
		parked := make(chan struct{}, 16) // a change of the lease alone parks the watch again
		thread.SetTestHookWaiting(s, func() { parked <- struct{}{} })
		var opts []thread.ReadOption
		if k > 0 {
			opts = append(opts, thread.After(all[k-1].Seq))
		}
		wctx, cancel := context.WithCancel(ctx)
		got, done := followEntries(s.Watch(wctx, opts...))
		recv(t, parked, "the watch reaches the head")
		cancel()
		if err := recv(t, done, "the canceled watch ends"); !errors.Is(err, context.Canceled) {
			t.Fatalf("k=%d: the watch ended with %v, want context.Canceled", k, err)
		}
		var have []thread.Entry
		for len(got) > 0 {
			have = append(have, <-got)
		}
		if want := all[k:]; !reflect.DeepEqual(seqsOf(have), seqsOf(want)) {
			t.Fatalf("k=%d: yielded seqs %v, want %v", k, seqsOf(have), seqsOf(want))
		}
	}
	head := all[len(all)-1].Seq
	n := 0
	for _, err := range s.Watch(ctx, thread.After(head+1)) {
		n++
		if !errors.Is(err, thread.ErrBadInput) {
			t.Fatalf("After past the head yielded %v, want ErrBadInput", err)
		}
	}
	if n != 1 {
		t.Fatalf("After past the head yielded %d elements, want the error alone", n)
	}
}

// A watch that stops leaves nothing behind, however it stops: the loop
// broken at an entry it waited for, its context canceled while it
// waits, or its Storage closed under it (which ends it with ErrClosed).
func TestSessionWatchStopsClean(t *testing.T) {
	ctx := context.Background()
	for _, how := range []string{"break", "cancel", "close"} {
		t.Run(how, func(t *testing.T) {
			js := memstore.New(time.Now)
			clk := newFakeClock()
			a := mustCreateManual(t, ctx, over(t, js), core.New(wefttest.Script(wefttest.Say("one"), wefttest.Say("two")), core.Name("test-agent")))
			wakeTalk(t, ctx, a, "first")
			stB := over(t, js, thread.WithClock(clk), thread.CacheIdleTTL(time.Hour))
			b := reopenManual(t, ctx, stB, a)
			st, err := b.Status(ctx)
			if err != nil {
				t.Fatal(err)
			}
			runtime.GC()
			goroutines, timers := runtime.NumGoroutine(), len(clk.Pending())
			parked := make(chan struct{}, 16)
			thread.SetTestHookWaiting(b, func() { parked <- struct{}{} })
			wctx, cancel := context.WithCancel(ctx)
			defer cancel()
			done := make(chan error, 1)
			var yielded atomic.Int64
			go func() {
				for _, err := range b.Watch(wctx, thread.After(st.Head)) {
					if err != nil {
						done <- err
						return
					}
					yielded.Add(1)
					if how == "break" {
						break
					}
				}
				done <- nil
			}()
			recv(t, parked, "the watch waits at the head")
			var end error
			switch how {
			case "break":
				wakeTalk(t, ctx, a, "second")
				start := time.Now()
				for waiting := true; waiting; {
					select {
					case end = <-done:
						waiting = false
					default:
						clk.Advance(time.Second)
						runtime.Gosched()
						if time.Since(start) > guard {
							t.Fatal("the watch did not stop at its first entry")
						}
					}
				}
				if yielded.Load() != 1 {
					t.Fatalf("the broken loop got %d entries, want 1", yielded.Load())
				}
			case "cancel":
				cancel()
				end = recv(t, done, "the canceled watch ends")
			case "close":
				if err := stB.Close(); err != nil {
					t.Fatal(err)
				}
				end = recv(t, done, "the watch ends with its Storage")
			}
			switch {
			case how == "close" && !errors.Is(end, thread.ErrClosed):
				t.Fatalf("the watch ended with %v, want ErrClosed", end)
			case how == "cancel" && !errors.Is(end, context.Canceled):
				t.Fatalf("the watch ended with %v, want context.Canceled", end)
			case how == "break" && end != nil:
				t.Fatalf("the watch ended with %v, want nothing", end)
			}
			settleGoroutines(t, goroutines)
			if n := len(clk.Pending()); n > timers {
				t.Fatalf("%d timers armed on the reader's clock, want at most %d", n, timers)
			}
		})
	}
}

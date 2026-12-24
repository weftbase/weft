package thread_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// afterList is a store that runs then once, right after the first List
// call made once it is armed has returned: between a wake's read of the
// session's header (its first List) and its claim. claimed, when set,
// runs once right after the first Claim that succeeds: between a wake's
// claim and its next store call.
type afterList struct {
	journal.Store
	mu      sync.Mutex
	armed   bool
	then    func()
	claimed func()
	reads   int // Reads from seq 0 since armed
}

func (s *afterList) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	l, err := s.Store.Claim(ctx, k, holder, ttl, r)
	var f func()
	if err == nil {
		s.mu.Lock()
		f, s.claimed = s.claimed, nil
		s.mu.Unlock()
	}
	if f != nil {
		f()
	}
	return l, err
}

func (s *afterList) arm(then func()) {
	s.mu.Lock()
	s.armed, s.then, s.reads = true, then, 0
	s.mu.Unlock()
}

func (s *afterList) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	out, err := s.Store.List(ctx, q)
	s.mu.Lock()
	then := s.then
	if !s.armed {
		then = nil
	}
	s.then = nil
	s.mu.Unlock()
	if then != nil {
		then()
	}
	return out, err
}

func (s *afterList) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	if after == 0 {
		s.mu.Lock()
		s.reads++
		s.mu.Unlock()
	}
	return s.Store.Read(ctx, k, after, limit)
}

// A wake reads nothing of a session before its claim but its Stat and
// its header. A session deleted between them and the claim is
// acknowledged: Wake returns nil, nothing is written and no session
// comes back.
func TestWakeOfSessionDeletedBeforeClaim(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	hook := &afterList{Store: js}
	st := over(t, hook)
	def := mustDefine(t, core.New(wefttest.Script(wefttest.Say("hi")), core.Name("support")))
	worker := mustWorker(t, st, def)
	s := st.Session(thread.SessionKey{ID: "deleted"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(ctx, core.User("hello")); err != nil {
		t.Fatal(err)
	}
	k := journal.SessionKey{ID: "deleted"}
	hook.arm(func() {
		if err := js.Delete(ctx, k); err != nil {
			t.Error(err)
		}
	})
	again, err := worker.Wake(ctx, s.Key())
	if err != nil || again {
		t.Fatalf("Wake of a session deleted before its claim = %v, %v; want false, nil", again, err)
	}
	if _, err := js.Stat(ctx, k); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("Stat after the wake = %v, want not found", err)
	}
	if hook.reads != 0 {
		t.Errorf("the wake read the deleted session's records %d times", hook.reads)
	}
}

// A session deleted and created again under its key between the wake's
// read of its header and its claim is not woken: Wake returns nil and
// again (the new life's own push may have met the lease), the new life
// gets no record, the lease the wake took ends at once (a release, or a
// 1 ms renew while a row is unread) and the session stays due, and the
// next wake runs the new life's turn.
func TestWakeOfSessionCreatedAgainBeforeClaim(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	hook := &afterList{Store: js}
	st := over(t, hook)
	def := mustDefine(t, core.New(wefttest.Script(wefttest.Say("new life")), core.Name("support")))
	worker := mustWorker(t, st, def)
	s := st.Session(thread.SessionKey{ID: "again"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(ctx, core.User("old life")); err != nil {
		t.Fatal(err)
	}
	other := over(t, js, thread.ExternalWorkers())
	k := journal.SessionKey{ID: "again"}
	var turn *thread.Turn
	hook.arm(func() {
		if err := js.Delete(ctx, k); err != nil {
			t.Error(err)
			return
		}
		ns := other.Session(thread.SessionKey{ID: "again"})
		if _, err := ns.Start(ctx, def); err != nil {
			t.Error(err)
			return
		}
		var err error
		if turn, err = ns.Send(ctx, core.User("new life")); err != nil {
			t.Error(err)
		}
	})
	again, err := worker.Wake(ctx, s.Key())
	if err != nil || !again {
		t.Fatalf("Wake of a session created again before its claim = %v, %v; want true, nil", again, err)
	}
	stat, err := js.Stat(ctx, k)
	if err != nil {
		t.Fatal(err)
	}
	// The new life's row is unread, so the store refuses a release: the
	// wake ends its lease with a 1 ms renew, as a cut-off wake does.
	if stat.HeadSeq != 0 || stat.WakeAt.IsZero() || stat.LeaseUntil.After(time.Now().Add(time.Second)) {
		t.Fatalf("the new life after the wake: head %d, wake at %v, lease until %v; want no record, due, the lease ended",
			stat.HeadSeq, stat.WakeAt, stat.LeaseUntil)
	}
	if hook.reads != 0 {
		t.Errorf("the wake read the session's records %d times", hook.reads)
	}
	time.Sleep(time.Until(stat.LeaseUntil) + time.Millisecond)
	if _, err := worker.Wake(ctx, s.Key()); err != nil {
		t.Fatal(err)
	}
	if got := stateNow(turn); got != thread.TurnAnswered {
		t.Fatalf("the new life's turn after the next wake = %v, want answered", got)
	}
}

// A queue-only host: the new life's own push reaches a second Worker
// while a stale wake holds the lease it took on that life. That push
// finds the lease held and is acknowledged (nil, no work); the stale
// wake reports again, so the queue delivers the key once more and the
// new life's turn runs then, with no sweep of Due.
func TestWakeOfSessionCreatedAgainKeepsItsPush(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	hook := &afterList{Store: js}
	st := over(t, hook)
	def := mustDefine(t, core.New(wefttest.Script(wefttest.Say("new life")), core.Name("support")))
	stale := mustWorker(t, st, def)
	other := over(t, js)
	pushed := mustWorker(t, other, def)
	s := st.Session(thread.SessionKey{ID: "again"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(ctx, core.User("old life")); err != nil {
		t.Fatal(err)
	}
	k := journal.SessionKey{ID: "again"}
	var turn *thread.Turn
	hook.arm(func() {
		if err := js.Delete(ctx, k); err != nil {
			t.Error(err)
			return
		}
		ns := other.Session(thread.SessionKey{ID: "again"})
		if _, err := ns.Start(ctx, def); err != nil {
			t.Error(err)
			return
		}
		var err error
		if turn, err = ns.Send(ctx, core.User("new life")); err != nil {
			t.Error(err)
		}
	})
	var pushAgain bool
	var pushErr error
	hook.claimed = func() {
		// The new life's push, delivered to another consumer while the
		// stale wake holds the lease.
		pushAgain, pushErr = pushed.Wake(ctx, thread.SessionKey{ID: "again"})
	}
	again, err := stale.Wake(ctx, s.Key())
	if pushErr != nil || pushAgain {
		t.Fatalf("the new life's push during the stale wake = %v, %v; want false, nil", pushAgain, pushErr)
	}
	if err != nil || !again {
		t.Fatalf("the stale wake = %v, %v; want true, nil: the push it met must be delivered again", again, err)
	}
	if got := stateNow(turn); got == thread.TurnAnswered {
		t.Fatalf("the new life's turn = %v before the redelivery", got)
	}
	// The redelivery, once the cut lease has ended (a 1 ms renew while
	// the new life's row is unread).
	stat, err := js.Stat(ctx, k)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Until(stat.LeaseUntil) + time.Millisecond)
	if _, err := pushed.Wake(ctx, thread.SessionKey{ID: "again"}); err != nil {
		t.Fatal(err)
	}
	if got := stateNow(turn); got != thread.TurnAnswered {
		t.Fatalf("the new life's turn after the redelivery = %v, want answered", got)
	}
}

// A session deleted and created again between the wake's claim and its
// first read is not woken either: the Stat under the lease names another
// life, so the wake reads none of its records, writes nothing, ends the
// lease it took and reports again; the next wake runs the new life's
// turn.
func TestWakeOfSessionCreatedAgainAfterClaim(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	hook := &afterList{Store: js}
	st := over(t, hook)
	def := mustDefine(t, core.New(wefttest.Script(wefttest.Say("new life")), core.Name("support")))
	worker := mustWorker(t, st, def)
	s := st.Session(thread.SessionKey{ID: "again"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(ctx, core.User("old life")); err != nil {
		t.Fatal(err)
	}
	other := over(t, js, thread.ExternalWorkers())
	k := journal.SessionKey{ID: "again"}
	var turn *thread.Turn
	hook.arm(nil)
	hook.claimed = func() {
		if err := js.Delete(ctx, k); err != nil {
			t.Error(err)
			return
		}
		ns := other.Session(thread.SessionKey{ID: "again"})
		if _, err := ns.Start(ctx, def); err != nil {
			t.Error(err)
			return
		}
		var err error
		if turn, err = ns.Send(ctx, core.User("new life")); err != nil {
			t.Error(err)
		}
	}
	again, err := worker.Wake(ctx, s.Key())
	if err != nil || !again {
		t.Fatalf("Wake of a session created again after its claim = %v, %v; want true, nil", again, err)
	}
	stat, err := js.Stat(ctx, k)
	if err != nil {
		t.Fatal(err)
	}
	if stat.HeadSeq != 0 || stat.WakeAt.IsZero() || stat.Holder != "" {
		t.Fatalf("the new life after the wake: head %d, wake at %v, holder %q; want no record, due, no lease",
			stat.HeadSeq, stat.WakeAt, stat.Holder)
	}
	if hook.reads != 0 {
		t.Errorf("the wake read the session's records %d times", hook.reads)
	}
	if _, err := worker.Wake(ctx, s.Key()); err != nil {
		t.Fatal(err)
	}
	if got := stateNow(turn); got != thread.TurnAnswered {
		t.Fatalf("the new life's turn after the next wake = %v, want answered", got)
	}
}

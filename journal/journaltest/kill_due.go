package journaltest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// manySessions is the many-session row's session count.
const manySessions = 50

// offerStore offers a session's second input on handle h just before
// the first Release through it to that session: after the wake's last
// inbox read, so only the store's release rule (no release while a row is
// unconsumed) keeps the input from losing its wake. Once per session over
// every offerStore sharing done.
type offerStore struct {
	journal.Store
	h    journal.Store
	mu   *sync.Mutex
	done map[journal.SessionKey]bool
}

func (s offerStore) Release(c context.Context, k journal.SessionKey, token string, wake time.Time) error {
	s.mu.Lock()
	first := !s.done[k]
	s.done[k] = true
	s.mu.Unlock()
	if first {
		if _, _, err := (engine.Inbox{Store: s.h}).Send(c, k, user, "msg2", core.User("and order 8")); err != nil {
			return err
		}
	}
	return s.Store.Release(c, k, token, wake)
}

// twoInputs offers r's second message, before any wake: the session then
// has two turns.
func twoInputs(r *run) {
	r.t.Helper()
	if _, _, err := (engine.Inbox{Store: r.store}).Send(ctx, r.k, user, "msg2", core.User("and order 8")); err != nil {
		r.t.Fatal(err)
	}
}

// manySessionsTwoPollers, row ManySessionsTwoPollers (multi-session hosts and
// Due polling races):
// manySessions sessions of scenario A share one backing store. Each has
// its first input before the pollers start; its second is offered inside
// its first wake, just before its release, from a third handle. Two
// pollers, each on its own store handle (its own connection on a store
// that has them), loop on Wakes().Due and wake whatever it returns,
// concurrently, until Due is empty. Every session ends both turns (none
// starves), each input is consumed once, no effect repeats, and I1–I9
// hold per session.
func manySessionsTwoPollers(t *testing.T, b backend) {
	cr := newRun(t, b, pathA)
	twoInputs(cr)
	_, want := cleanRun(t, cr)
	if want.Turns != 2 {
		t.Fatalf("the clean run has %d turns, want 2", want.Turns)
	}

	clk := &clock{t: t0}
	open := b.new(t, clk.Now)
	s := open(t)
	runs := map[journal.SessionKey]*run{}
	for i := range manySessions {
		r := newRunIn(t, b, pathA, open, s, clk, fmt.Sprintf("s%02d", i+1))
		r.row = "ManySessionsTwoPollers A, two inputs"
		runs[r.k] = r
	}
	// Each session's second input arrives inside its first wake, just
	// before its release, from a third handle.
	late := offerStore{h: open(t), mu: &sync.Mutex{}, done: map[journal.SessionKey]bool{}}
	var wg sync.WaitGroup
	wakes := make([]int, 2)
	perSession := make([]map[journal.SessionKey]int, 2)
	for i := range 2 {
		h := open(t)
		perSession[i] = map[journal.SessionKey]int{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ws := late
			ws.Store = h
			for {
				ks, err := h.Wakes().Due(ctx, clk.Now())
				if err != nil {
					t.Error(err)
					return
				}
				if len(ks) == 0 {
					return
				}
				for _, k := range ks {
					if err := runs[k].worker(ws, false).Wake(ctx, k); err != nil && !errors.Is(err, engine.ErrClaimLost) {
						t.Errorf("poller %d, session %s: %v", i+1, k.ID, err)
						return
					}
					wakes[i]++
					perSession[i][k]++
				}
			}
		}()
	}
	wg.Wait()
	t.Logf("%s: %d sessions; poller wakes %d and %d (claim losers included); sessions woken by both: %d",
		b.name, manySessions, wakes[0], wakes[1], both(perSession))
	for _, r := range runs {
		if st := r.fold(); !r.finished(st) {
			t.Errorf("session %s did not finish: %+v", r.k.ID, outcomeOf(st))
		}
		r.expect("two pollers", &want)
	}
}

// both counts the sessions each poller woke at least once.
func both(per []map[journal.SessionKey]int) int {
	n := 0
	for k := range per[0] {
		if per[1][k] > 0 {
			n++
		}
	}
	return n
}

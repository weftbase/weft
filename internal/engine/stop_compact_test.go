package engine_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/compaction"
	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
)

// trimFunc is a Trimmer.
type trimFunc func([]core.Message) []core.Message

func (f trimFunc) Trim(_ context.Context, ms []core.Message) ([]core.Message, error) {
	return f(ms), nil
}

// A stop stored while an automatic compaction runs is found before the
// model call it was for: the turn ends canceled and the model is not asked
// for it. It is so for the trigger's compaction (a trim too) and for the one
// after a context overflow, whether the compaction is written or fails; with
// no stop each goes on as it did.
func TestStopDuringCompactionAsksNoModel(t *testing.T) {
	for _, why := range []string{"trigger", "trim", "overflow"} {
		for _, fails := range []bool{false, true} {
			for _, stop := range []string{"none", "cancel", "interrupt"} {
				if why == "trim" && fails {
					continue
				}
				t.Run(fmt.Sprintf("%s/fails=%v/%s", why, fails, stop), func(t *testing.T) {
					e := newCompactEnv(t)
					overThreshold(e)
					if why == "overflow" {
						e.cfg.Window = 0
						asked := e.m.n
						e.m.answer = func(n int, _ Request) (Response, error) {
							if n == asked+1 {
								return Response{}, core.ErrContextOverflow
							}
							return Say("ok"), nil
						}
					}
					if fails {
						e.sum.err = errors.New("summarizer down")
					}
					during := func() {
						switch stop {
						case "cancel":
							if _, err := e.in.Cancel(ctx, e.k, user, "stop", turnOf("m2")); err != nil {
								t.Error(err)
							}
						case "interrupt":
							if _, _, err := e.in.SendAs(ctx, e.k, user, "m3", core.User("other"), BusyInterrupt); err != nil {
								t.Error(err)
							}
						}
					}
					if why == "trim" { // it changes nothing, so the summary runs after it
						e.cfg.Trimmer = trimFunc(func(ms []core.Message) []core.Message { during(); return compaction.ClearResults(ms, 0) })
					} else {
						e.cfg.Before = func(context.Context, *Preparation) (CompactVerdict, error) { during(); return Proceed(), nil }
					}
					before := e.m.n
					e.offer("m2", "two")
					w := e.worker()
					w.MaxRestarts = 1
					e.wake(w)

					s := e.fold()
					tu := s.Turns[1]
					asks := e.m.n - before
					if why == "overflow" {
						asks-- // the call that overflowed
					}
					if stop == "none" {
						if fails && why == "overflow" {
							if tu.Reason != EndModelError || asks != 0 {
								t.Fatalf("turn %+v after %d asks, want model_error", tu, asks)
							}
							return
						}
						if !tu.Ended || tu.Reason != "" || asks != 1 {
							t.Fatalf("turn %+v after %d asks, want it answered by one", tu, asks)
						}
						return
					}
					want := 0
					if stop == "interrupt" {
						want = 1 // the message that interrupts
						if len(s.Turns) != 3 || !s.Turns[2].Ended || s.Turns[2].Reason != "" {
							t.Fatalf("turns %+v, want the interrupting one answered", s.Turns)
						}
					}
					if !tu.Ended || tu.Reason != EndCanceled || len(tu.Models) != 0 || asks != want {
						t.Fatalf("turn %+v, %d asks after the stop, want it canceled and %d", tu, asks, want)
					}
					if n := len(e.inbox()); n != 0 {
						t.Fatalf("%d rows left", n)
					}
				})
			}
		}
	}
}

// Under a budget that leaves the model call after an overflow's compaction
// to the next invocation, a stop stored in it is applied by this one.
func TestStopDuringCompactionUnderABudget(t *testing.T) {
	e := newCompactEnv(t)
	e.turn("m1", "one")
	e.turn("m2", "two")
	e.m.answer = func(int, Request) (Response, error) {
		e.clk.Add(3 * time.Second)
		return Response{}, core.ErrContextOverflow
	}
	e.cfg.Before = func(context.Context, *Preparation) (CompactVerdict, error) {
		_, err := e.in.Cancel(ctx, e.k, user, "stop", turnOf("m3"))
		return Proceed(), err
	}
	e.offer("m3", "three")
	w := e.worker()
	w.ModelTimeout, w.Budget, w.TTL = 4*time.Second, 6*time.Second, time.Minute
	asked := e.m.n
	e.wake(w)
	if tu := turnOfState(e.fold()); !tu.Ended || tu.Reason != EndCanceled || e.m.n != asked+1 {
		t.Fatalf("turn %+v after %d asks, want it canceled after the one", tu, e.m.n-asked)
	}
}

// failedLook is a store whose read of the inbox fails once armed, once.
type failedLook struct {
	journal.Store
	armed bool
}

func (f *failedLook) Inbox(cx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	if f.armed {
		f.armed = false
		return nil, errors.New("store: busy")
	}
	return f.Store.Inbox(cx, k, limit)
}

// The look for a stop costs one read of the inbox, and only a step whose
// compaction ran pays it; a look that fails does not fail the wake.
func TestLookForAStopAfterACompactionCosts(t *testing.T) {
	var under journal.Store // the store of the wake, when it is not the env's own
	reads := func(edit func(*compactEnv)) int {
		e := newCompactEnv(t)
		overThreshold(e)
		under = e.store
		edit(e)
		e.offer("m2", "two")
		cs := &countStore{Store: under}
		w := e.worker()
		w.Store = cs
		e.wake(w)
		if tu := turnOfState(e.fold()); !tu.Ended || tu.Reason != "" {
			t.Fatalf("turn %+v", tu)
		}
		return cs.inbox
	}
	none := reads(func(e *compactEnv) { e.cfg.Window = 0 })
	quiet := reads(func(e *compactEnv) { e.cfg.Trigger = func(TriggerInput) bool { return false } })
	ran := reads(func(e *compactEnv) { e.sum.err = errors.New("down") }) // no record, so the look alone differs
	// The compaction's append is refused for room: the wake plans again
	// from a fresh read of the inbox, which is the look.
	refused := reads(func(e *compactEnv) {
		fired := false
		e.cfg.Trigger = func(TriggerInput) bool { f := fired; fired = true; return !f }
		under = &refuser{Store: e.store, refuse: 1, trigger: hasRecord(func(r journal.Record) bool { return r.Kind == journal.KindCompaction })}
	})
	if refused != none+1 {
		t.Errorf("the inbox is read %d times after a refused compaction, want %d: the read of the new plan and no look", refused, none+1)
	}
	if none != 4 || quiet != none || ran != none+1 {
		t.Errorf("the inbox is read %d times with no window, %d when the trigger does not fire, %d with a compaction; want 4, 4 and 5", none, quiet, ran)
	}

	e := newCompactEnv(t)
	overThreshold(e)
	fl := &failedLook{Store: e.store}
	e.cfg.Before = func(context.Context, *Preparation) (CompactVerdict, error) { fl.armed = true; return Cancel(), nil }
	e.offer("m2", "two")
	w := e.worker()
	w.Store = fl
	e.wake(w)
	if tu := turnOfState(e.fold()); !tu.Ended || tu.Reason != "" || fl.armed {
		t.Errorf("turn %+v, want it answered though the look failed", tu)
	}
}

// A stop the wake has not learned of when the model answers comes too late
// to keep the answer out: one offered through another process, before the
// next lease renewal, or one stored just before the wake listens. The answer
// is recorded, and the turn ends canceled all the same. It is so for every
// model call, one after a compaction too.
func TestStopTheCallDidNotLearnOf(t *testing.T) {
	for _, compacts := range []bool{false, true} {
		for _, when := range []string{"during the call", "before the wake listens"} {
			t.Run(fmt.Sprintf("%s/compacts=%v", when, compacts), func(t *testing.T) {
				e := newCompactEnv(t)
				overThreshold(e)
				if !compacts {
					e.cfg.Trigger = func(TriggerInput) bool { return false }
				}
				stop := func() {
					if _, err := e.in.Cancel(ctx, e.k, user, "stop", turnOf("m2")); err != nil {
						t.Error(err)
					}
				}
				stored := make(chan struct{})
				e.m.answer = func(int, Request) (Response, error) {
					if when == "during the call" {
						stop()
					} else {
						<-stored
					}
					return Say("late"), nil
				}
				e.offer("m2", "two")
				before := len(e.compactions())
				w := e.worker()
				if when != "during the call" {
					w.Offers = func(journal.SessionKey) (<-chan struct{}, func()) {
						stop()
						close(stored)
						return make(chan struct{}), func() {}
					}
				}
				e.wake(w)
				if ran := len(e.compactions()) > before; ran != compacts {
					t.Fatalf("a compaction ran: %v, want %v", ran, compacts)
				}
				if tu := e.fold().Turns[1]; !tu.Ended || tu.Reason != EndCanceled || len(tu.Models) != 1 {
					t.Fatalf("turn %+v, want it canceled with the answer recorded", tu)
				}
			})
		}
	}
}

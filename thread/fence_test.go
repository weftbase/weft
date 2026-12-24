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

// The format-7 fence suite on the journal engine: a call starts only
// after its intent is in the storage under a live lease (J9: an intent is
// written for every call before dispatch; the store fences a writer
// whose lease another claim took).

// A writer that lost its lease starts no side effect. A's first step
// holds an Idempotent call that waits; meanwhile A's lease lapses and B
// takes the session over and finishes the turn. When A's call returns,
// A's writes are fenced: its next step's risky call — which needs an
// intent A can no longer write — never runs.
//
// Format 8: format 7 refused the risky call in its dispatch gate
// (ErrNotDispatched); the store's fence on the intent append is the
// gate now, and the lease is the claim's, not the Session's
// (ErrLocked dropped). A's lease lapsed under it, so its wake returns
// ErrLeaseLost: a retry, which finds the turn done.
func TestLostLeaseStartsNoSideEffect(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		var charges runs
		lookup, rel := blockingTool()
		a := w.create(w.proc(), core.New(wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{Name: "wait", ID: "c1"}),
			wefttest.ToolCalls(wefttest.Call{Name: "charge", ID: "c2"}),
			wefttest.Say("from a"),
		), lookup, effect("charge", &charges, nil), core.Name("test-agent")))
		if _, err := a.Send(ctx, core.User("go")); err != nil {
			t.Fatal(err)
		}
		lost := make(chan error, 1)
		go func() { lost <- wakeOnce(ctx, a) }()
		<-rel.entered

		w.lapse()
		quick := core.Tool("wait", "answers at once", func(context.Context, struct{}) (string, error) { return "quick", nil },
			core.Idempotent(), core.NoApproval())
		b := w.open(core.New(wefttest.Script(wefttest.Say("from b")), quick, effect("charge", &charges, nil), core.Name("test-agent")))
		wakeOK(t, b)
		rel.open()
		if err := <-lost; !errors.Is(err, thread.ErrLeaseLost) {
			t.Errorf("A's wake = %v, want ErrLeaseLost: a wake whose lease lapsed under it stops and asks for a retry", err)
		}
		if charges.n() != 0 {
			t.Fatalf("A ran its risky call %d times after losing the lease", charges.n())
		}
		if got := contextTexts(b); !equalStrings(got, []string{"go", "from b"}) {
			t.Errorf("Context = %v", got)
		}
		// A may have learned it lost the lease before its call returned
		// (its wake reads the moved clock as soon as it waits): it then
		// hands its call's outcome off as attempt 1's late `unknown`, which
		// is stored and never applied over attempt 2's answer (J9).
		rs := results(t, b)["c1"]
		if r, ok := resultOf(b, "c1"); !ok || r.Content != "quick" || len(applied(rs)) != 1 || applied(rs)[0].Attempt != 2 {
			t.Errorf("the safe call reads %+v; results %+v", r, rs)
		}
	})
}

// A step whose intents the storage refuses starts nothing: the step's
// intents are one append, so neither its risky call nor its Idempotent
// sibling runs, and the writer stops. The next wake records the intents
// and runs each call once.
//
// Format 8: format 7 retried the step append, failed the risky call
// closed (ErrNotDispatched) and let the safe sibling run; here the safe
// sibling waits with it, since a step's intents are written together
// before any handler starts (J9).
func TestRefusedIntentsStartNothing(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		var lookups, charges runs
		agent := func(turns ...wefttest.Step) *core.Agent {
			return core.New(wefttest.Script(turns...), effect("lookup", &lookups, nil, core.Idempotent()), effect("charge", &charges, nil), core.Name("test-agent"))
		}
		p := w.proc()
		p.kill = func(b journal.Batch) killAt {
			if hasRecord(b, journal.KindTool, journal.PhaseIntent) {
				return crashBefore
			}
			return live
		}
		a := w.create(p, agent(wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1"}, wefttest.Call{Name: "charge", ID: "c2"})))
		if _, err := a.Send(ctx, core.User("go")); err != nil {
			t.Fatal(err)
		}
		crashWake(t, a, p)
		if lookups.n() != 0 || charges.n() != 0 {
			t.Fatalf("calls ran without their intents: lookup %d, charge %d", lookups.n(), charges.n())
		}
		w.lapse()
		b := w.open(agent(wefttest.Say("done")))
		wakeOK(t, b)
		if lookups.n() != 1 || charges.n() != 1 {
			t.Fatalf("after the next wake: lookup ran %d, charge %d times", lookups.n(), charges.n())
		}
		for _, id := range []string{"c1", "c2"} {
			if r, ok := resultOf(b, id); !ok || r.IsError {
				t.Errorf("%s reads %+v", id, r)
			}
		}
	})
}

// suspendedWake runs the wake of a session whose tool moves the store's
// clock an hour on while the wake's own timer stands still, as a
// suspended host's does; then, meanwhile runs, with the lease expired. It
// returns the Worker, the session's turn and the wake's error.
func suspendedWake(t *testing.T, meanwhile func(js journal.Store, k thread.SessionKey)) (w *thread.Worker, turn *thread.Turn, err error) {
	t.Helper()
	ctx := context.Background()
	clock := newFakeClock()
	js := memstore.New(clock.Now)
	st, err := thread.NewStorage(js, thread.InsecureDerivedKeys())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	k := thread.SessionKey{ID: "k"}
	var once sync.Once
	look := core.Tool("look", "Looks.", func(context.Context, struct{}) (string, error) {
		once.Do(func() {
			clock.Advance(time.Hour)
			meanwhile(js, k)
		})
		return "ok", nil
	}, core.Idempotent(), core.NoApproval())
	def := mustDefine(t, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "look", ID: "c1"}), wefttest.Say("one")), look, core.Name("a")))
	s := st.Session(k)
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	w = mustWorker(t, st, def)
	if turn, err = s.Send(ctx, core.User("go")); err != nil {
		t.Fatal(err)
	}
	_, err = w.Wake(ctx, k)
	return w, turn, err
}

// A wake whose lease the store's clock ended before its own timer did,
// with nobody else having claimed the session, asks for a retry: a queue
// that took it for done would drop the only message of a turn cut off.
func TestLeaseExpiredOnTheStoresClockAsksForARetry(t *testing.T) {
	ctx := context.Background()
	w, turn, err := suspendedWake(t, func(journal.Store, thread.SessionKey) {})
	if !errors.Is(err, thread.ErrLeaseLost) || errors.Is(err, journal.ErrFenced) {
		t.Fatalf("Wake = %v, want ErrLeaseLost and not journal.ErrFenced", err)
	}
	if state := stateOf(t, ctx, turn); state.Final() {
		t.Fatalf("the turn is %v: the wake was not cut off", state)
	}
	if _, err := w.Wake(ctx, thread.SessionKey{ID: "k"}); err != nil {
		t.Fatal(err)
	}
	if state := stateOf(t, ctx, turn); state != thread.TurnAnswered {
		t.Errorf("the turn after the retry = %v, want answered", state)
	}
}

// The same wake with another one holding the session by then, or with
// the session erased or deleted, is acknowledged: that wake goes on, or
// there is nothing left to do.
func TestFencedByAnotherWakeIsAcknowledged(t *testing.T) {
	ctx := context.Background()
	for name, meanwhile := range map[string]func(js journal.Store, k thread.SessionKey) error{
		"claimed": func(js journal.Store, k thread.SessionKey) error {
			_, err := js.Claim(ctx, k, "another", time.Minute, journal.ReaderRange{Lo: 1, Hi: 2})
			return err
		},
		"claimed and released": func(js journal.Store, k thread.SessionKey) error {
			l, err := js.Claim(ctx, k, "another", time.Minute, journal.ReaderRange{Lo: 1, Hi: 2})
			if err != nil {
				return err
			}
			return js.Release(ctx, k, l.Token, l.Now)
		},
		"deleted": func(js journal.Store, k thread.SessionKey) error { return js.Delete(ctx, k) },
		"erased": func(js journal.Store, k thread.SessionKey) error {
			_, _, err := js.Erase(ctx, k, journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical,
				Actor: &journal.Actor{Kind: "operator", ID: "op1"}})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := suspendedWake(t, func(js journal.Store, k thread.SessionKey) {
				if err := meanwhile(js, k); err != nil {
					t.Error(err)
				}
			}); err != nil {
				t.Errorf("Wake = %v, want an acknowledgement", err)
			}
		})
	}
}

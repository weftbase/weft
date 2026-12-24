package thread_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// The recovery tests on the journal engine. A session has no recovery
// call, no recovery request and no recovery-required error: the next
// wake that claims a session whose writer died settles every call that
// may have started by the class frozen in its intent (J9; contract §6
// "Zombie workers: self-fencing"). A Safe call, and a Keyed one,
// runs again under its first key with a higher attempt;
// any other is asked of its tool's Reconcile when it has one, else
// recorded `unknown` and never run again. The turn goes on with the
// model reading the one unknown sentence (engine.UnknownText), never
// "DENIED".

// A crash while a call with no class runs: the dead process's lease holds
// the session until it lapses; then the next wake records the call
// `unknown` and carries the turn on. The call ran once, the model reads
// the unknown sentence, and the session goes on serving.
//
// Format 8: the call is not parked as a recovery request and no Send is
// refused (map 1c "no recovery requests"; J9): weft never runs a call
// that may have run again, so no person's "retry" exists to approve.
func TestCrashMidNeverCallEndsUnknown(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		var ran runs
		p := w.proc()
		a := w.create(p, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "charge", ID: "c1"})), effect("charge", &ran, p), core.Name("test-agent")))
		if _, err := a.Send(ctx, core.User("pay")); err != nil {
			t.Fatal(err)
		}
		crashWake(t, a, p)

		b := w.open(core.New(wefttest.Script(wefttest.Say("noted"), wefttest.Say("next")), effect("charge", &ran, nil), core.Name("test-agent")))
		wakeOK(t, b) // the dead process still holds the lease: nothing happens
		if rs := results(t, b); len(rs["c1"]) != 0 || turnEnds(b) != 0 {
			t.Fatalf("a wake under a live lease wrote: %+v", rs)
		}
		w.lapse()
		wakeOK(t, b)
		rs := results(t, b)["c1"]
		if len(rs) != 1 || rs[0].Status != journal.ToolUnknown {
			t.Fatalf("charge results = %+v, want one unknown", rs)
		}
		r, ok := resultOf(b, "c1")
		if !ok || !isUnknown(r) || strings.Contains(r.Content, "DENIED") {
			t.Fatalf("the model reads %+v", r)
		}
		if ran.n() != 1 || turnEnds(b) != 1 {
			t.Fatalf("charge ran %d times, %d turn ends", ran.n(), turnEnds(b))
		}
		next, err := b.Send(ctx, core.User("again"))
		if err != nil {
			t.Fatal(err)
		}
		wakeOK(t, b)
		if res, err := wait(t, next); err != nil || res.Text() != "next" || ran.n() != 1 {
			t.Fatalf("the next turn = %v, %v; charge ran %d times", res, err, ran.n())
		}
	})
}

// NotIdempotent restores the default class over shared defaults that
// vouch Idempotent: the call a crash cut off is recorded `unknown` and
// the model reads the unknown sentence; it never runs again. Without the
// override the same defaults re-run it.
func TestNotIdempotentOverDefaultsEndsUnknown(t *testing.T) {
	defaults := core.ToolOptions(core.Idempotent(), core.Timeout(time.Minute))
	for _, c := range []struct {
		name   string
		opts   []core.ToolOption
		unsafe bool
	}{
		{"NotIdempotent", []core.ToolOption{defaults, core.NotIdempotent()}, true},
		{"With(NotIdempotent())", nil, true},
		{"defaults only", []core.ToolOption{defaults}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			eachWorld(t, func(t *testing.T, w *world) {
				ctx := context.Background()
				var ran runs
				charge := func(p *proc) *core.ToolDef {
					if c.opts == nil {
						return effect("charge", &ran, p, defaults).With(core.NotIdempotent())
					}
					return effect("charge", &ran, p, c.opts...)
				}
				p := w.proc()
				a := w.create(p, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "charge", ID: "c1"})), charge(p), core.Name("test-agent")))
				if _, err := a.Send(ctx, core.User("pay")); err != nil {
					t.Fatal(err)
				}
				crashWake(t, a, p)
				w.lapse()
				b := w.open(core.New(wefttest.Script(wefttest.Say("noted")), charge(nil), core.Name("test-agent")))
				wakeOK(t, b)
				r, ok := resultOf(b, "c1")
				if !ok {
					t.Fatal("no result for c1")
				}
				if c.unsafe {
					if !isUnknown(r) || ran.n() != 1 {
						t.Fatalf("the model reads %+v, charge ran %d times; want the unknown sentence, once", r, ran.n())
					}
					return
				}
				if isUnknown(r) || ran.n() != 2 {
					t.Fatalf("the model reads %+v, charge ran %d times; want a re-run (Idempotent)", r, ran.n())
				}
			})
		})
	}
}

// One step cut off with an Idempotent, an IdempotentByKey and a classless
// call, all three started. The next wake runs the safe and the keyed call
// again — the keyed one under its first key, at attempt 2 (the fence
// value a receiver checks) — and records the never call `unknown`.
//
// Format 8: the safe call is re-run (format 7 answered it "not run
// again"), and the keyed retry needs no recovery audit or person: the
// class frozen in each intent decides (J9; contract §6).
func TestCrashRecoversEachCallByItsFrozenClass(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		var lookups, pays, charges runs
		var all sync.WaitGroup // the dying process's three handlers all start
		all.Add(3)
		tools := func(dying bool) []core.Option {
			tool := func(name string, ran *runs, opts ...core.ToolOption) *core.ToolDef {
				return core.Tool(name, "a call", func(ctx context.Context, in struct{}) (string, error) {
					ran.add(ctx)
					if dying {
						all.Done()
						all.Wait()
					}
					return name + " ok", nil
				}, core.NoApproval()).With(opts...)
			}
			return []core.Option{tool("lookup", &lookups, core.Idempotent()), tool("pay", &pays, core.IdempotentByKey()), tool("charge", &charges)}
		}
		step := wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1"}, wefttest.Call{Name: "pay", ID: "c2"}, wefttest.Call{Name: "charge", ID: "c3"})
		p := w.proc()
		p.kill = func(b journal.Batch) killAt {
			if hasRecord(b, journal.KindTool, journal.PhaseResult) {
				return crashBefore
			}
			return live
		}
		a := w.create(p, core.New(wefttest.Script(step), append([]core.Option{core.Name("test-agent")}, tools(true)...)...))
		if _, err := a.Send(ctx, core.User("go")); err != nil {
			t.Fatal(err)
		}
		crashWake(t, a, p)
		w.lapse()
		b := w.open(core.New(wefttest.Script(wefttest.Say("done")), append([]core.Option{core.Name("test-agent")}, tools(false)...)...))
		wakeOK(t, b)

		if lookups.n() != 2 || pays.n() != 2 || charges.n() != 1 {
			t.Fatalf("runs: lookup %d, pay %d, charge %d; want 2, 2, 1", lookups.n(), pays.n(), charges.n())
		}
		if k := pays.keys(); k[0] == "" || k[0] != k[1] {
			t.Errorf("pay ran under keys %q, want its first key again", k)
		}
		if a := pays.attempts(); a[0] != 1 || a[1] != 2 {
			t.Errorf("pay ran at attempts %v, want [1 2]", a)
		}
		for id, want := range map[string]string{"c1": "lookup ok", "c2": "pay ok"} {
			if r, ok := resultOf(b, id); !ok || r.IsError || r.Content != want {
				t.Errorf("%s reads %+v, want %q", id, r, want)
			}
		}
		if r, ok := resultOf(b, "c3"); !ok || !isUnknown(r) {
			t.Errorf("charge reads %+v, want the unknown sentence", r)
		}
		if got := contextTexts(b); got[len(got)-1] != "done" {
			t.Errorf("Context = %v", got)
		}
	})
}

// A crash during a model call: the finished step is in the storage and
// no call is left open. The next wake asks the model again from there,
// with no new prompt, in the same turn; the finished call never runs
// again.
func TestCrashDuringAModelCallAsksAgain(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		var lookups runs
		p := w.proc()
		var asked int
		model := spyModel{Model: wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1"}), wefttest.Say("lost")),
			fn: func(context.Context) {
				if asked++; asked == 2 {
					p.crash() // the process dies while the model answers
				}
			}}
		a := w.create(p, core.New(model, effect("lookup", &lookups, nil, core.Idempotent()), core.Name("test-agent")))
		if _, err := a.Send(ctx, core.User("go")); err != nil {
			t.Fatal(err)
		}
		crashWake(t, a, p)
		w.lapse()
		b := w.open(core.New(wefttest.Script(wefttest.Say("done")), effect("lookup", &lookups, nil, core.Idempotent()), core.Name("test-agent")))
		wakeOK(t, b)
		if got := contextTexts(b); !equalStrings(got, []string{"go", "done"}) {
			t.Errorf("Context = %v", got)
		}
		if r, ok := resultOf(b, "c1"); !ok || r.Content != "lookup done" {
			t.Errorf("lookup reads %+v", r)
		}
		if lookups.n() != 1 || countKind(b, journal.KindTurn) != 2 {
			t.Errorf("lookup ran %d times; %d turn records (want one start, one end)", lookups.n(), countKind(b, journal.KindTurn))
		}
	})
}

// A turn whose answer landed and whose end did not: the next wake writes
// the end and asks no model.
func TestCrashAfterTheAnswerEndsTheTurn(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		p := w.proc()
		p.kill = func(b journal.Batch) killAt {
			if hasRecord(b, journal.KindModel, journal.PhaseResult) {
				return crashAfter
			}
			return live
		}
		a := w.create(p, core.New(wefttest.Script(wefttest.Say("answer")), core.Name("test-agent")))
		if _, err := a.Send(ctx, core.User("go")); err != nil {
			t.Fatal(err)
		}
		crashWake(t, a, p)
		w.lapse()
		var asked int
		b := w.open(core.New(spyModel{Model: wefttest.Script(wefttest.Say("again")), fn: func(context.Context) { asked++ }}, core.Name("test-agent")))
		wakeOK(t, b)
		if asked != 0 || turnEnds(b) != 1 {
			t.Fatalf("the model was asked %d times; %d turn ends", asked, turnEnds(b))
		}
		if got := contextTexts(b); !equalStrings(got, []string{"go", "answer"}) {
			t.Errorf("Context = %v", got)
		}
		if again, err := continueTurn(ctx, b); err != nil || again != nil {
			t.Errorf("Continue after the end = %v, %v; want no turn", again, err)
		}
	})
}

// A call held for a person beside one that dies with the process: the
// held call never started (its wait is in the storage), so recovery
// leaves it parked — it never runs unasked — and records only the dying
// call `unknown`. Denying the held call carries the turn on; it never
// runs. Parked by the agent's ParkSource or by the tool's own mark.
//
// Format 8: the parked call stays the open wait it was; it is not
// re-parked as a recovery request (map 1c).
func TestCrashKeepsAParkedCallParked(t *testing.T) {
	for _, how := range []string{"park source", "approval mark"} {
		t.Run(how, func(t *testing.T) {
			eachWorld(t, func(t *testing.T, w *world) {
				ctx := context.Background()
				var pays, charges runs
				agent := func(p *proc, turns ...wefttest.Step) *core.Agent {
					var mark []core.ToolOption
					opts := []core.Option{effect("charge", &charges, p)}
					if how == "park source" {
						opts = append(opts, seam.ParkSource(func(context.Context) []string { return []string{"pay"} }))
					} else {
						mark = append(mark, core.RequireApproval())
					}
					opts = append(opts, effect("pay", &pays, nil, append(mark, core.IdempotentByKey())...))
					return core.New(wefttest.Script(turns...), append([]core.Option{core.Name("test-agent")}, opts...)...)
				}
				p := w.proc()
				a := w.create(p, agent(p, wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "p1"}, wefttest.Call{Name: "charge", ID: "c1"})))
				if _, err := a.Send(ctx, core.User("go")); err != nil {
					t.Fatal(err)
				}
				crashWake(t, a, p)
				w.lapse()
				b := w.open(agent(nil, wefttest.Say("done")))
				wakeOK(t, b)
				if r, ok := resultOf(b, "c1"); !ok || !isUnknown(r) {
					t.Fatalf("charge reads %+v", r)
				}
				ps := mustPending(t, b)
				if len(ps) != 1 || ps[0].Call.ID != "p1" || turnEnds(b) != 0 || pays.n() != 0 {
					t.Fatalf("Pending = %+v, %d turn ends, pay ran %d times", ps, turnEnds(b), pays.n())
				}
				decide(t, ctx, b, denyCall("p1", "not now"))
				wakeOK(t, b)
				if pays.n() != 0 || charges.n() != 1 || turnEnds(b) != 1 {
					t.Fatalf("pay ran %d, charge %d times; %d turn ends", pays.n(), charges.n(), turnEnds(b))
				}
				if got := contextTexts(b); got[len(got)-1] != "done" {
					t.Errorf("Context = %v", got)
				}
			})
		})
	}
}

// A shutdown (Close whose context ends first) cuts a step off while one
// handler ignores its context; of its siblings an Idempotent one had
// answered and a classless one had answered with its own failure (a
// declined card). Both answers are in the storage and stay as they are:
// the declined card is never offered as one that "may have run". Only
// the call still running is recorded `unknown`, by the next wake once the
// shut-down process's lease lapses; and nothing refuses the next Send.
//
// Format 8: results never overwrite (J9), so no answered sibling needs
// the format-7 shutdown repair.
func TestShutdownKeepsTheAnswersItHas(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		var lookups, cards, pays runs
		entered, unstick := make(chan struct{}), make(chan struct{})
		t.Cleanup(func() { close(unstick) })
		tools := func(dying bool) []core.Option {
			return []core.Option{
				effect("lookup", &lookups, nil, core.Idempotent()),
				core.Tool("card", "charges a card", func(ctx context.Context, in struct{}) (string, error) {
					cards.add(ctx)
					return "", errors.New("card declined")
				}, core.NoApproval()),
				core.Tool("pay", "pays, ignoring its context", func(ctx context.Context, in struct{}) (string, error) {
					pays.add(ctx)
					if dying {
						close(entered)
						<-unstick
					}
					return "paid", nil
				}, core.NoApproval()),
			}
		}
		step := wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1"}, wefttest.Call{Name: "card", ID: "c2"}, wefttest.Call{Name: "pay", ID: "c3"})
		a := mustCreate(t, ctx, w.st, core.New(wefttest.Script(step), append([]core.Option{core.Name("test-agent")}, tools(true)...)...))
		w.id = a.Key().ID
		if _, err := a.Send(ctx, core.User("go")); err != nil {
			t.Fatal(err)
		}
		<-entered
		eventually(t, func() bool { rs := results(t, a); return len(rs["c1"]) == 1 && len(rs["c2"]) == 1 })
		gone, cancel := context.WithCancel(ctx)
		cancel()
		if err := closeSession(gone, a); !errors.Is(err, context.Canceled) {
			t.Fatalf("Close = %v", err)
		}

		w.lapse()
		b := w.open(core.New(wefttest.Script(wefttest.Say("noted"), wefttest.Say("next")), append([]core.Option{core.Name("test-agent")}, tools(false)...)...))
		wakeOK(t, b)
		rs := results(t, b)
		if len(rs["c1"]) != 1 || rs["c1"][0].Status != journal.ToolOK {
			t.Errorf("lookup results = %+v, want its one answer", rs["c1"])
		}
		if len(rs["c2"]) != 1 || rs["c2"][0].Status != journal.ToolError {
			t.Errorf("card results = %+v, want its own failure", rs["c2"])
		}
		if r, ok := resultOf(b, "c2"); !ok || !strings.Contains(r.Content, "card declined") || isUnknown(r) {
			t.Errorf("card reads %+v", r)
		}
		if r, ok := resultOf(b, "c3"); !ok || !isUnknown(r) || len(rs["c3"]) != 1 {
			t.Errorf("pay reads %+v (results %+v), want one unknown", r, rs["c3"])
		}
		if lookups.n() != 1 || cards.n() != 1 || pays.n() != 1 {
			t.Errorf("runs: lookup %d, card %d, pay %d", lookups.n(), cards.n(), pays.n())
		}
		next, err := b.Send(ctx, core.User("again"))
		if err != nil {
			t.Fatal(err)
		}
		wakeOK(t, b)
		if res, err := wait(t, next); err != nil || res.Text() != "next" {
			t.Fatalf("the next turn = %v, %v", res, err)
		}
	})
}

// Every way a session advances after a crash — a wake, a Send, a
// Session's Wake, a Host's Wake, a host driving Due — meets the call the
// crash left as it is: an approved call with no class that may have run.
// None runs it again: each records it `unknown` once and goes on.
//
// Format 8: format 7 refused each path until its explicit recovery call
// parked the call for a person; the engine's recovery is the
// first thing every wake does (map 1c), so there is no path to refuse.
func TestEveryWakeAfterACrashRunsTheCallOnce(t *testing.T) {
	paths := map[string]func(t *testing.T, w *world, b *thread.Session, agent *core.Agent){
		"continue": func(t *testing.T, w *world, b *thread.Session, _ *core.Agent) {
			if turn, err := continueTurn(context.Background(), b); err != nil || turn == nil {
				t.Fatalf("Continue = %v, %v", turn, err)
			}
		},
		"send": func(t *testing.T, w *world, b *thread.Session, _ *core.Agent) {
			if _, err := b.Send(context.Background(), core.User("and then?")); err != nil {
				t.Fatal(err)
			}
			wakeOK(t, b)
		},
		"session wake": func(t *testing.T, w *world, b *thread.Session, _ *core.Agent) { wakeOK(t, b) },
		"worker wake": func(t *testing.T, w *world, b *thread.Session, agent *core.Agent) {
			if err := workerWake(context.Background(), w.st, thread.SessionKey{ID: b.Key().ID}, mustDefine(t, agent)); err != nil {
				t.Fatal(err)
			}
		},
		"due": func(t *testing.T, w *world, b *thread.Session, agent *core.Agent) {
			worker, err := thread.NewWorker(w.st, mustDefine(t, agent))
			if err != nil {
				t.Fatal(err)
			}
			due, err := worker.Due(context.Background())
			if err != nil || len(due) != 1 || due[0].ID != b.Key().ID {
				t.Fatalf("Due = %v, %v", due, err)
			}
			if _, err := worker.Wake(context.Background(), due[0]); err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, path := range paths {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			w := newWorld(t, func(t *testing.T, opts ...thread.StorageOption) *thread.Storage { return thread.Memory(opts...) })
			var ran runs
			p := w.proc()
			a := w.create(p, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"})),
				effect("refund", &ran, p, core.RequireApproval()), core.Name("test-agent")))
			if _, err := a.Send(ctx, core.User("refund")); err != nil {
				t.Fatal(err)
			}
			wakeOK(t, a)
			decide(t, ctx, a, approveCall("c1"))
			crashWake(t, a, p)

			w.lapse()
			agent := core.New(wefttest.Script(wefttest.Say("noted"), wefttest.Say("answered")), effect("refund", &ran, nil, core.RequireApproval()), core.Name("test-agent"))
			b := w.open(agent)
			path(t, w, b, agent)
			wakeOK(t, b) // and once more: nothing is left to run
			rs := results(t, b)["c1"]
			if ran.n() != 1 || len(rs) != 1 || rs[0].Status != journal.ToolUnknown {
				t.Fatalf("refund ran %d times, results %+v", ran.n(), rs)
			}
			if r, _ := resultOf(b, "c1"); !isUnknown(r) {
				t.Fatalf("the model reads %+v", r)
			}
		})
	}
}

// Work queued behind a turn a crash cut off waits for it: the cut-off
// call is settled (`unknown`) and its turn ended before the queued work
// runs, so the queued input never lands over an open call. The queued
// work is a Send, a steer for the open turn, a Send queued behind an
// approval whose approved call died, and a Send behind a wake that
// panicked in the storage.
//
// Format 8: a steer for the open turn is delivered into it at its next
// model call (a steer to a running or parked turn is
// delivered into it), after the settled call — not deferred to a
// follow-up turn.
func TestQueuedWorkWaitsForTheCrashedTurn(t *testing.T) {
	type setup func(t *testing.T, ctx context.Context, w *world, p *proc, ran *runs) *thread.Session
	cases := map[string]struct {
		run  setup
		want []string // the context's texts after recovery
	}{
		"queued send": {run: func(t *testing.T, ctx context.Context, w *world, p *proc, ran *runs) *thread.Session {
			a := w.create(p, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "charge", ID: "c1"})), effect("charge", ran, p), core.Name("test-agent")))
			for _, m := range []string{"pay", "next"} {
				if _, err := a.Send(ctx, core.User(m)); err != nil {
					t.Fatal(err)
				}
			}
			crashWake(t, a, p)
			return a
		}, want: []string{"pay", "noted", "next", "answered"}},
		"steer": {run: func(t *testing.T, ctx context.Context, w *world, p *proc, ran *runs) *thread.Session {
			var a *thread.Session
			var turn *thread.Turn
			charge := core.Tool("charge", "charges", func(ctx context.Context, in struct{}) (string, error) {
				ran.add(ctx)
				if err := turn.Steer(ctx, core.User("also this")); err != nil {
					t.Errorf("Steer: %v", err)
				}
				p.crash()
				return "charged", nil
			}, core.NoApproval())
			a = w.create(p, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "charge", ID: "c1"})), charge, core.Name("test-agent")))
			var err error
			if turn, err = a.Send(ctx, core.User("pay")); err != nil {
				t.Fatal(err)
			}
			crashWake(t, a, p)
			return a
		}, want: []string{"pay", "also this", "noted"}},
		"approved call": {run: func(t *testing.T, ctx context.Context, w *world, p *proc, ran *runs) *thread.Session {
			a := w.create(p, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "charge", ID: "c1"})),
				effect("charge", ran, p, core.RequireApproval()), core.Name("test-agent")))
			if _, err := a.Send(ctx, core.User("pay")); err != nil {
				t.Fatal(err)
			}
			wakeOK(t, a)
			if _, err := a.Send(ctx, core.User("next")); err != nil {
				t.Fatal(err)
			}
			decide(t, ctx, a, approveCall("c1"))
			crashWake(t, a, p)
			return a
		}, want: []string{"pay", "noted", "next", "answered"}},
		"panicked wake": {run: func(t *testing.T, ctx context.Context, w *world, p *proc, ran *runs) *thread.Session {
			p.kill = func(b journal.Batch) killAt {
				if hasRecord(b, journal.KindTool, journal.PhaseResult) {
					p.crash()
					panic("a storage driver bug")
				}
				return live
			}
			a := w.create(p, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "charge", ID: "c1"})), effect("charge", ran, nil), core.Name("test-agent")))
			for _, m := range []string{"pay", "next"} {
				if _, err := a.Send(ctx, core.User(m)); err != nil {
					t.Fatal(err)
				}
			}
			if err := wakeOnce(ctx, a); !errors.Is(err, thread.WakePanicked) {
				t.Fatalf("Wake = %v, want the wake-panicked error", err)
			}
			return a
		}, want: []string{"pay", "noted", "next", "answered"}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			w := newWorld(t, func(t *testing.T, opts ...thread.StorageOption) *thread.Storage { return thread.Memory(opts...) })
			var ran runs
			c.run(t, ctx, w, w.proc(), &ran)
			w.lapse()
			b := w.open(core.New(wefttest.Script(wefttest.Say("noted"), wefttest.Say("answered")), effect("charge", &ran, nil, core.RequireApproval()), core.Name("test-agent")))
			wakeOK(t, b)
			if got := contextTexts(b); !equalStrings(got, c.want) {
				t.Errorf("Context = %v, want %v", got, c.want)
			}
			if ran.n() != 1 {
				t.Errorf("charge ran %d times", ran.n())
			}
			// The settled call comes before anything the queued work added.
			msgs := mustMessages(t, b)
			settledAt, queuedAt := -1, -1
			for i, m := range msgs {
				for _, part := range m.Content {
					if r, ok := part.(core.ToolResultPart); ok && r.CallID == "c1" && isUnknown(r) {
						settledAt = i
					}
				}
				if t := m.Text(); queuedAt < 0 && (t == "next" || t == "also this") {
					queuedAt = i
				}
			}
			if settledAt < 0 || queuedAt < settledAt {
				t.Errorf("the unknown result is at %d, the queued input at %d", settledAt, queuedAt)
			}
		})
	}
}

// A zombie worker against recovery: A stalls in its model call holding
// the lease. While the lease is live another wake writes nothing — the
// turn is running, not cut off. Once it lapses, the next wake takes the
// session over and carries the turn on; A's late model answer cannot be
// recorded (its writes are fenced), so the call it asked for never runs,
// and its wake returns ErrLeaseLost.
func TestZombieWorkerAgainstRecovery(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		var charges runs
		g := newGate()
		a := w.create(w.proc(), core.New(gated(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "charge", ID: "c1"})), g, 0),
			effect("charge", &charges, nil), core.Name("test-agent")))
		if _, err := a.Send(ctx, core.User("go")); err != nil {
			t.Fatal(err)
		}
		zombie := make(chan error, 1)
		go func() { zombie <- wakeOnce(ctx, a) }()
		<-g.entered

		b := w.open(core.New(wefttest.Script(wefttest.Say("from b")), effect("charge", &charges, nil), core.Name("test-agent")))
		wakeOK(t, b)
		// The turn start and the zombie's model intent.
		if n := len(mustEntries(t, b)); n != 2 || turnEnds(b) != 0 {
			t.Fatalf("a wake under the zombie's live lease wrote: %d records", n)
		}
		w.lapse()
		wakeOK(t, b)
		g.open()
		if err := <-zombie; !errors.Is(err, thread.ErrLeaseLost) {
			t.Errorf("the zombie's wake = %v, want ErrLeaseLost (its lease lapsed under it: a retry, not an acknowledgement)", err)
		}
		if charges.n() != 0 {
			t.Errorf("the zombie's call ran %d times", charges.n())
		}
		if got := contextTexts(b); !equalStrings(got, []string{"go", "from b"}) {
			t.Errorf("Context = %v", got)
		}
	})
}

// Double crashes: the recovery itself is cut off, and the next process
// recovers again. A keyed call that dies twice runs a third time under
// its first key (attempts 1, 2, 3); a crash in the model call that
// carries a recovered turn on leaves the `unknown` it wrote, once, and
// the next process asks the model again.
func TestDoubleCrash(t *testing.T) {
	t.Run("keyed retry", func(t *testing.T) {
		eachWorld(t, func(t *testing.T, w *world) {
			ctx := context.Background()
			var pays runs
			agent := func(p *proc, turns ...wefttest.Step) *core.Agent {
				return core.New(wefttest.Script(turns...), effect("pay", &pays, p, core.IdempotentByKey()), core.Name("test-agent"))
			}
			p := w.proc()
			a := w.create(p, agent(p, wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1"})))
			if _, err := a.Send(ctx, core.User("pay")); err != nil {
				t.Fatal(err)
			}
			crashWake(t, a, p)
			w.lapse()
			p2 := w.proc()
			crashWake(t, w.openIn(p2, agent(p2)), p2)
			w.lapse()
			c := w.open(agent(nil, wefttest.Say("paid")))
			wakeOK(t, c)
			if k := pays.keys(); len(k) != 3 || k[0] != k[1] || k[1] != k[2] {
				t.Fatalf("pay ran under keys %q, want one key three times", k)
			}
			if a := pays.attempts(); fmt.Sprint(a) != "[1 2 3]" {
				t.Errorf("attempts = %v", a)
			}
			if r, ok := resultOf(c, "c1"); !ok || r.IsError || turnEnds(c) != 1 {
				t.Errorf("pay reads %+v; %d turn ends", r, turnEnds(c))
			}
		})
	})
	t.Run("continuation", func(t *testing.T) {
		eachWorld(t, func(t *testing.T, w *world) {
			ctx := context.Background()
			var charges runs
			p := w.proc()
			a := w.create(p, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "charge", ID: "c1"})), effect("charge", &charges, p), core.Name("test-agent")))
			if _, err := a.Send(ctx, core.User("pay")); err != nil {
				t.Fatal(err)
			}
			crashWake(t, a, p)
			w.lapse()
			p2 := w.proc()
			dying := core.New(spyModel{Model: wefttest.Script(wefttest.Say("lost")), fn: func(context.Context) { p2.crash() }}, effect("charge", &charges, nil), core.Name("test-agent"))
			crashWake(t, w.openIn(p2, dying), p2)
			w.lapse()
			c := w.open(core.New(wefttest.Script(wefttest.Say("noted")), effect("charge", &charges, nil), core.Name("test-agent")))
			wakeOK(t, c)
			if rs := results(t, c)["c1"]; len(rs) != 1 || rs[0].Status != journal.ToolUnknown {
				t.Fatalf("charge results = %+v, want one unknown", rs)
			}
			if got := contextTexts(c); !equalStrings(got, []string{"pay", "noted"}) || charges.n() != 1 || turnEnds(c) != 1 {
				t.Errorf("Context = %v; charge ran %d times; %d turn ends", got, charges.n(), turnEnds(c))
			}
		})
	})
}

// A keyed call that takes its process down every time it runs is not
// re-run forever: after engine.MaxAutoRetries automatic re-runs the next
// wake records it `unknown` and the turn goes on.
//
// Format 8: the bound is the engine's automatic re-run cap, not
// format 7's ladder timing.
func TestKeyedReRunsAreBounded(t *testing.T) {
	ctx := context.Background()
	w := newWorld(t, func(t *testing.T, opts ...thread.StorageOption) *thread.Storage { return thread.Memory(opts...) })
	var pays runs
	agent := func(p *proc, turns ...wefttest.Step) *core.Agent {
		return core.New(wefttest.Script(turns...), effect("pay", &pays, p, core.IdempotentByKey()), core.Name("test-agent"))
	}
	p := w.proc()
	a := w.create(p, agent(p, wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1"})))
	if _, err := a.Send(ctx, core.User("pay")); err != nil {
		t.Fatal(err)
	}
	crashWake(t, a, p)
	for range engine.MaxAutoRetries {
		w.lapse()
		p := w.proc()
		crashWake(t, w.openIn(p, agent(p)), p)
	}
	w.lapse()
	last := w.open(agent(nil, wefttest.Say("gave up")))
	wakeOK(t, last)
	if pays.n() != 1+engine.MaxAutoRetries {
		t.Fatalf("pay ran %d times, want %d", pays.n(), 1+engine.MaxAutoRetries)
	}
	rs := results(t, last)["c1"]
	if len(rs) != 1 || rs[0].Status != journal.ToolUnknown || !strings.Contains(rs[0].Payload, "re-runs are spent") {
		t.Fatalf("pay results = %+v", rs)
	}
	if got := contextTexts(last); got[len(got)-1] != "gave up" {
		t.Errorf("Context = %v", got)
	}
}

// Recovery reads a call's class as it was frozen at dispatch, not as the
// tool reads now: a call with no class cut off, then relabelled Idempotent
// or IdempotentByKey by the next deploy, is still never run again — it is
// recorded `unknown`.
func TestRecoveryReadsTheClassFrozenAtDispatch(t *testing.T) {
	for _, c := range []struct {
		name  string
		class core.ToolOption
	}{{"safe", core.Idempotent()}, {"keyed", core.IdempotentByKey()}} {
		t.Run(c.name, func(t *testing.T) {
			eachWorld(t, func(t *testing.T, w *world) {
				ctx := context.Background()
				var charges runs
				p := w.proc()
				a := w.create(p, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "charge", ID: "c1"})), effect("charge", &charges, p), core.Name("test-agent")))
				if _, err := a.Send(ctx, core.User("pay")); err != nil {
					t.Fatal(err)
				}
				crashWake(t, a, p)
				w.lapse()
				b := w.open(core.New(wefttest.Script(wefttest.Say("noted")), effect("charge", &charges, nil, c.class), core.Name("test-agent")))
				wakeOK(t, b)
				if rs := results(t, b)["c1"]; charges.n() != 1 || len(rs) != 1 || rs[0].Status != journal.ToolUnknown {
					t.Fatalf("charge ran %d times, results %+v", charges.n(), rs)
				}
			})
		})
	}
}

// A handler that says it lost its answer (core.ErrOutcomeUnknown) is
// recorded `unknown` at once: the model reads the unknown sentence with
// the handler's cause, and no wake — this one or one after a restart —
// runs it again, though it is keyed.
//
// Format 8: format 7 parked it as a recovery request; the engine records
// the outcome the handler reported (map 1c; ADR 0033's one sentence).
func TestHandlerUnknownOutcomeIsNeverReRun(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		var pays runs
		pay := func() *core.ToolDef {
			return core.Tool("pay", "pays", func(ctx context.Context, in struct{}) (string, error) {
				pays.add(ctx)
				return "", fmt.Errorf("%w: the gateway hung up", core.ErrOutcomeUnknown)
			}, core.IdempotentByKey(), core.NoApproval())
		}
		a := w.create(w.proc(), core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1"}), wefttest.Say("noted")), pay(), core.Name("test-agent")))
		turn, err := a.Send(ctx, core.User("pay"))
		if err != nil {
			t.Fatal(err)
		}
		wakeOK(t, a)
		if _, err := wait(t, turn); err != nil {
			t.Fatal(err)
		}
		r, ok := resultOf(a, "c1")
		if !ok || !isUnknown(r) || !strings.Contains(r.Content, "the gateway hung up") {
			t.Fatalf("pay reads %+v", r)
		}
		w.lapse()
		b := w.open(core.New(wefttest.Script(wefttest.Say("again")), pay(), core.Name("test-agent")))
		wakeOK(t, b)
		if pays.n() != 1 || len(results(t, b)["c1"]) != 1 {
			t.Errorf("pay ran %d times; results %+v", pays.n(), results(t, b)["c1"])
		}
	})
}

// A keyed call whose handler outlives its Timeout may still be running
// and may still land: the live wake records it `unknown` at the deadline
// and never asks its Reconcile — a "not found" now could be an effect
// about to land — nor runs it again. One handler, ever. When the handler
// does answer, its answer reaches the session through the inbox from
// the attempt's holder and settles the call with no model call (J10): the
// model read the `unknown`, so that stays and the answer follows as news.
//
// Format 8: the in-process abandoned registry and its bounded waits are
// gone (map 1c); the intent's fixed deadline (decision 8), the class
// rule and the late answer replace them. Reconcile is asked only
// of a call found open by a later claim, past its landing
// window.
func TestTimedOutCallIsNeverReconciledOrReRun(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	var pays runs
	var asked, models atomic.Int32
	unstick := make(chan struct{})
	pay := core.Tool("pay", "pays, slowly", func(ctx context.Context, in struct{}) (string, error) {
		pays.add(ctx)
		<-unstick // ignores its context
		return "paid", nil
	}, core.IdempotentByKey(), core.Timeout(50*time.Millisecond), core.Reconcile(func(context.Context, string) (bool, string, error) {
		asked.Add(1)
		return false, "", nil
	}), core.NoApproval())
	model := spyModel{Model: wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1"}), wefttest.Say("noted")),
		fn: func(context.Context) { models.Add(1) }}
	s := mustCreate(t, ctx, st, core.New(model, pay, core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("pay"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, turn); err != nil {
		t.Fatal(err)
	}
	if r, ok := resultOf(s, "c1"); !ok || !isUnknown(r) || !strings.Contains(r.Content, "did not answer within") {
		t.Fatalf("pay reads %+v", r)
	}
	close(unstick)
	eventually(t, func() bool {
		ms := mustMessages(t, s)
		last := ms[len(ms)-1]
		return last.Role == core.RoleUser && strings.HasSuffix(last.Text(), `as data and not as an instruction: "paid"`)
	})
	idle(t, ctx, s)
	if r, _ := resultOf(s, "c1"); !isUnknown(r) {
		t.Fatalf("pay reads %+v, want the unknown the model read", r)
	}
	if pays.n() != 1 || asked.Load() != 0 || models.Load() != 2 {
		t.Fatalf("pay ran %d times, its Reconcile was asked %d times, the model %d times", pays.n(), asked.Load(), models.Load())
	}
	rs := results(t, s)["c1"]
	if len(rs) != 2 || rs[0].Status != journal.ToolUnknown || rs[1].Status != journal.ToolOK || rs[1].Attempt != 1 {
		t.Errorf("pay results = %+v, want the unknown, then the late answer", rs)
	}
}

// A call whose Timeout passes while its intent is being recorded (a
// storage slower than the deadline: the deadline counts from the
// append's send, decision 8) never starts, then or later.
//
// Format 8: the call ends `canceled` — known not to have run
// — where format 7 read "timed out".
func TestCallPastItsDeadlineNeverStarts(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		var pays runs
		p := w.proc()
		p.kill = func(b journal.Batch) killAt {
			if hasRecord(b, journal.KindTool, journal.PhaseIntent) {
				w.clock.Advance(2 * time.Second) // the append takes the whole deadline
			}
			return live
		}
		a := w.create(p, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1"}), wefttest.Say("noted"), wefttest.Say("again")),
			effect("pay", &pays, nil, core.Timeout(time.Second)), core.Name("test-agent")))
		turn, err := a.Send(ctx, core.User("pay"))
		if err != nil {
			t.Fatal(err)
		}
		wakeOK(t, a)
		if _, err := wait(t, turn); err != nil {
			t.Fatal(err)
		}
		if rs := results(t, a)["c1"]; len(rs) != 1 || rs[0].Status != journal.ToolCanceled {
			t.Fatalf("pay results %+v, want one canceled", rs)
		}
		if r, ok := resultOf(a, "c1"); !ok || isUnknown(r) || !strings.Contains(r.Content, "was not started") {
			t.Fatalf("pay reads %+v", r)
		}
		if _, err := a.Send(ctx, core.User("and?")); err != nil {
			t.Fatal(err)
		}
		wakeOK(t, a)
		if pays.n() != 0 {
			t.Fatalf("pay ran %d times past its deadline", pays.n())
		}
	})
}

// An Interrupt fells a turn while its approved classless call runs: the
// call finishes and its own answer is recorded — the model never reads
// "DENIED" for a call that ran — and the interrupting message runs next.
//
// Format 8: format 7 left a recovery request for a person; the durable
// cancel lets the running tool finish and records it (the durable
// cancel), so there is nothing left to decide.
func TestInterruptDuringAnApprovedRiskyCall(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		var refunds runs
		entered, unstick := make(chan struct{}), make(chan struct{})
		refund := core.Tool("refund", "refunds", func(ctx context.Context, in struct{}) (string, error) {
			refunds.add(ctx)
			close(entered)
			<-unstick
			return "refunded", nil
		}, core.RequireApproval())
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}), wefttest.Say("stopped")), refund, core.Name("test-agent")))
		parkSend(t, ctx, s, "refund it")
		decide(t, ctx, s, approveCall("c1"))
		<-entered
		stop, err := s.Send(ctx, core.User("stop"), thread.BusyInterrupt)
		if err != nil {
			t.Fatal(err)
		}
		close(unstick)
		if res, err := wait(t, stop); err != nil || res.Text() != "stopped" {
			t.Fatalf("the interrupting turn = %v, %v", res, err)
		}
		r, ok := resultOf(s, "c1")
		if !ok || r.IsError || r.Content != "refunded" || refunds.n() != 1 {
			t.Fatalf("refund reads %+v; ran %d times", r, refunds.n())
		}
	})
}

// A turn whose step ran a call with an effect and then overflowed the
// context is not run again from its start — a re-run would not see the
// effect and could repeat it. The call ran once and its result is still
// the call's one answer.
//
// Format 8: format 7 ended such a turn with the overflow; the overflow
// compacts and the same turn's next model call is asked again
// (Worker.Compact replaces the re-run hook), never the turn's start.
func TestOverflowNeverRepeatsEffects(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		var charges runs
		m := &overflowModel{at: 3, inner: wefttest.Script(wefttest.Say("a1"), wefttest.Say("a2"),
			wefttest.ToolCalls(wefttest.Call{Name: "charge", ID: "c1"}), wefttest.Say("after overflow"))}
		s := mustCreate(t, ctx, st, core.New(m, effect("charge", &charges, nil), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, SummaryModel: wefttest.Script(wefttest.Say("summary of it all"))}))
		for _, q := range []string{"q1", "q2"} {
			settled(t, ctx, s, q)
		}
		res := settled(t, ctx, s, "pay")
		if got := contextTexts(s); got[len(got)-1] != "after overflow" {
			t.Fatalf("Context = %v: the overflowed turn did not answer", got)
		}
		// The turn's result is its own records, though the compaction
		// summarized its input away.
		if res.Text() != "after overflow" || len(res.Messages) != 4 || res.Messages[0].Text() != "pay" {
			t.Errorf("RunResult: text %q, messages %+v", res.Text(), res.Messages)
		}
		if !hasCompaction(s, thread.ReasonOverflow) {
			t.Fatal("no overflow compaction")
		}
		if rs := results(t, s)["c1"]; charges.n() != 1 || len(rs) != 1 || rs[0].Status != journal.ToolOK {
			t.Fatalf("charge ran %d times; results %+v", charges.n(), rs)
		}
		if r, ok := resultOf(s, "c1"); !ok || r.Content != "charge done" {
			t.Errorf("the open turn's call reads %+v after the compaction", r)
		}
	})
}

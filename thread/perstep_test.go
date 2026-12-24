package thread_test

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// The format-7 per-step suite on the journal engine: every model answer
// and every tool result is its own record, appended as it happens (J9),
// so a crash mid-turn loses nothing recorded and the transcript is built
// from the records alone. Format 8 has no turn-end batch that rewrites a
// tail and no LateSteps on a turn entry: TestPerStepFailedTailRewritten
// and TestPerStepCleanTurnRecordsNoLateSteps have no subject left.

// toolTurn is the transcript of one lookup turn: the prompt, the call,
// its answer, the reply.
func toolTurn() []core.Message {
	return []core.Message{
		core.User("go"),
		{Role: core.RoleAssistant, Content: []core.Part{core.ToolCallPart{ID: "c1", Name: "lookup", Args: json.RawMessage(`{}`)}}},
		{Role: core.RoleTool, Content: []core.Part{core.ToolResultPart{CallID: "c1", Name: "lookup", Content: "lookup done"}}},
		{Role: core.RoleAssistant, Content: []core.Part{core.TextPart{Text: "done"}}},
	}
}

// sameTranscript reports whether got is want, message by message: role
// and parts (a provider's signature included), nothing else.
func sameTranscript(got, want []core.Message) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i].Role != want[i].Role || !reflect.DeepEqual(got[i].Content, want[i].Content) {
			return false
		}
	}
	return true
}

// The records a turn leaves are its messages exactly, each once: one
// model record per model answer (its parts, a reasoning signature
// included), one result per call, and the context and the turn's
// RunResult read them back unchanged.
func TestPerStepRecordsEqualRunResult(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		var lookups runs
		script := wefttest.Script(wefttest.Think("let me look", wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1"})), wefttest.Say("done"))
		s := mustCreate(t, ctx, st, core.New(script, effect("lookup", &lookups, nil, core.Idempotent()), core.Name("test-agent")))
		turn, err := s.Send(ctx, core.User("go"))
		if err != nil {
			t.Fatal(err)
		}
		res, err := wait(t, turn)
		if err != nil {
			t.Fatal(err)
		}
		if n, m := countPhase(s, journal.KindModel, journal.PhaseResult), len(results(t, s)["c1"]); n != 2 || m != 1 {
			t.Fatalf("%d model results, %d tool results; want 2 and 1", n, m)
		}
		msgs := mustMessages(t, s)
		if !reflect.DeepEqual(res.Messages, msgs) {
			t.Errorf("RunResult.Messages = %+v\nContext = %+v", res.Messages, msgs)
		}
		if len(msgs) != 4 {
			t.Fatalf("Context holds %d messages, want 4: %+v", len(msgs), msgs)
		}
		var thought bool
		for _, p := range msgs[1].Content {
			if r, ok := p.(core.ReasoningPart); ok && r.Text == "let me look" {
				thought = true
			}
		}
		if !thought {
			t.Errorf("the reasoning part is not kept: %+v", msgs[1].Content)
		}
		reread := reopen(t, ctx, st, s)
		if !reflect.DeepEqual(mustMessages(t, reread), msgs) {
			t.Errorf("reread Context = %+v", mustMessages(t, reread))
		}
	})
}

// Mid-turn, the steps already taken are durable: another handle on the
// same file (another process's view) reads the first step's call and
// answer while the turn is still blocked in its second.
func TestPerStepDurableWhileRunning(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "s.db")
	tool, rel := blockingTool()
	var lookups runs
	s := mustCreate(t, ctx, sqliteAt(t, path), core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1"}),
		wefttest.ToolCalls(wefttest.Call{Name: "wait", ID: "c2"}),
		wefttest.Say("done"),
	), effect("lookup", &lookups, nil, core.Idempotent()), tool, core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	<-rel.entered
	other := mustOpenManual(t, ctx, sqliteAt(t, path), s.Key().ID, core.New(wefttest.Script(), core.Name("test-agent")))
	if r, ok := resultOf(other, "c1"); !ok || r.Content != "lookup done" {
		t.Errorf("the other handle reads the first step's answer as %+v", r)
	}
	if n := countPhase(other, journal.KindModel, journal.PhaseResult); n != 2 || turnEnds(other) != 0 {
		t.Errorf("the other handle reads %d model results, %d turn ends; want 2 and 0", n, turnEnds(other))
	}
	rel.open()
	if _, err := wait(t, turn); err != nil {
		t.Fatal(err)
	}
}

// Records a caller adds while a turn runs — a label, a steer — land
// between the turn's steps without changing them: every step message is
// in the context once, in order.
func TestPerStepRecordsBetweenSteps(t *testing.T) {
	for _, between := range []string{"label", "steer"} {
		t.Run(between, func(t *testing.T) {
			ctx := context.Background()
			var s *thread.Session
			var turn *thread.Turn
			lookup := core.Tool("lookup", "looks up", func(ctx context.Context, in struct{}) (string, error) {
				var err error
				if between == "label" {
					err = s.Label(ctx, mustLeaf(t, s), "mid-turn")
				} else {
					err = turn.Steer(ctx, core.User("also"))
				}
				if err != nil {
					t.Errorf("%s: %v", between, err)
				}
				return "lookup done", nil
			}, core.Idempotent(), core.NoApproval())
			s = mustCreateManual(t, ctx, thread.Memory(), core.New(wefttest.Script(
				wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1"}), wefttest.Say("done")), lookup, core.Name("test-agent")))
			var err error
			if turn, err = s.Send(ctx, core.User("go")); err != nil {
				t.Fatal(err)
			}
			wakeOK(t, s) // the handler reads turn: wake once it is set
			if _, err := wait(t, turn); err != nil {
				t.Fatal(err)
			}
			want := toolTurn()
			if between == "steer" {
				want = append(want[:3:3], core.User("also"), want[3])
			}
			if got := mustMessages(t, s); !sameTranscript(got, want) {
				t.Errorf("Context = %+v\nwant %+v", got, want)
			}
		})
	}
}

// Whichever single append of a tool turn the storage never takes — the
// process dies before it lands — the next wake carries the turn on and
// the context is the turn's transcript exactly: no message lost, none
// written twice, none out of order; the call answered once (an Idempotent
// call whose answer was lost runs again).
//
// Format 8: format 7 kept the turn going past a refused step append
// (LateSteps) and failed the turn on a refused end (ErrNotPersisted); a
// refused append stops the writer (C-9: its outcome is unknown) and the
// next claim goes on from the records.
func TestPerStepOneLostAppendLosesAndDuplicatesNothing(t *testing.T) {
	const appends = 6 // turn start, model, intent, result, model, turn end
	for n := 1; n <= appends; n++ {
		t.Run(fmt.Sprint("append ", n), func(t *testing.T) {
			eachWorld(t, func(t *testing.T, w *world) {
				ctx := context.Background()
				var lookups runs
				agent := func() *core.Agent {
					return core.New(&reactModel{}, effect("lookup", &lookups, nil, core.Idempotent()), core.Name("test-agent"))
				}
				p := w.proc()
				seen := 0
				p.kill = func(journal.Batch) killAt {
					if seen++; seen == n {
						return crashBefore
					}
					return live
				}
				a := w.create(p, agent())
				if _, err := a.Send(ctx, core.User("go")); err != nil {
					t.Fatal(err)
				}
				crashWake(t, a, p)
				w.lapse()
				b := w.open(agent())
				wakeOK(t, b)
				if got := mustMessages(t, b); !sameTranscript(got, toolTurn()) {
					t.Errorf("Context = %+v", got)
				}
				if rs := results(t, b)["c1"]; len(rs) != 1 || turnEnds(b) != 1 {
					t.Errorf("results %+v, %d turn ends", rs, turnEnds(b))
				}
				if n := lookups.n(); n < 1 || n > 2 {
					t.Errorf("lookup ran %d times", n)
				}
			})
		})
	}
}

// A provider that reuses a call id across steps (c1 twice): each step's
// call has a key of its own (J2: the step id is part of the key), and a
// crash in the second runs it again under the second step's key, never
// the first's.
func TestRepeatedCallIDsAcrossSteps(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		var pays runs
		p := w.proc()
		dying := core.Tool("pay", "pays", func(ctx context.Context, in struct{}) (string, error) {
			pays.add(ctx)
			if pays.n() == 2 {
				p.crash()
			}
			return "paid", nil
		}, core.IdempotentByKey(), core.NoApproval())
		a := w.create(p, core.New(wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1"}),
			wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1"}),
		), dying, core.Name("test-agent")))
		if _, err := a.Send(ctx, core.User("pay twice")); err != nil {
			t.Fatal(err)
		}
		crashWake(t, a, p)
		w.lapse()
		b := w.open(core.New(wefttest.Script(wefttest.Say("paid twice")), effect("pay", &pays, nil, core.IdempotentByKey()), core.Name("test-agent")))
		wakeOK(t, b)
		k := pays.keys()
		if len(k) != 3 || k[0] == "" || k[0] == k[1] || k[1] != k[2] {
			t.Fatalf("pay ran under keys %q: want two keys, the second one twice", k)
		}
		if a := pays.attempts(); a[2] != 2 {
			t.Errorf("attempts = %v", a)
		}
		if rs := results(t, b)["c1"]; len(rs) != 2 {
			t.Errorf("results for c1 = %+v, want one per step", rs)
		}
	})
}

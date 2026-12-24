package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

const turnEndEvent = "weft.thread.turn.end"

// wantEnd checks r is the end of turn id: its state, reason and cause
// codes, and nothing beside the ids of the record.
func wantEnd(t *testing.T, r capturedRec, id, state, reason string, causes ...string) {
	t.Helper()
	wantAttrs(t, r, map[string]string{"weft.record": "thread", "weft.content": "none", "weft.run.id": id, "weft.session.id": "s1"})
	want := map[string]any{"kind": "turn.end", "session": "s1", "state": state, "reason": nil}
	if reason != "" {
		want["reason"] = reason
	}
	wantBody(t, r, want)
	var got []string
	if cs, ok := r.body["causes"].([]any); ok {
		for _, c := range cs {
			got = append(got, c.(string))
		}
	}
	if !slices.Equal(got, causes) {
		t.Errorf("causes %v, want %v", r.body["causes"], causes)
	}
	for k := range r.body {
		if !slices.Contains([]string{"kind", "session", "at", "entry", "state", "reason", "causes"}, k) {
			t.Errorf("the record holds %s = %v", k, r.body[k])
		}
	}
}

// TestObserveTurnEndReasons: every reason a turn's end record can hold
// is one weft.thread.turn.end in the words of thread.TurnState, one this
// build does not write (first_call_failed) included, without the text of
// the payload.
func TestObserveTurnEndReasons(t *testing.T) {
	for _, c := range []struct {
		reason, state string
		causes        []string
	}{
		{"", "answered", nil},
		{EndModelError, "failed", []string{"stream_idle", "retry_after_too_long"}},
		{EndMaxSteps, "failed", nil},
		{EndUsageLimit, "failed", nil},
		{EndLoopDetected, "failed", nil},
		{EndModelRetries, "failed", nil},
		{EndRestartLimit, "failed", nil},
		{"first_call_failed", "failed", nil},
		{EndCanceled, "canceled", nil},
	} {
		t.Run(c.state+" "+c.reason, func(t *testing.T) {
			b := (&jb{}).turn()
			b.add(journal.KindTurn, journal.PhaseEnd, "", 0, journal.FlagCritical,
				journal.TurnEndHead{TurnID: "t1", Reason: c.reason, Causes: c.causes}, `{"error":"the secret text"}`)
			lp := &logCapture{}
			o := observer(lp, true)
			o.ObserveCommitted(journal.Header{ID: "s1", Namespace: "ns"}, b.fold(t), b.recs[1:])
			flush(t, o)
			r := lp.one(t, turnEndEvent)
			wantEnd(t, r, "t1", c.state, c.reason, c.causes...)
			wantBody(t, r, map[string]any{"entry": "r2", "at": pt0.Format(time.RFC3339Nano)})
			wantAttrs(t, r, map[string]string{"weft.session.namespace": "ns", "weft.turn": "1", "gen_ai.agent.name": "support"})
			if body, _ := json.Marshal(r.body); strings.Contains(string(body), "secret") {
				t.Errorf("the record holds the error's text: %s", body)
			}
		})
	}
}

// TestObserveTurnEndNotAtAWait: a turn that waits for an approval has not
// ended, so nothing is sent; its end is sent once, by the worker that
// goes on with it.
func TestObserveTurnEndNotAtAWait(t *testing.T) {
	lp := &logCapture{}
	o := observer(lp, true)
	e := newEnv(t)
	wake := func() {
		w := e.workerB(nil)
		w.Observe = o
		e.wake(w)
		flush(t, o)
	}
	e.offer("msg1", "refund order 7")
	wake()
	wake()
	lp.one(t, "weft.thread.approval.request")
	if n := len(lp.events(turnEndEvent)); n != 0 {
		t.Fatalf("%d ends sent for a turn that waits", n)
	}
	e.decide("d1", stepByName(t, e.fold(), ToolEmail).Wait, OutcomeApprove)
	wake()
	wake()
	r := lp.one(t, turnEndEvent)
	wantEnd(t, r, turnOf("msg1"), "answered", "")
	wantBody(t, r, map[string]any{"entry": lastOf(t, e.read(), journal.KindTurn, journal.PhaseEnd)})
}

// TestObserveTurnEndDropped: a turn canceled before it started has an end
// too: dropped by a drop cancel, canceled by any other.
func TestObserveTurnEndDropped(t *testing.T) {
	for _, state := range []string{"dropped", "canceled"} {
		t.Run(state, func(t *testing.T) {
			lp := &logCapture{}
			o := observer(lp, true)
			e := newEnv(t)
			e.offer("msg1", "refund order 7")
			if state == "canceled" {
				e.cancel("c1")
			} else if _, err := (Inbox{Store: e.store}).Drop(ctx, e.k, user, "c1", turnOf("msg1")); err != nil {
				t.Fatal(err)
			}
			w := e.workerB(nil)
			w.Observe = o
			e.wake(w)
			flush(t, o)
			wantEnd(t, lp.one(t, turnEndEvent), turnOf("msg1"), state, EndCanceled)
		})
	}
}

// TestObserveTurnEndInterrupted: the end of a turn a BusyInterrupt
// message felled and the next turn's are one record each, in order.
func TestObserveTurnEndInterrupted(t *testing.T) {
	lp := &logCapture{}
	o := observer(lp, true)
	e := newEnv(t)
	parkB(t, e, nil)
	next, _, err := (Inbox{Store: e.store}).SendAs(ctx, e.k, user, "m2", core.User("never mind"), BusyInterrupt)
	if err != nil {
		t.Fatal(err)
	}
	w := e.workerB(nil)
	w.Model = textModel(e.world)
	w.Observe = o
	e.wake(w)
	flush(t, o)
	ends := lp.events(turnEndEvent)
	if len(ends) != 2 {
		t.Fatalf("%d ends, want 2", len(ends))
	}
	wantEnd(t, ends[0], turnOf("msg1"), "canceled", EndCanceled)
	wantEnd(t, ends[1], next, "answered", "")
}

// TestObserveTurnEndPrompt: a run whose instructions could not be made
// ends with the cause code alone: no name of a value, no text.
func TestObserveTurnEndPrompt(t *testing.T) {
	lp := &logCapture{}
	o := observer(lp, true)
	e := newPromptEnv(t, "sqlite")
	id := e.send("m1", "hi", Values{"tone": raw(`"Zebulon"`)}, BusyQueue)
	w := e.worker(nil)
	w.Observe = o
	e.env.wake(w)
	flush(t, o)
	e.wantFailed(id)
	wantEnd(t, lp.one(t, turnEndEvent), id, "failed", EndModelError, "prompt")
}

// TestObserveTurnEndRestartLimit: workers that die while the model
// answers send no end; the one that ends the turn sends it.
func TestObserveTurnEndRestartLimit(t *testing.T) {
	lp := &logCapture{}
	o := observer(lp, true)
	e := newEnv(t)
	e.offer("msg1", "hello")
	worker := func(hook func(Boundary) bool) Worker {
		w := e.worker(nil, hook)
		w.Model, w.MaxRestarts, w.Observe = textModel(e.world), 1, o
		return w
	}
	for range 2 {
		if err := worker(func(b Boundary) bool { return b.Kind == BModelAfter }).Wake(ctx, e.k); !errors.Is(err, ErrKilled) {
			t.Fatalf("wake = %v, want killed", err)
		}
		e.clk.Add(ttl)
	}
	flush(t, o)
	if n := len(lp.events(turnEndEvent)); n != 0 {
		t.Fatalf("%d ends sent before the turn ended", n)
	}
	e.wake(worker(nil))
	flush(t, o)
	wantEnd(t, lp.one(t, turnEndEvent), turnOf("msg1"), "failed", EndRestartLimit)
}

// endStore runs before in place of the first Append that holds a turn's
// end: the wake's own Append is do.
type endStore struct {
	journal.Store
	before func(do func() ([]uint64, time.Time, error)) ([]uint64, time.Time, error)
	fired  bool
}

func (s *endStore) Append(c context.Context, k journal.SessionKey, ac journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	do := func() ([]uint64, time.Time, error) { return s.Store.Append(c, k, ac, b) }
	if s.fired || !slices.ContainsFunc(b.Records, func(r journal.Record) bool {
		return r.Kind == journal.KindTurn && r.Phase == journal.PhaseEnd
	}) {
		return do()
	}
	s.fired = true
	return s.before(do)
}

// TestObserveTurnEndAtMostOnce: the end is sent by the worker whose
// append stored it, after that append, and by nobody else. A worker that
// lost its lease or died before the append sends nothing, and the next
// one, which stores the end, sends it. An end that is stored while its
// worker dies, or never hears so, is lost: the next worker finds the turn
// ended and sends nothing.
func TestObserveTurnEndAtMostOnce(t *testing.T) {
	atEnd := func(e *env, kind, last string) func(Boundary) bool {
		return func(b Boundary) bool {
			got := shape(e.read())
			return b.Kind == kind && len(got) > 0 && got[len(got)-1] == last
		}
	}
	for _, c := range []struct {
		name  string
		first func(e *env, w *Worker)
		want  int // ends sent once another worker has gone on
	}{
		{"dead before the append", func(e *env, w *Worker) { w.Hook = atEnd(e, BAppendBefore, "model/result") }, 1},
		{"dead after the append", func(e *env, w *Worker) { w.Hook = atEnd(e, BAppendAfter, "turn/end") }, 0},
		{"the lease is lost", func(e *env, w *Worker) {
			w.Store = &endStore{Store: e.store, before: func(do func() ([]uint64, time.Time, error)) ([]uint64, time.Time, error) {
				if err := e.takeOver(ctx, e.store, e.k); err != nil {
					t.Error(err)
				}
				return do()
			}}
		}, 1},
		{"stored, and the answer lost", func(e *env, w *Worker) {
			w.Store = &endStore{Store: e.store, before: func(do func() ([]uint64, time.Time, error)) ([]uint64, time.Time, error) {
				if _, _, err := do(); err != nil {
					t.Error(err)
				}
				return nil, time.Time{}, errors.New("the connection broke")
			}}
		}, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			lp := &logCapture{}
			o := observer(lp, true)
			e := newEnv(t)
			e.offer("msg1", "hello")
			worker := func() Worker {
				w := e.worker(nil, nil)
				w.Model, w.Observe = textModel(e.world), o
				return w
			}
			w := worker()
			c.first(e, &w)
			if err := w.Wake(ctx, e.k); err == nil {
				t.Fatal("the first wake returned no error")
			}
			flush(t, o)
			if n := len(lp.events(turnEndEvent)); n != 0 {
				t.Fatalf("the failed wake sent %d ends", n)
			}
			for range 2 {
				e.clk.Add(2 * ttl)
				e.wake(worker())
			}
			flush(t, o)
			if n := len(recsOf(e.read(), journal.KindTurn)); n != 2 || !e.turn().Ended {
				t.Fatalf("%d turn records, want one start and one end", n)
			}
			ends := lp.events(turnEndEvent)
			if len(ends) != c.want {
				t.Fatalf("%d ends sent, want %d", len(ends), c.want)
			}
			if c.want == 1 {
				wantEnd(t, ends[0], turnOf("msg1"), "answered", "")
			}
		})
	}
}

// TestObserveTurnEndFork: a fork sends nothing for the ended turns it
// copied, only for its own.
func TestObserveTurnEndFork(t *testing.T) {
	lp := &logCapture{}
	o := observer(lp, true)
	e := newEnv(t)
	wake := func(k journal.SessionKey) {
		w := e.worker(nil, nil)
		w.Model, w.Observe = textModel(e.world), o
		w.Keyring = originRing
		if err := w.Wake(ctx, k); err != nil {
			t.Fatal(err)
		}
	}
	e.offer("msg1", "hello")
	wake(e.k)
	fk := e.fork(uint64(len(e.read())), "f1")
	id, _, err := (Inbox{Store: e.store}).Send(ctx, fk, user, "msg2", core.User("again"))
	if err != nil {
		t.Fatal(err)
	}
	wake(fk)
	flush(t, o)
	ends := lp.events(turnEndEvent)
	if len(ends) != 2 {
		t.Fatalf("%d ends, want the origin's and the fork's own", len(ends))
	}
	wantAttrs(t, ends[0], map[string]string{"weft.session.id": "s1", "weft.run.id": turnOf("msg1")})
	wantAttrs(t, ends[1], map[string]string{"weft.session.id": "f1", "weft.run.id": id, "weft.turn": "2"})
}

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

	"github.com/weftbase/weft/journal"
)

// reconcileTools is scenario A's tools with email (Never) answering
// recovery's question through fn.
func reconcileTools(w *World, fn func(context.Context, ToolCall) (bool, json.RawMessage, error)) []Tool {
	tools := ScenarioATools(w)
	tools[2].Reconcile = fn
	return tools
}

// A maybe-started call that recovery would settle `unknown` is asked
// of its tool's Reconcile first. A found answer is written as an ordinary
// `ok` tool result for the attempt, with the reconciled payload, under
// the attempt's own record id: no new record kind, and the handler never
// runs. The question carries the stored key and the attempt.
func TestReconcileFound(t *testing.T) {
	e := newEnv(t)
	killAtFirstDispatch(t, e)
	var asked []ToolCall
	e.wake(e.worker(reconcileTools(e.world, func(_ context.Context, c ToolCall) (bool, json.RawMessage, error) {
		asked = append(asked, c)
		return true, json.RawMessage(`{"sent":"reconciled"}`), nil
	}), nil))
	s := e.fold()
	email := stepByName(t, s, ToolEmail)
	r, ok := email.Settled()
	if !ok || r.Status != journal.ToolOK || r.Attempt != 1 || r.Late || string(r.Payload) != `{"sent":"reconciled"}` {
		t.Fatalf("email %+v", r)
	}
	cur := email.Current()
	var step string
	for id, ts := range s.Steps {
		if ts == email {
			step = id
		}
	}
	if len(asked) != 1 || asked[0].Step != step || asked[0].Key != cur.Head.Key || asked[0].Key == "" ||
		asked[0].Attempt != 1 || string(asked[0].Args) != string(cur.Args) {
		t.Fatalf("asked %+v, intent %+v", asked, cur)
	}
	if n := sum(e.world.Snapshot().Never); n != 0 {
		t.Fatalf("email ran %d times", n)
	}
	id, err := journal.StepRecordID(asked[0].Step, journal.PhaseResult, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, rec := range e.read() {
		if rec.Kind == journal.KindTool && rec.Phase == journal.PhaseResult && rec.Step == asked[0].Step {
			found = rec.ID == id
		}
	}
	if !found || !s.Turn().Ended {
		t.Fatalf("reconciled result under id %s: %v; turn %+v", id, found, s.Turn())
	}
	e.wellFormed()
}

// No answer leaves the call `unknown`, as before: an error, a panic, an answer over the inline cap, or no answer within the
// tool's timeout (the ask is abandoned with its context canceled). The
// unknown payload says why.
func TestReconcileNoAnswer(t *testing.T) {
	for _, c := range []struct {
		name, detail string
		fn           func(e *env) func(context.Context, ToolCall) (bool, json.RawMessage, error)
	}{
		{"error", "reconcile: ledger down", func(*env) func(context.Context, ToolCall) (bool, json.RawMessage, error) {
			return func(context.Context, ToolCall) (bool, json.RawMessage, error) {
				return false, nil, errors.New("ledger down")
			}
		}},
		{"panic", "reconcile panicked: boom", func(*env) func(context.Context, ToolCall) (bool, json.RawMessage, error) {
			return func(context.Context, ToolCall) (bool, json.RawMessage, error) { panic("boom") }
		}},
		{"over cap", "over the", func(*env) func(context.Context, ToolCall) (bool, json.RawMessage, error) {
			return func(context.Context, ToolCall) (bool, json.RawMessage, error) {
				return true, json.RawMessage(`"` + strings.Repeat("x", journal.MaxInlineBytes) + `"`), nil
			}
		}},
		{"timeout", "did not answer within 1s", func(e *env) func(context.Context, ToolCall) (bool, json.RawMessage, error) {
			return func(ctx context.Context, _ ToolCall) (bool, json.RawMessage, error) {
				e.clk.Add(2 * time.Second)
				<-ctx.Done()
				return true, json.RawMessage(`{"late":true}`), nil
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			killAtFirstDispatch(t, e)
			tools := reconcileTools(e.world, c.fn(e))
			tools[2].Timeout = time.Second
			w := e.worker(tools, nil)
			var hooks []string
			w.Panicked = func(hook string, _ any) { hooks = append(hooks, hook) }
			e.wake(w)
			var want []string
			if c.name == "panic" {
				want = []string{"Reconcile"}
			}
			if !slices.Equal(hooks, want) {
				t.Fatalf("panics reported %v, want %v", hooks, want)
			}
			s := e.fold()
			r, ok := stepByName(t, s, ToolEmail).Settled()
			if !ok || r.Status != journal.ToolUnknown || r.Attempt != 1 || !strings.Contains(string(r.Payload), c.detail) ||
				!strings.Contains(string(r.Payload), UnknownText) {
				t.Fatalf("email %+v %s", r, r.Payload)
			}
			if n := sum(e.world.Snapshot().Never); n != 0 || !s.Turn().Ended {
				t.Fatalf("email ran %d times; turn %+v", n, s.Turn())
			}
			e.wellFormed()
		})
	}
}

// notFoundWorker is a worker whose email tool (Never) answers recovery
// "not found" and logs each ask and each run in calls.
func notFoundWorker(e *env, asks, runs *[]ToolCall, hook func(Boundary) bool) Worker {
	tools := reconcileTools(e.world, func(_ context.Context, c ToolCall) (bool, json.RawMessage, error) {
		*asks = append(*asks, c)
		return false, nil, nil
	})
	run := tools[2].Run
	tools[2].Run = func(ctx context.Context, c ToolCall) (json.RawMessage, error) {
		*runs = append(*runs, c)
		return run(ctx, c)
	}
	return e.worker(tools, hook)
}

// landingOf is the moment the email step's current attempt can no longer
// land: its intent's At plus its ttl_ms plus the lease TTL.
func landingOf(t *testing.T, s State) time.Time {
	t.Helper()
	cur := stepByName(t, s, ToolEmail).Current()
	return cur.At.Add(time.Duration(cur.Head.TTLMs)*time.Millisecond + ttl)
}

// "not found" before the old attempt can no longer land (intent At +
// ttl_ms + lease TTL, on the store clock) is no answer yet: an effect
// still in flight could answer it. Nothing is written for the call, which
// stays maybe-started (unknown), and the wake releases with its wake at
// the first millisecond past the landing moment, so recovery asks again
// then. Asked at that wake, "not found" runs the call again: a new
// attempt (2) under the same key, recorded as an ordinary result.
func TestReconcileNotFoundBeforeLanding(t *testing.T) {
	e := newEnv(t)
	killAtFirstDispatch(t, e)
	var asks, runs []ToolCall
	e.wake(notFoundWorker(e, &asks, &runs, nil))
	s := e.fold()
	email := stepByName(t, s, ToolEmail)
	if _, ok := email.Settled(); ok || len(email.Intents) != 1 || len(asks) != 1 || len(runs) != 0 {
		t.Fatalf("email %+v: %d asks, %d runs; want one ask, no result, no run", email, len(asks), len(runs))
	}
	land := landingOf(t, s)
	if st := e.stat(); !st.WakeAt.Equal(land.Add(time.Millisecond)) || st.Holder != "" {
		t.Fatalf("stat %+v, want released with wake %v", st, land.Add(time.Millisecond))
	}
	e.clk.Add(land.Add(time.Millisecond).Sub(e.clk.Now()))
	e.wake(notFoundWorker(e, &asks, &runs, nil))
	s = e.fold()
	email = stepByName(t, s, ToolEmail)
	r, ok := email.Settled()
	if !ok || r.Status != journal.ToolOK || r.Attempt != 2 || len(email.Intents) != 2 {
		t.Fatalf("email %+v after the landing moment", r)
	}
	if len(asks) != 2 || len(runs) != 1 || runs[0].Attempt != 2 || runs[0].Key != asks[0].Key || runs[0].Key == "" ||
		email.Current().Head.Key != asks[0].Key {
		t.Fatalf("asks %+v runs %+v", asks, runs)
	}
	if !s.Turn().Ended {
		t.Fatalf("turn %+v", s.Turn())
	}
	e.wellFormed()
}

// Under push, a wake that asked and waits for the landing moment wrote
// nothing, and it is no error: nothing was too big for the budget. Its
// wake is that moment, so it does not report again. A Reconcile that did
// not fit the time a slow store left is asked by the next invocation.
func TestReconcileUnderPushIsNoBudgetError(t *testing.T) {
	e := newEnv(t)
	killAtFirstDispatch(t, e)
	var asks, runs []ToolCall
	w := notFoundWorker(e, &asks, &runs, nil)
	for i := range w.Tools {
		w.Tools[i].Timeout = 6 * time.Second
	}
	w.Budget, w.ModelTimeout = 10*time.Second, 6*time.Second
	local := NewManualClock(et0)
	w.Clock = local
	w.Store = slowInboxStore{Store: e.store, local: local, d: 5 * time.Second}
	rep, err := w.WakeReport(ctx, e.k)
	if err != nil || !rep.Again || rep.Late == "" || rep.Wrote || len(asks) != 0 {
		t.Fatalf("the slow wake = %+v, %v (%d asks), want again with nothing asked", rep, err, len(asks))
	}
	w.Store = e.store
	if rep, err = w.WakeReport(ctx, e.k); err != nil || !rep.Wrote || len(asks) != 1 {
		t.Fatalf("the wake that runs the other calls = %+v, %v (%d asks)", rep, err, len(asks))
	}
	rep, err = w.WakeReport(ctx, e.k)
	if err != nil || rep.Again || rep.Late != "" || rep.Wrote || rep.Ahead <= 0 || len(asks) != 2 {
		t.Fatalf("the wake before the landing moment = %+v, %v (%d asks), want a release until then", rep, err, len(asks))
	}
	// Under a budget it needs whole, the error names it.
	w.Budget, w.Clock = 6*time.Second, tickClock{NewManualClock(et0)}
	if err := w.Wake(ctx, e.k); !errors.Is(err, ErrPushConfig) || !strings.Contains(err.Error(), "no step fits the budget: a tool's Reconcile needs 6s") {
		t.Fatalf("Wake() = %v, want ErrPushConfig naming the Reconcile", err)
	}
}

// "not found" once the old attempt can no longer land runs the call
// again at once: attempt 2, the same key, counted against the automatic
// retry cap.
func TestReconcileNotFoundAfterLanding(t *testing.T) {
	e := newEnv(t)
	killAtFirstDispatch(t, e)
	e.clk.Add(landingOf(t, e.fold()).Add(time.Second).Sub(e.clk.Now()))
	var asks, runs []ToolCall
	e.wake(notFoundWorker(e, &asks, &runs, nil))
	s := e.fold()
	email := stepByName(t, s, ToolEmail)
	r, ok := email.Settled()
	if !ok || r.Status != journal.ToolOK || r.Attempt != 2 || len(asks) != 1 || len(runs) != 1 ||
		runs[0].Attempt != 2 || runs[0].Key != asks[0].Key || runs[0].Key == "" {
		t.Fatalf("email %+v; asks %+v runs %+v", r, asks, runs)
	}
	if n := sum(e.world.Snapshot().Never); n != 1 || !s.Turn().Ended {
		t.Fatalf("email ran %d times; turn %+v", n, s.Turn())
	}
	e.wellFormed()
}

// Each "not found" re-run is an automatic retry. Once MaxAutoRetries
// of them were written, the next "not found" leaves the call `unknown`,
// its payload saying the retries are spent: a handler that takes the
// worker down every time it runs cannot loop forever.
func TestReconcileRetriesSpent(t *testing.T) {
	e := newEnv(t)
	killAtFirstDispatch(t, e)
	var asks, runs []ToolCall
	var step string
	for id, ts := range e.fold().Steps {
		if ts.Current().Name == ToolEmail {
			step = id
		}
	}
	kill := func(b Boundary) bool { return b.Kind == BToolBefore && b.Step == step }
	for i := range MaxAutoRetries {
		e.clk.Add(landingOf(t, e.fold()).Add(time.Second).Sub(e.clk.Now()))
		if err := notFoundWorker(e, &asks, &runs, kill).Wake(ctx, e.k); !errors.Is(err, ErrKilled) {
			t.Fatalf("retry %d: want ErrKilled, got %v", i+1, err)
		}
	}
	e.clk.Add(landingOf(t, e.fold()).Add(time.Second).Sub(e.clk.Now()))
	e.wake(notFoundWorker(e, &asks, &runs, nil))
	s := e.fold()
	email := stepByName(t, s, ToolEmail)
	r, ok := email.Settled()
	if !ok || r.Status != journal.ToolUnknown || int(r.Attempt) != MaxAutoRetries+1 ||
		len(email.Intents) != MaxAutoRetries+1 || !strings.Contains(string(r.Payload), "automatic retries are spent") {
		t.Fatalf("email %+v %s", r, r.Payload)
	}
	if len(asks) != MaxAutoRetries+1 || len(runs) != 0 || !s.Turn().Ended {
		t.Fatalf("%d asks, %d runs; turn %+v", len(asks), len(runs), s.Turn())
	}
	e.wellFormed()
}

// The plan asks only for a step that would end `unknown` and whose
// tool has a Reconcile; a step that runs again (Safe, Keyed in its
// window) is never asked. Under push the ask is a step: it starts only if
// the tool's timeout fits the time left, else the wake releases.
func TestPlanReconcile(t *testing.T) {
	tools := map[string]ToolShape{"lookup": {Class: journal.ClassSafe}, "charge": {Class: journal.ClassKeyed},
		"email": {Class: journal.ClassNever, Reconcile: true}}
	st := threeIntents().fold(t)
	acts, err := Plan(st, Exec{Local: map[string]Local{}, Tools: tools, Stamp: journal.Stamp{LoopProto: LoopProto}}, nil, pt0)
	if err != nil {
		t.Fatal(err)
	}
	if got := kinds(acts); strings.Join(got, ",") != "reconcile,append_intents" || acts[0].Step != "m1.c3" || acts[0].Attempt != 1 {
		t.Fatalf("plan %v %+v", got, acts)
	}
	push := &PushBudget{Remaining: time.Second, Model: time.Second,
		Tools: map[string]time.Duration{"lookup": time.Second, "charge": time.Second, "email": 2 * time.Second}}
	acts, err = Plan(st, Exec{Local: map[string]Local{}, Tools: tools, Push: push, Stamp: journal.Stamp{LoopProto: LoopProto}}, nil, pt0)
	if err != nil {
		t.Fatal(err)
	}
	if got := kinds(acts); strings.Join(got, ",") != "append_intents" {
		t.Fatalf("push plan %v", got)
	}
	// Reconcile asks no approval rule: none of its bound is reserved.
	push.Remaining, push.Rules = 2*time.Second, map[string]time.Duration{"email": time.Hour}
	acts, err = Plan(st, Exec{Local: map[string]Local{}, Tools: tools, Push: push, Stamp: journal.Stamp{LoopProto: LoopProto}}, nil, pt0)
	if err != nil {
		t.Fatal(err)
	}
	if got := kinds(acts); len(got) == 0 || got[0] != "reconcile" {
		t.Fatalf("push plan with a rule %v", got)
	}
}

// MaxAutoRetries caps every automatic re-run, not only the
// Reconcile path: a Safe call (and a Keyed one, re-run the same way) whose
// handler takes the worker down every time is re-run at most
// MaxAutoRetries times; the next wake records it `unknown`.
func TestAutoRerunsCapped(t *testing.T) {
	e := newEnv(t)
	killAtFirstDispatch(t, e)
	for range MaxAutoRetries {
		err := e.worker(ScenarioATools(e.world), func(b Boundary) bool { return b.Kind == BToolBefore }).Wake(ctx, e.k)
		if !errors.Is(err, ErrKilled) {
			t.Fatalf("want ErrKilled, got %v", err)
		}
		e.clk.Add(ttl + time.Second)
	}
	lookup := stepByName(t, e.fold(), ToolLookup)
	if n := len(lookup.Intents); n != MaxAutoRetries+1 {
		t.Fatalf("lookup intents %d, want %d (the first and its re-runs)", n, MaxAutoRetries+1)
	}
	err := e.worker(ScenarioATools(e.world), func(b Boundary) bool { return b.Kind == BToolBefore }).Wake(ctx, e.k)
	if err != nil && !errors.Is(err, ErrKilled) {
		t.Fatal(err)
	}
	lookup = stepByName(t, e.fold(), ToolLookup)
	res, ok := lookup.Settled()
	if len(lookup.Intents) != MaxAutoRetries+1 || !ok || res.Status != journal.ToolUnknown || !strings.Contains(string(res.Payload), "automatic re-runs are spent") {
		t.Fatalf("lookup intents %d result %s %s, want unknown with no further re-run", len(lookup.Intents), res.Status, res.Payload)
	}
}

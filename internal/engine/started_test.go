package engine_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
)

// A non-critical `started` record marks the calls a wake
// starts together, durable before their handlers run. On recovery a
// tool intent no mark names never ran: it is dispatched again whatever
// its class, within its frozen deadline, or ends `canceled` past it. Only
// a call with a mark and no result can end `unknown`.

// threeEmails asks for three calls to the Never tool email, then answers.
func threeEmails(pos, _ int) Response {
	if pos > 0 {
		return Say("sent")
	}
	return CallTools(
		Call{ID: "c1", Name: ToolEmail, Args: json.RawMessage(`{"to":"a@example.com"}`)},
		Call{ID: "c2", Name: ToolEmail, Args: json.RawMessage(`{"to":"b@example.com"}`)},
		Call{ID: "c3", Name: ToolEmail, Args: json.RawMessage(`{"to":"c@example.com"}`)},
	)
}

// emailWorker is a worker on e whose model asks threeEmails and whose
// email tool is Never, Sequential when seq, with timeout d (0: the
// default).
func emailWorker(e *env, seq bool, d time.Duration, hook func(Boundary) bool) Worker {
	tool := e.world.NeverTool(ToolEmail)
	tool.Sequential, tool.Timeout = seq, d
	w := e.worker([]Tool{tool}, hook)
	w.Model = ScriptedModel{World: e.world, Script: threeEmails}
	return w
}

// killOn returns a hook that kills at the first boundary of kind for the
// call id call ("" matches a boundary with no step).
func killOn(kind, call string) func(Boundary) bool {
	done := false
	return func(b Boundary) bool {
		hit := !done && b.Kind == kind && (call == "" && b.Step == "" || call != "" && b.Step != "" && callOf(b.Step) == call)
		done = done || hit
		return hit
	}
}

// killed runs one wake of w that must die at its hook, then lets its
// lease lapse.
func killed(t *testing.T, e *env, w Worker) {
	t.Helper()
	if err := w.Wake(ctx, e.k); !errors.Is(err, ErrKilled) {
		t.Fatalf("Wake() = %v, want ErrKilled", err)
	}
	e.clk.Add(ttl + time.Second)
}

// emailOutcome is each email call's applied status and how many times its
// handler ran, by call id.
func emailOutcome(t *testing.T, e *env) map[string]string {
	t.Helper()
	s := e.fold()
	led := e.world.Snapshot()
	out := map[string]string{}
	for id, ts := range s.Steps {
		res, _ := ts.Settled()
		out[callOf(id)] = fmt.Sprintf("%s ran=%d", res.Status, led.Never[id])
	}
	return out
}

func wantOutcome(t *testing.T, e *env, want map[string]string) {
	t.Helper()
	if got := emailOutcome(t, e); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("outcome %v, want %v\njournal %v", got, want, shape(e.read()))
	}
	s := e.fold()
	if tr := s.Turn(); tr == nil || !tr.Ended || tr.Reason != "" {
		t.Fatalf("turn %+v, want ended on the model's answer", tr)
	}
}

// A Sequential batch of Never calls, killed after c1 ran and before its
// result: c1 has a mark and ends unknown; c2 and c3 never started, so
// recovery runs them, each once.
func TestStartedSequentialNeverRedispatch(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			e.offer("msg1", "send three emails")
			killed(t, e, emailWorker(e, true, 0, killOn(BToolAfter, "c1")))
			e.wake(emailWorker(e, true, 0, nil))
			wantOutcome(t, e, map[string]string{"c1": "unknown ran=1", "c2": "ok ran=1", "c3": "ok ran=1"})
		})
	}
}

// Killed after c2's mark committed and before its handler started: the
// mark says it may have started, so c2 ends unknown (and never ran); c3
// has no mark and runs.
func TestStartedMarkThenCrashUnknown(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			e.offer("msg1", "send three emails")
			killed(t, e, emailWorker(e, true, 0, killOn(BToolBefore, "c2")))
			e.wake(emailWorker(e, true, 0, nil))
			wantOutcome(t, e, map[string]string{"c1": "ok ran=1", "c2": "unknown ran=0", "c3": "ok ran=1"})
		})
	}
}

// Killed between the intents' append and c1's mark (the mark's own
// append): no call started, so every one runs on recovery, each under a
// new attempt whose deadline stays within the one its first intent froze.
func TestStartedCrashBeforeMark(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			e.offer("msg1", "send three emails")
			killed(t, e, emailWorker(e, true, 0, killOn(BAppendBefore, "c1")))
			before := e.fold()
			e.wake(emailWorker(e, true, 0, nil))
			wantOutcome(t, e, map[string]string{"c1": "ok ran=1", "c2": "ok ran=1", "c3": "ok ran=1"})
			for id, ts := range e.fold().Steps {
				first, cur := before.Steps[id].Intents[0], ts.Current()
				if cur.Attempt != 2 {
					t.Fatalf("%s ran under attempt %d, want 2", id, cur.Attempt)
				}
				old := first.At.Add(time.Duration(first.Head.TTLMs) * time.Millisecond)
				now := cur.At.Add(time.Duration(cur.Head.TTLMs) * time.Millisecond)
				if now.After(old) {
					t.Fatalf("%s: re-dispatch deadline %v is past the frozen one %v", id, now, old)
				}
			}
		})
	}
}

// A call that never started and whose frozen deadline passed before
// recovery ends `canceled`, never `unknown`, and never runs.
func TestStartedDeadlinePassedCanceled(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			e.offer("msg1", "send three emails")
			killed(t, e, emailWorker(e, true, time.Second, killOn(BAppendBefore, "c1")))
			e.wake(emailWorker(e, true, time.Second, nil))
			wantOutcome(t, e, map[string]string{"c1": "canceled ran=0", "c2": "canceled ran=0", "c3": "canceled ran=0"})
		})
	}
}

// A cancel that finds never-started intents on resume ends them
// `canceled`, whatever their class.
func TestStartedCancelNeverStarted(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			e.offer("msg1", "send three emails")
			killed(t, e, emailWorker(e, true, 0, killOn(BAppendBefore, "c1")))
			if _, err := (Inbox{Store: e.store}).Cancel(ctx, e.k, user, "c1", turnOf("msg1")); err != nil {
				t.Fatal(err)
			}
			e.wake(emailWorker(e, true, 0, nil))
			got := emailOutcome(t, e)
			want := map[string]string{"c1": "canceled ran=0", "c2": "canceled ran=0", "c3": "canceled ran=0"}
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("outcome %v, want %v", got, want)
			}
		})
	}
}

// The mark's shape. A batch that starts at once carries its mark in the
// intents' own append: no extra commit. A gated queue writes one mark per
// release, in its own append, naming the calls it starts. Every intent
// gets its mark. The record is non-critical.
func TestStartedRecordShape(t *testing.T) {
	marks := func(rs []journal.StoredRecord) (out []string) {
		for _, r := range rs {
			if r.Kind != journal.KindStarted {
				continue
			}
			if r.Flags&journal.FlagCritical != 0 || r.Step != "" || r.Phase != "" {
				t.Fatalf("started record %+v: want non-critical, no step, no phase", r.Record)
			}
			var h journal.StartedHead
			if err := json.Unmarshal(r.Head, &h); err != nil {
				t.Fatal(err)
			}
			var calls []string
			for _, c := range h.Calls {
				calls = append(calls, fmt.Sprintf("%s#%d", callOf(c.Step), c.Attempt))
			}
			out = append(out, strings.Join(calls, ","))
		}
		return out
	}
	t.Run("at once", func(t *testing.T) {
		e := newEnv(t)
		e.offer("msg1", "send three emails")
		e.wake(emailWorker(e, false, 0, nil))
		rs := e.read()
		if got := marks(rs); !slices.Equal(got, []string{"c1#1,c2#1,c3#1"}) {
			t.Fatalf("marks %v", got)
		}
		var last journal.StoredRecord
		for _, r := range rs {
			if r.Kind == journal.KindStarted {
				if !r.End || last.Kind != journal.KindTool || last.Phase != journal.PhaseIntent || last.End {
					t.Fatalf("the mark is not the last record of the intents' append: %v", shape(rs))
				}
			}
			last = r
		}
		for _, ts := range e.fold().Steps {
			if !ts.Intents[0].Started {
				t.Fatalf("%s intent %+v: want started", ts.Step, ts.Intents[0])
			}
		}
	})
	t.Run("gated", func(t *testing.T) {
		e := newEnv(t)
		e.offer("msg1", "send three emails")
		e.wake(emailWorker(e, true, 0, nil))
		if got := marks(e.read()); !slices.Equal(got, []string{"c1#1", "c2#1", "c3#1"}) {
			t.Fatalf("marks %v", got)
		}
	})
}

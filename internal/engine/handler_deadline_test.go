package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
)

// told fails t unless ctx tells a deadline d ahead of now, in the
// system's time, whatever the worker's clock reads.
func told(t *testing.T, ctx context.Context, what string, d time.Duration) {
	t.Helper()
	dl, ok := ctx.Deadline()
	if left := time.Until(dl); !ok || left > d || left < d-time.Minute {
		t.Errorf("%s's context tells the deadline %v (%v), want %v ahead", what, dl, ok, d)
	}
}

// Each function the engine bounds reads that bound as its context's
// deadline, as under core's plain loop: a tool handler its tool's
// timeout (DefaultToolTimeout when it declares none), an approval rule
// its own bound, a Reconcile its tool's timeout. A deadline the wake's
// own context carries is kept when it comes first.
func TestContextsTellTheirDeadline(t *testing.T) {
	one := func(name string) ScriptedModel {
		return ScriptedModel{Script: func(pos, _ int) Response {
			if pos == 0 {
				return CallTools(Call{ID: "c1", Name: name, Args: json.RawMessage(`{}`)})
			}
			return Say("done")
		}}
	}
	for _, c := range []struct {
		name                string
		timeout, host, want time.Duration
	}{
		{"timeout", time.Hour, 0, time.Hour},
		{"default", 0, 0, DefaultToolTimeout},
		{"host", 5 * time.Hour, 2 * time.Hour, 2 * time.Hour},
	} {
		t.Run("handler "+c.name, func(t *testing.T) {
			e := newEnvOn(t, "memory")
			e.offer("msg1", "pay")
			ran := false
			w := e.worker([]Tool{{Name: "pay", Class: journal.ClassNever, Schema: []byte(`{"type":"object"}`), Timeout: c.timeout,
				Run: func(ctx context.Context, _ ToolCall) (json.RawMessage, error) {
					ran = true
					told(t, ctx, "the handler", c.want)
					return json.RawMessage(`"paid"`), nil
				}}}, nil)
			m := one("pay")
			m.World = e.world
			w.Model = m
			wctx := ctx
			if c.host > 0 {
				var cancel context.CancelFunc
				wctx, cancel = context.WithTimeout(ctx, c.host)
				defer cancel()
			}
			if err := w.Wake(wctx, e.k); err != nil || !ran {
				t.Fatalf("Wake = %v, the handler ran: %v", err, ran)
			}
		})
	}
	t.Run("rule", func(t *testing.T) {
		e := newEnvOn(t, "memory")
		e.offer("msg1", "refund order 7")
		w := e.workerB(nil)
		setRuleTimeout(&w, time.Hour)
		asked := false
		setRule(&w, func(ctx context.Context, _ core.ToolCallPart) (string, string) {
			asked = true
			told(t, ctx, "the rule", time.Hour)
			return OutcomeApprove, ""
		})
		e.wakeOK(w)
		if !asked {
			t.Fatal("the rule was not asked")
		}
	})
	t.Run("reconcile", func(t *testing.T) {
		e := newEnv(t)
		killAtFirstDispatch(t, e)
		asked := false
		tools := reconcileTools(e.world, func(ctx context.Context, _ ToolCall) (bool, json.RawMessage, error) {
			asked = true
			told(t, ctx, "the Reconcile", time.Hour)
			return true, json.RawMessage(`{}`), nil
		})
		tools[2].Timeout = time.Hour
		e.wake(e.worker(tools, nil))
		if !asked {
			t.Fatal("the Reconcile was not asked")
		}
	})
}

// lateTimer is a clock whose timers for one moment never fire: what a
// loaded machine does for a while.
type lateTimer struct {
	*ManualClock
	at time.Time
}

func (c lateTimer) TimerAt(at time.Time) Timer {
	if at.Equal(c.at) {
		at = at.Add(1000 * time.Hour)
	}
	return c.ManualClock.TimerAt(at)
}

// A handler that fails at its deadline by a timer of its own (a client
// that read the deadline from its context) answers no sooner than the
// deadline: its call is recorded as one that did not answer in time, by
// its class, and the error is a late answer.
func TestHandlerErrorAtTheDeadlineIsLate(t *testing.T) {
	for class, want := range map[string]string{journal.ClassNever: journal.ToolUnknown, journal.ClassSafe: journal.ToolError} {
		t.Run(class, func(t *testing.T) {
			e := newEnvOn(t, "memory")
			e.offer("msg1", "pay")
			w := e.worker([]Tool{{Name: "pay", Class: class, Schema: []byte(`{"type":"object"}`), Timeout: time.Second,
				Run: func(context.Context, ToolCall) (json.RawMessage, error) {
					e.clk.Add(time.Second)
					return nil, errors.New("i/o timeout")
				}}}, nil)
			w.Clock = lateTimer{e.clk, e.clk.Now().Add(time.Second)} // the handler's answer comes first
			w.Model = ScriptedModel{World: e.world, Script: func(pos, _ int) Response {
				if pos == 0 {
					return CallTools(Call{ID: "c1", Name: "pay", Args: json.RawMessage(`{}`)})
				}
				return Say("done")
			}}
			offered := make(chan struct{}, 1)
			w.LateAnswer = func() { offered <- struct{}{} }
			e.wake(w)
			var first *journal.StoredRecord
			for _, r := range recsOf(e.read(), journal.KindTool) {
				if r.Phase == journal.PhaseResult && first == nil {
					first = &r
				}
			}
			var h journal.ToolResultHead
			if first != nil {
				if err := json.Unmarshal(first.Head, &h); err != nil {
					t.Fatal(err)
				}
			}
			if first == nil || h.Status != want || strings.Contains(string(first.Payload.Inline), "i/o timeout") {
				t.Fatalf("the call's first result = %+v, want %s: no answer within 1s", first, want)
			}
			if class == journal.ClassNever {
				recv(t, offered, "the late answer")
			}
		})
	}
}

package thread_test

import (
	"context"
	"iter"
	"runtime"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// exitModel is a model that ends the goroutine it is called on.
type exitModel struct{ core.Model }

func (exitModel) Stream(context.Context, core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	runtime.Goexit()
	return nil
}

// Code of the agent that ends its goroutine (runtime.Goexit, which a
// test's t.FailNow calls) is a failure of that code, never a wake that
// waits for ever: a rule leaves its call to a person, a model fails the
// turn, a tool's call has an unknown outcome.
func TestCodeThatEndsItsGoroutineDoesNotHoldTheWake(t *testing.T) {
	call := callPay("c1", `{}`)
	pay := func(f func(), opts ...core.ToolOption) *core.ToolDef {
		return core.Tool("pay", "Pay.", func(context.Context, struct{}) (string, error) { f(); return "paid", nil }, core.NoApproval()).With(opts...)
	}
	for _, tc := range []struct {
		name  string
		agent *core.Agent
		want  thread.TurnState
	}{
		{"rule", core.New(wefttest.Script(call, wefttest.Say("ok")), pay(func() {},
			core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { runtime.Goexit(); return core.AutoApprove() }))), thread.TurnAwaitingApproval},
		{"tool", core.New(wefttest.Script(call, wefttest.Say("ok")), pay(runtime.Goexit)), thread.TurnAnswered},
		{"model", core.New(exitModel{wefttest.Script()}), thread.TurnFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &till{keys: newKMS()}
			st, w, d := p.open(t, nil, tc.agent)
			s := st.Session(thread.SessionKey{ID: "s"})
			if _, err := s.Start(t.Context(), d); err != nil {
				t.Fatal(err)
			}
			turn, err := s.Send(t.Context(), core.User("pay"))
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			_, _ = w.Wake(ctx, s.Key())
			if got, err := turn.State(t.Context()); err != nil || got != tc.want {
				t.Errorf("the turn is %v, %v; want %v", got, err, tc.want)
			}
		})
	}
}

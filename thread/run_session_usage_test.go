package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

func fieldsAgents() map[string]func() *core.Agent {
	u := func(i, o int64) core.Usage { return core.Usage{InputTokens: i, OutputTokens: o} }
	say := wefttest.Say
	many := func(n int, x core.Usage) *core.Agent {
		var s []wefttest.Step
		for range n {
			s = append(s, say("found").WithUsage(x))
		}
		return core.New(wefttest.Script(s...), core.Name("kid"))
	}
	p := `{"prompt":"x"}`
	call := func(id, n string) wefttest.Call { return wefttest.Call{ID: id, Name: n, Args: p} }
	lead := func(steps []wefttest.Step, opts ...core.Option) *core.Agent {
		return core.New(wefttest.Script(steps...), append(opts, core.Name("lead"))...)
	}
	return map[string]func() *core.Agent{
		"parallel": func() *core.Agent {
			return lead([]wefttest.Step{wefttest.ToolCalls(call("a", "r"), call("b", "r"), call("c", "r"), call("d", "r")), say("ok")}, core.Subagent("r", "r", many(4, u(7, 3)), core.NoApproval()))
		},
		"three deep": func() *core.Agent {
			k3 := many(1, u(1000, 1))
			k2 := core.New(wefttest.Script(wefttest.ToolCalls(call("k", "r3")), say("x")), core.Name("k2"), core.Subagent("r3", "r", k3, core.NoApproval()))
			k1 := core.New(wefttest.Script(wefttest.ToolCalls(call("k", "r2")), say("x")), core.Name("k1"), core.Subagent("r2", "r", k2, core.NoApproval()))
			return lead([]wefttest.Step{wefttest.ToolCalls(call("a", "r")), say("ok")}, core.Subagent("r", "r", k1, core.NoApproval()))
		},
		"middleware": func() *core.Agent {
			q := core.Subagent("q", "q", many(2, u(50, 5)), core.NoApproval())
			return lead([]wefttest.Step{wefttest.ToolCalls(call("a", "r")), say("ok")}, core.Subagent("r", "r", many(1, u(7, 3)), core.NoApproval()),
				core.WrapTools(func(next core.ToolCaller) core.ToolCaller {
					return func(ctx context.Context, c core.ToolCallPart) (string, error) {
						if _, err := q.Invoke(ctx, json.RawMessage(p)); err != nil {
							return "", err
						}
						out, err := next(ctx, c)
						if err != nil {
							return "", err
						}
						_, err = q.Invoke(ctx, json.RawMessage(p))
						return out, err
					}
				}))
		},
		"CallTool": func() *core.Agent {
			var self *core.Agent
			self = lead([]wefttest.Step{wefttest.ToolCalls(wefttest.Call{ID: "a", Name: "relay"}), say("ok")}, core.Subagent("r", "r", many(2, u(7, 3)), core.NoApproval()),
				toolThat("relay", func(ctx context.Context) (string, error) {
					if _, err := seam.CallTool(ctx, self, core.ToolCallPart{ID: "i1", Name: "r", Args: []byte(p)}); err != nil {
						return "", err
					}
					return seam.CallTool(ctx, self, core.ToolCallPart{ID: "i2", Name: "r", Args: []byte(p)})
				}))
			return self
		},
		"negative": func() *core.Agent {
			return lead([]wefttest.Step{wefttest.ToolCalls(call("a", "r")), say("ok")}, core.Subagent("r", "r", many(1, u(-100, 3)), core.NoApproval()), core.UsageLimit(u(5, 0)))
		},
		"max": func() *core.Agent {
			return lead([]wefttest.Step{wefttest.ToolCalls(call("a", "r"), call("b", "r")), say("ok")}, core.Subagent("r", "r", many(2, u(math.MaxInt64, 3)), core.NoApproval()), core.UsageLimit(u(1000, 0)))
		},
		"model max": func() *core.Agent {
			return lead([]wefttest.Step{wefttest.ToolCalls(wefttest.Call{ID: "a", Name: "w"}).WithUsage(u(math.MaxInt64, 1)), say("ok")}, toolThat("w", func(context.Context) (string, error) { return "", nil }))
		},
		"past the limit": func() *core.Agent {
			return lead([]wefttest.Step{wefttest.ToolCalls(call("a", "r")), say("no")}, core.Subagent("r", "r", many(1, u(700, 3)), core.NoApproval()), core.UsageLimit(u(100, 0)))
		},
		"a panic after the spend": func() *core.Agent {
			q := core.Subagent("q", "q", many(1, u(50, 5)), core.NoApproval())
			return lead([]wefttest.Step{wefttest.ToolCalls(wefttest.Call{ID: "a", Name: "w"}), say("ok")}, toolThat("w", func(ctx context.Context) (string, error) {
				_, _ = q.Invoke(ctx, json.RawMessage(p))
				panic("boom")
			}))
		},
	}
}

func TestRunAndSessionUsage(t *testing.T) {
	for name, mk := range fieldsAgents() {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			run, rerr := mk().Generate(ctx, core.Prompt("go"))
			var re *core.RunError
			if errors.As(rerr, &re) {
				run = re.Result
			}
			st := thread.Memory()
			def := mustDefine(t, mk())
			w := mustWorker(t, st, def)
			s := st.Session(thread.SessionKey{ID: "s"})
			if _, err := s.Start(ctx, def); err != nil {
				t.Fatal(err)
			}
			turn, err := s.Send(ctx, core.User("go"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.Wake(ctx, s.Key()); err != nil {
				t.Fatal(err)
			}
			res, serr := turn.Wait(ctx)
			if fmt.Sprint(rerr) != fmt.Sprint(serr) {
				t.Errorf("run err %v, session err %v", rerr, serr)
			}
			if res.Run == nil || run == nil {
				t.Fatalf("run %+v %v, session %+v %v", run, rerr, res.Run, serr)
			}
			if res.Run.Usage != run.Usage || turnsUsage(t, s) != run.Usage {
				t.Errorf("run %+v, session %+v, Usage %+v", run.Usage, res.Run.Usage, turnsUsage(t, s))
			}
			for i := range run.Steps {
				if !reflect.DeepEqual(run.Steps[i].SubagentUsage, res.Run.Steps[i].SubagentUsage) {
					t.Errorf("step %d: run %v, session %v", i, run.Steps[i].SubagentUsage, res.Run.Steps[i].SubagentUsage)
				}
			}
			dump := func() string {
				var out []byte
				for ev, err := range turn.Events(ctx) {
					if err != nil {
						out = fmt.Appendf(out, "err %v", err)
						break
					}
					b, _ := json.Marshal(ev)
					out = append(out, b...)
					if f, ok := ev.Event.(core.RunFinish); ok && f.Usage != run.Usage {
						t.Errorf("RunFinish %+v, run %+v", f.Usage, run.Usage)
					}
				}
				return string(out)
			}
			if a, b := dump(), dump(); a != b {
				t.Errorf("replay differs:\n%s\n%s", a, b)
			}
		})
	}
}

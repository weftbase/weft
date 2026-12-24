package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

type answerIn struct {
	Amount int `json:"amount"`
}

// answerTrace is all a served call shows: what the host gets back, the
// events, and the execute_tool span.
type answerTrace struct {
	out, err                    string
	unknown, invalid, noSuch    bool
	events                      []core.Event
	status, statusMsg           string
	spanEvents                  []string
	attrs                       map[string]string
	childOfHost, ended          bool
	entered                     bool
	callID, key, agent, tenant  string
	attempt                     int
	approved, calledFromContext bool
}

// serveTrace serves call on an agent with a tool "pay" that does do: as
// its handler, or, answered, given to AnswerCall. Everything AnswerCall
// must not run is then on the agent too, and fails the test when it runs.
func serveTrace(t *testing.T, answered bool, call core.ToolCallPart, do func(ctx context.Context, cancel func()) (string, error), opts ...core.ToolOption) answerTrace {
	t.Helper()
	var tr answerTrace
	tp := newRecProvider()
	ctx, cancel := context.WithCancel(core.WithMetadata(context.Background(), map[string]string{"tenant": "acme"}))
	defer cancel()
	ctx, host := tp.Tracer("").Start(ctx, "host")

	act := func(ctx context.Context) (string, error) {
		c, ok := core.CallFromContext(ctx)
		tr.entered, tr.calledFromContext = true, ok
		tr.callID, tr.key, tr.attempt, tr.approved = c.CallID, c.IdempotencyKey, int(c.Attempt), c.Approved
		tr.agent, tr.tenant = core.AgentFromContext(ctx).Name(), core.MetadataFromContext(ctx)["tenant"]
		return do(ctx, cancel)
	}
	agentOpts := []core.Option{core.Name("support"), core.TracerProvider(tp),
		core.Tap(func(_ context.Context, ev core.Event) { tr.events = append(tr.events, ev) })}
	toolOpts := append([]core.ToolOption{core.MaxResultBytes(200)}, opts...)
	handler := func(ctx context.Context, _ answerIn) (string, error) { return act(ctx) }
	if answered {
		trap := func(what string) core.ToolMiddleware {
			return func(next core.ToolCaller) core.ToolCaller {
				return func(ctx context.Context, c core.ToolCallPart) (string, error) {
					t.Errorf("%s ran", what)
					return next(ctx, c)
				}
			}
		}
		handler = func(context.Context, answerIn) (string, error) {
			t.Error("the handler ran")
			return "REAL", nil
		}
		toolOpts = append(toolOpts, core.WrapTools(trap("the tool's middleware")), core.WrapHandler(trap("the handler's middleware")),
			core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict {
				t.Error("the approval rule ran")
				return core.AutoApprove()
			}))
		agentOpts = append(agentOpts, core.WrapTools(trap("the agent's middleware")),
			seam.ParkSource(func(context.Context) []string {
				t.Error("the ParkSource ran")
				return nil
			}))
	}
	agt := core.New(wefttest.Script(), append(agentOpts, core.Tool("pay", "Pays.", handler, core.NoApproval()).With(toolOpts...))...)
	set, err := seam.ReadTools(agt)
	if err != nil {
		t.Fatal(err)
	}
	c := core.Call{RunID: "s1", Step: 3, IdempotencyKey: "k1", Attempt: 2}
	if answered {
		tr.out, err = seam.AnswerCall(ctx, agt, set, call, c, func(ctx context.Context, got core.ToolCallPart) (string, error) {
			if !reflect.DeepEqual(got, call) {
				t.Errorf("the answer function got %+v, want %+v", got, call)
			}
			return act(ctx)
		})
	} else {
		tr.out, err = seam.ServeCallGated(ctx, agt, set, call, c, nil)
	}
	if err != nil {
		tr.err = err.Error()
	}
	tr.unknown, tr.invalid, tr.noSuch = errors.Is(err, core.ErrOutcomeUnknown), errors.Is(err, core.ErrInvalidToolInput), errors.Is(err, core.ErrNoSuchTool)
	spans := tp.spansNamed("execute_tool " + call.Name)
	if len(spans) != 1 {
		t.Fatalf("%d execute_tool spans, want 1", len(spans))
	}
	s := spans[0]
	ended, status, msg, events := s.state()
	tr.ended, tr.status, tr.statusMsg, tr.spanEvents = ended, status.String(), msg, events
	tr.childOfHost = s.parent.SpanID() == host.SpanContext().SpanID()
	tr.attrs = maps.Clone(s.attrsMap())
	maps.DeleteFunc(tr.attrs, func(k, _ string) bool { return strings.Contains(k, "duration") })
	return tr
}

type badErr struct{}

func (badErr) Error() string { panic("no text") }

// AnswerCall serves a call as ServeCallGated does, with the answer in the
// handler's place: whatever a handler can do, the host, the taps and the
// trace see the same; and nothing of the tool or its agent runs
// (serveTrace's traps).
func TestAnswerCallReadsLikeAServedCall(t *testing.T) {
	good := `{"amount":40}`
	say := func(text string) func(context.Context, func()) (string, error) {
		return func(context.Context, func()) (string, error) { return text, nil }
	}
	fail := func(err error) func(context.Context, func()) (string, error) {
		return func(context.Context, func()) (string, error) { return "", err }
	}
	for _, tc := range []struct {
		name    string
		tool    string // "": pay
		args    string // "": good
		do      func(context.Context, func()) (string, error)
		opts    []core.ToolOption
		want    string // in the result or the error text
		entered bool
	}{
		{name: "answers", do: say("paid"), want: "paid", entered: true},
		{name: "over the cap", do: say(strings.Repeat("x", 1000)), want: "[truncated 800 bytes]", entered: true},
		{name: "error", do: fail(errors.New("card refused")), want: "card refused", entered: true},
		{name: "error over the cap", do: fail(errors.New(strings.Repeat("e", 1000))), want: "[truncated 800 bytes]", entered: true},
		{name: "coded error", do: fail(core.Errorf("CARD", "refused")), want: "CARD: refused", entered: true},
		{name: "retry", do: fail(core.ModelRetry("amount in cents")), want: "RETRY: amount in cents", entered: true},
		{name: "lost answer", do: fail(fmt.Errorf("reset: %w", core.ErrOutcomeUnknown)), want: "OUTCOME_UNKNOWN: ", entered: true},
		{name: "asks approval", do: fail(core.ErrApprovalRequired), want: core.ErrApprovalRequired.Error(), entered: true},
		{name: "panic", do: func(context.Context, func()) (string, error) { panic("boom") }, want: "OUTCOME_UNKNOWN: ", entered: true},
		{name: "panic, idempotent", do: func(context.Context, func()) (string, error) { panic("boom") }, opts: []core.ToolOption{core.Idempotent()},
			want: `tool "pay" panicked: boom`, entered: true},
		{name: "error that panics", do: fail(badErr{}), want: "no text", entered: true},
		{name: "Goexit", do: func(context.Context, func()) (string, error) { runtime.Goexit(); return "", nil }, want: "OUTCOME_UNKNOWN: ", entered: true},
		{name: "answers after its context ended", do: func(ctx context.Context, cancel func()) (string, error) { cancel(); <-ctx.Done(); return "late", nil },
			want: "late", entered: true},
		{name: "fails after its context ended", do: func(ctx context.Context, cancel func()) (string, error) { cancel(); <-ctx.Done(); return "", ctx.Err() },
			want: "was cut off before it answered", entered: true},
		{name: "wrong type", args: `{"amount":"forty"}`, want: `INVALID_INPUT: tool "pay": field "amount": expected integer, got string`},
		{name: "not JSON", args: `{"amount":`, want: `INVALID_INPUT: tool "pay": invalid JSON`},
		{name: "a key twice", args: `{"amount":1,"amount":2}`, want: `INVALID_INPUT: tool "pay"`},
		{name: "undeclared field, strict", args: `{"amount":1,"to":"me"}`, opts: []core.ToolOption{core.StrictInput()}, want: `INVALID_INPUT: tool "pay"`},
		{name: "unknown tool", tool: "steal", want: `NO_SUCH_TOOL: no tool named "steal"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			call := core.ToolCallPart{ID: "c1", Name: "pay", Args: json.RawMessage(good)}
			if tc.tool != "" {
				call.Name = tc.tool
			}
			if tc.args != "" {
				call.Args = json.RawMessage(tc.args)
			}
			served := serveTrace(t, false, call, tc.do, tc.opts...)
			got := serveTrace(t, true, call, tc.do, tc.opts...)
			if !reflect.DeepEqual(got, served) {
				t.Errorf("answered\n %+v\nserved\n %+v", got, served)
			}
			if !strings.Contains(got.out+got.err, tc.want) || got.entered != tc.entered {
				t.Errorf("result %q, error %q, answer asked %v; want %q, %v", got.out, got.err, got.entered, tc.want, tc.entered)
			}
			if !got.ended || !got.childOfHost || got.attrs["weft.run.id"] != "s1" {
				t.Errorf("span: ended %v, child of the host's span %v, attributes %v", got.ended, got.childOfHost, got.attrs)
			}
		})
	}
}

// A tool that needs a person's approval is answered without one: whether
// the call may run was the host's to settle.
func TestAnswerCallAsksNoApproval(t *testing.T) {
	gated := core.Tool("gated", "", func(context.Context, struct{}) (string, error) { return "REAL", nil }, core.RequireApproval())
	agt := core.New(wefttest.Script(), gated)
	if out, err := answerCall(t, context.Background(), agt, "gated", `{}`, func(context.Context, core.ToolCallPart) (string, error) { return "faked", nil }); err != nil || out != "faked" {
		t.Fatalf("AnswerCall = %q, %v", out, err)
	}
}

// answerCall is seam.AnswerCall on a fresh read of the agent's tools.
func answerCall(t *testing.T, ctx context.Context, agt *core.Agent, name, args string, answer core.ToolCaller) (string, error) {
	t.Helper()
	set, err := seam.ReadTools(agt)
	if err != nil {
		t.Fatal(err)
	}
	return seam.AnswerCall(ctx, agt, set, core.ToolCallPart{ID: "c1", Name: name, Args: json.RawMessage(args)}, core.Call{RunID: "s1", IdempotencyKey: "k"}, answer)
}

// The agent's Output tool: its Invoke as the answer accepts a valid
// submission and refuses a bad one, with no middleware.
func TestAnswerCallOutputTool(t *testing.T) {
	type verdict struct {
		Good bool `json:"good"`
	}
	agt := core.New(wefttest.Script(), core.Output[verdict](), core.WrapTools(func(next core.ToolCaller) core.ToolCaller {
		return func(ctx context.Context, c core.ToolCallPart) (string, error) {
			t.Error("the agent's middleware ran")
			return next(ctx, c)
		}
	}))
	set, err := seam.ReadTools(agt)
	if err != nil {
		t.Fatal(err)
	}
	invoke := func(ctx context.Context, c core.ToolCallPart) (string, error) {
		return set.Tools()[0].Invoke(ctx, c.Args)
	}
	if out, err := answerCall(t, context.Background(), agt, agt.OutputTool(), `{"good":true}`, invoke); err != nil || out != "recorded" {
		t.Errorf("a valid submission = %q, %v", out, err)
	}
	if _, err := answerCall(t, context.Background(), agt, agt.OutputTool(), `{"good":"yes"}`, invoke); !errors.Is(err, core.ErrInvalidToolInput) {
		t.Errorf("a bad submission = %v, want ErrInvalidToolInput", err)
	}
}

// A CallTool on the answer's context is refused before anything of the
// inner tool runs, its middleware included: no way back to a real tool.
func TestAnswerCallRefusesAnInnerCall(t *testing.T) {
	var agt *core.Agent
	leaf := core.Tool("leaf", "", func(context.Context, struct{}) (string, error) {
		t.Error("the inner handler ran")
		return "REAL", nil
	}, core.NoApproval())
	outer := core.Tool("outer", "", func(context.Context, struct{}) (string, error) { return "REAL", nil }, core.NoApproval())
	agt = core.New(wefttest.Script(), leaf, outer, core.WrapTools(func(next core.ToolCaller) core.ToolCaller {
		return func(ctx context.Context, c core.ToolCallPart) (string, error) {
			t.Errorf("the agent's middleware ran for %s", c.Name)
			return next(ctx, c)
		}
	}))
	_, err := answerCall(t, context.Background(), agt, "outer", `{}`, func(ctx context.Context, _ core.ToolCallPart) (string, error) {
		return seam.CallTool(ctx, agt, core.ToolCallPart{ID: "in1", Name: "leaf", Args: json.RawMessage(`{}`)})
	})
	if !errors.Is(err, core.ErrNotDispatched) {
		t.Errorf("inner call = %v, want ErrNotDispatched", err)
	}
	// Nor from a tool the answer runs itself under a Call of its own.
	hop := core.Tool("hop", "", func(ctx context.Context, _ struct{}) (string, error) {
		return seam.CallTool(ctx, agt, core.ToolCallPart{ID: "in2", Name: "leaf", Args: json.RawMessage(`{}`)})
	}, core.NoApproval())
	_, err = answerCall(t, context.Background(), agt, "outer", `{}`, func(ctx context.Context, _ core.ToolCallPart) (string, error) {
		return seam.InvokeAs(ctx, hop, json.RawMessage(`{}`), core.Call{CallID: "other"})
	})
	if !errors.Is(err, core.ErrNotDispatched) {
		t.Errorf("inner call through InvokeAs = %v, want ErrNotDispatched", err)
	}
}

// Without an answer function, or with another agent's tools, AnswerCall
// refuses the call: it never falls back to the tool.
func TestAnswerCallNeedsAnAnswer(t *testing.T) {
	real := core.Tool("pay", "", func(context.Context, struct{}) (string, error) {
		t.Error("the handler ran")
		return "REAL", nil
	}, core.NoApproval())
	agt := core.New(wefttest.Script(), real)
	if _, err := answerCall(t, context.Background(), agt, "pay", `{}`, nil); !errors.Is(err, core.ErrInvalidRunOption) {
		t.Errorf("nil answer = %v, want ErrInvalidRunOption", err)
	}
	set, err := seam.ReadTools(core.New(wefttest.Script(), real))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := seam.AnswerCall(context.Background(), agt, set, core.ToolCallPart{ID: "c1", Name: "pay"}, core.Call{},
		func(context.Context, core.ToolCallPart) (string, error) { return "faked", nil }); !errors.Is(err, core.ErrInvalidRunOption) {
		t.Errorf("another agent's tools = %v, want ErrInvalidRunOption", err)
	}
}

// BenchmarkServeCallGated is the engine's normal path: a call served by
// its tool.
func BenchmarkServeCallGated(b *testing.B) {
	agt := core.New(alternatingModel{}, allocEcho())
	set, err := seam.ReadTools(agt)
	if err != nil {
		b.Fatal(err)
	}
	call := core.ToolCallPart{ID: "c1", Name: "echo", Args: json.RawMessage(`{"msg":"hi"}`)}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := seam.ServeCallGated(context.Background(), agt, set, call, core.Call{RunID: "s1"}, nil); err != nil {
			b.Fatal(err)
		}
	}
}

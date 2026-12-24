package core_test

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/mw"
	"github.com/weftbase/weft/core/wefttest"
)

// One rule for invalid option values: 0 means the default; a negative
// or out-of-range value is refused where the option is consumed — a
// panic where the call returns no error (New, Tool, a constructor), an
// error wrapping ErrInvalidRunOption where it does (Generate, Stream),
// before any model call. Nothing is silently ignored. This table is
// every core option that takes a number, a duration, a name or an enum.
func TestInvalidOptionValuesAreRefused(t *testing.T) {
	f := func(v float64) *float64 { return &v }
	n := func(v int) *int { return &v }
	noop := func(context.Context, struct{}) (string, error) { return "", nil }

	// Refused at construction: each builds (or tries to) and must panic.
	panics := []struct {
		name  string
		build func()
	}{
		{"MaxSteps(-1)", func() { core.New(wefttest.Script(), core.MaxSteps(-1)) }},
		{"Parallelism(-3)", func() { core.New(wefttest.Script(), core.Parallelism(-3)) }},
		{"MaxModelRetries(-1)", func() { core.MaxModelRetries(-1) }},
		{"DetectLoops(1)", func() { core.DetectLoops(1) }},
		{"DetectLoops(-1)", func() { core.DetectLoops(-1) }},
		{"UsageLimit(negative input)", func() { core.UsageLimit(core.Usage{InputTokens: -1}) }},
		{"UsageLimit(negative output)", func() { core.UsageLimit(core.Usage{OutputTokens: -5}) }},
		{"Name(bad name!)", func() { core.Name("bad name!") }},
		{"Name(leading dot)", func() { core.Name(".agent") }},
		{"Name(65 bytes)", func() { core.Name(strings.Repeat("a", 65)) }},
		{"Timeout(-1)", func() { core.Timeout(-1) }},
		{"ApprovalRuleTimeout(-1)", func() { core.ApprovalRuleTimeout(-time.Second) }},
		{"MaxResultBytes(-1)", func() { core.MaxResultBytes(-1) }},
		{"RequireApprovers(0)", func() { core.RequireApprovers(0) }},
		{"StepCountIs(0)", func() { core.StepCountIs(0) }},
		{"StepCountIs(-2)", func() { core.StepCountIs(-2) }},
		{"Thinking(level 99)", func() { core.New(wefttest.Script(), core.Thinking(core.ThinkingConfig{Level: 99})) }},
		{"Thinking(level -1)", func() { core.New(wefttest.Script(), core.Thinking(core.ThinkingConfig{Level: -1})) }},
		{"Thinking(budget -1)", func() { core.New(wefttest.Script(), core.Thinking(core.ThinkingConfig{Budget: -1})) }},
		{"ToolChoice(unknown mode)", func() {
			core.New(wefttest.Script(), core.ToolChoice(core.ToolChoiceConfig{Mode: "bogus"}))
		}},
		{"ToolChoice(Name under auto)", func() {
			core.New(wefttest.Script(), core.ToolChoice(core.ToolChoiceConfig{Name: "x"}))
		}},
		{"ToolChoice(named without Name)", func() {
			core.New(wefttest.Script(), core.ToolChoice(core.ToolChoiceConfig{Mode: core.ToolChoiceNamed}))
		}},
		{"Params(MaxTokens -1)", func() { core.New(wefttest.Script(), core.Params(core.RequestParams{MaxTokens: n(-1)})) }},
		{"Params(Temperature -0.5)", func() { core.New(wefttest.Script(), core.Params(core.RequestParams{Temperature: f(-0.5)})) }},
		{"Params(Temperature NaN)", func() { core.New(wefttest.Script(), core.Params(core.RequestParams{Temperature: f(math.NaN())})) }},
		{"Params(TopP 1.5)", func() { core.New(wefttest.Script(), core.Params(core.RequestParams{TopP: f(1.5)})) }},
		{"Params(TopP -0.1)", func() { core.New(wefttest.Script(), core.Params(core.RequestParams{TopP: f(-0.1)})) }},
		{"UsageLimit(reasoning)", func() { core.UsageLimit(core.Usage{OutputTokens: 9, ReasoningTokens: 5}) }},
		{"UsageLimit(cached input)", func() { core.UsageLimit(core.Usage{CachedInputTokens: 5}) }},
		{"UsageLimit(cache write)", func() { core.UsageLimit(core.Usage{CacheWriteTokens: 5}) }},
		{"Tool(Timeout(-1))", func() { core.Tool("t", "", noop, core.Timeout(-1), core.NoApproval()) }},
	}
	for _, c := range panics {
		t.Run("panics/"+c.name, func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatalf("%s did not panic; an invalid value is refused, never ignored", c.name)
				}
				if s, _ := r.(string); !strings.HasPrefix(s, "weft: ") {
					t.Errorf("panic %v: want a message starting %q", r, "weft: ")
				}
			}()
			c.build()
		})
	}

	// Refused per run: the run fails with ErrInvalidRunOption before
	// its first model call.
	runs := []struct {
		name string
		opt  core.RunOption
	}{
		{"MaxSteps(-1)", core.MaxSteps(-1)},
		{"Parallelism(-1)", core.Parallelism(-1)},
		{"Thinking(level 9)", core.Thinking(core.ThinkingConfig{Level: 9})},
		{"Thinking(budget -1)", core.Thinking(core.ThinkingConfig{Budget: -1})},
		{"ToolChoice(unknown mode)", core.ToolChoice(core.ToolChoiceConfig{Mode: "bogus"})},
		{"Params(MaxTokens -1)", core.Params(core.RequestParams{MaxTokens: n(-1)})},
		{"Params(TopP 2)", core.Params(core.RequestParams{TopP: f(2)})},
	}
	for _, c := range runs {
		t.Run("run/"+c.name, func(t *testing.T) {
			model := wefttest.Script(wefttest.Say("never"))
			_, err := core.New(model).Generate(context.Background(), c.opt, core.Prompt("x"))
			if !errors.Is(err, core.ErrInvalidRunOption) {
				t.Fatalf("err = %v, want ErrInvalidRunOption", err)
			}
			if len(model.Requests()) != 0 {
				t.Errorf("%d model calls; a refused run makes none", len(model.Requests()))
			}
		})
	}

	// 0 is the default.
	agt := core.New(wefttest.Script(), core.MaxSteps(0), core.Parallelism(0), core.MaxModelRetries(0), core.DetectLoops(0), core.Name(""))
	if agt.MaxSteps() != 10 || agt.Parallelism() != 4 || agt.MaxModelRetries() != 3 || agt.DetectLoops() != 0 {
		t.Errorf("zeros: MaxSteps %d, Parallelism %d, MaxModelRetries %d, DetectLoops %d; want the defaults 10, 4, 3, 0",
			agt.MaxSteps(), agt.Parallelism(), agt.MaxModelRetries(), agt.DetectLoops())
	}
	res, err := core.New(wefttest.Script(wefttest.Say("ok")), core.MaxSteps(3)).Generate(context.Background(),
		core.MaxSteps(0), core.Parallelism(0), core.Prompt("x"))
	if err != nil || res.Text() != "ok" {
		t.Errorf("run zeros: %v, %v; want the agent's values, ok", res, err)
	}
	// The valid edges are accepted.
	core.New(wefttest.Script(), core.MaxSteps(1), core.Parallelism(1), core.MaxModelRetries(1), core.DetectLoops(2),
		core.Name("a"), core.Name("agent-1.v2:prod_x"), core.Name(strings.Repeat("a", 64)),
		core.Params(core.RequestParams{Temperature: f(0), TopP: f(1), MaxTokens: n(0)}),
		core.Thinking(core.ThinkingConfig{Level: core.ThinkHigh, Budget: 0}),
		core.UsageLimit(core.Usage{}), core.Timeout(0), core.MaxResultBytes(0), core.StopWhen(core.StepCountIs(1)))
}

// A nil value of an option that takes a function, a middleware or a
// condition is ignored, whichever option it is given to: the agent is
// the one built without it, and it runs.
func TestNilOptionValuesAreIgnored(t *testing.T) {
	var none core.StopCondition
	for name, opt := range map[string]core.Option{
		"nil option":          nil,
		"StopWhen":            core.StopWhen(nil),
		"StopWhen nil value":  core.StopWhen(none, core.StepCountIs(9)),
		"StopWhen StopFunc":   core.StopWhen(core.StopFunc(nil)),
		"Tap":                 core.Tap(nil),
		"OnRunEnd":            core.OnRunEnd(nil),
		"PrepareStep":         core.PrepareStep(nil),
		"WrapModel":           core.WrapModel(nil),
		"WrapTools":           core.WrapTools(nil),
		"ToolSource":          core.ToolSource(nil),
		"Logger":              core.Logger(nil),
		"TracerProvider":      core.TracerProvider(nil),
		"LoggerProvider":      core.LoggerProvider(nil),
		"a tool's, all nil":   core.Tool("t", "", func(context.Context, struct{}) (string, error) { return "ok", nil }, nil, core.WrapTools(nil), core.WrapHandler(nil), core.Reconcile(nil), core.NoApproval()),
		"mw with nil loggers": core.Options(core.WrapModel(mw.Log(nil), mw.Retry(nil, mw.Classifier(nil)), mw.FallbackWhen(nil, nil)), core.WrapTools(mw.Audit(nil), mw.MapErrors(nil))),
	} {
		t.Run(name, func(t *testing.T) {
			tool := core.Tool("echo", "", func(context.Context, struct{}) (string, error) { return "ok", nil }, core.NoApproval())
			model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "echo"}), wefttest.Say("done"))
			res, err := core.New(model, tool, opt).Generate(context.Background(), core.Prompt("x"), nil, core.Steering(nil), core.OnMessages(nil))
			if err != nil || res.Text() != "done" {
				t.Errorf("text %q, err %v", res.Text(), err)
			}
		})
	}
}

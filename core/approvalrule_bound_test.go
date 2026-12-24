package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/mw"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// payWith is a "pay" tool judged by rule, with opts; ran counts its runs.
func payWith(ran *int, rule func(context.Context, core.ToolCallPart) core.Verdict, opts ...core.ToolOption) *core.ToolDef {
	return core.Tool("pay", "Pay.", func(context.Context, struct{}) (string, error) {
		*ran++
		return "paid", nil
	}, core.NoApproval()).With(append([]core.ToolOption{core.ApprovalRule(rule)}, opts...)...)
}

// sleeper is a rule that answers AutoApprove after d, honouring ctx
// (an answer once ctx ended is late), or, d negative, one that ignores
// ctx and answers only once release closes.
func sleeper(d time.Duration, release <-chan struct{}) func(context.Context, core.ToolCallPart) core.Verdict {
	return func(ctx context.Context, _ core.ToolCallPart) core.Verdict {
		if d < 0 {
			<-release
			return core.AutoApprove()
		}
		select {
		case <-time.After(d):
		case <-ctx.Done():
		}
		return core.AutoApprove()
	}
}

// A rule has a bound of its own: DefaultApprovalRuleTimeout, the
// agent's ApprovalRuleTimeout, or the tool's, which wins. Past it the
// call waits for a person (the late answer dropped), at the bound
// exactly, also when the rule ignores its context.
func TestApprovalRuleBound(t *testing.T) {
	for _, c := range []struct {
		name    string
		rule    time.Duration // how long the rule takes; negative: forever
		tool    []core.ToolOption
		agent   []core.Option
		waiting bool
		took    time.Duration
	}{
		{"default, within", 9 * time.Second, nil, nil, false, 9 * time.Second},
		{"default, past", 11 * time.Second, nil, nil, true, core.DefaultApprovalRuleTimeout},
		{"hangs past the tool's bound", -1, []core.ToolOption{core.ApprovalRuleTimeout(2 * time.Second)}, nil, true, 2 * time.Second},
		{"the agent's bound", 4 * time.Second, nil, []core.Option{core.ApprovalRuleTimeout(3 * time.Second)}, true, 3 * time.Second},
		{"the tool's over the agent's", 4 * time.Second, []core.ToolOption{core.ApprovalRuleTimeout(5 * time.Second)}, []core.Option{core.ApprovalRuleTimeout(3 * time.Second)}, false, 4 * time.Second},
		{"0 is the default", 11 * time.Second, []core.ToolOption{core.ApprovalRuleTimeout(0)}, nil, true, core.DefaultApprovalRuleTimeout},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ran := 0
				release := make(chan struct{})
				defer close(release) // a rule that ignored its ctx returns, late
				a := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{}`}), wefttest.Say("ok")),
					append([]core.Option{payWith(&ran, sleeper(c.rule, release), c.tool...)}, c.agent...)...)
				start := time.Now()
				res, err := a.Generate(context.Background(), core.Prompt("pay"))
				if err != nil {
					t.Fatal(err)
				}
				if waiting := len(res.ToolApprovals) == 1; waiting != c.waiting || ran != map[bool]int{true: 0, false: 1}[c.waiting] {
					t.Fatalf("waiting %v (%+v), ran %d; want waiting %v", waiting, res.ToolApprovals, ran, c.waiting)
				}
				if took := time.Since(start); took != c.took {
					t.Fatalf("the run took %v, want %v", took, c.took)
				}
			})
		})
	}
}

// A negative bound panics at construction, as an out-of-range quorum
// does; two approval rules on one tool panic naming what was given.
func TestApprovalRuleOptionPanics(t *testing.T) {
	approve := core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoApprove() })
	for _, c := range []struct {
		name string
		fn   func()
		want string
	}{
		{"negative bound", func() { core.ApprovalRuleTimeout(-time.Second) }, "ApprovalRuleTimeout(-1s)"},
		{"two RequireApproval", func() {
			core.Tool("t", "", func(context.Context, struct{}) (string, error) { return "", nil }, core.RequireApproval(), core.RequireApproval())
		}, "(RequireApproval, RequireApproval)"},
		{"two ApprovalRule", func() {
			core.Tool("t", "", func(context.Context, struct{}) (string, error) { return "", nil }, approve, approve)
		}, "(ApprovalRule, ApprovalRule)"},
		{"ApprovalRule then RequireApproval", func() {
			core.Tool("t", "", func(context.Context, struct{}) (string, error) { return "", nil }, approve, core.RequireApproval())
		}, "(ApprovalRule, RequireApproval)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			defer func() {
				if p := fmt.Sprint(recover()); !strings.Contains(p, c.want) {
					t.Fatalf("panic %q, want it to name %q", p, c.want)
				}
			}()
			c.fn()
		})
	}
}

// An ErrApprovalRequired a handler returns is an ordinary error, so
// MapErrors masks it as any other: its text (here a DSN with a
// password) never reaches the model. A call its own rule leaves to a
// person still waits under MapErrors, whatever the mapping makes of the
// error, in a run and served.
func TestMapErrorsMasksApprovalRequired(t *testing.T) {
	leak := core.Tool("lookup", "Look up.", func(context.Context, struct{}) (string, error) {
		return "", fmt.Errorf("%w: postgres://app:s3cret@db/orders", core.ErrApprovalRequired)
	}, core.NoApproval())
	a := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1", Args: `{}`}), wefttest.Say("ok")),
		leak, core.WrapTools(mw.MapErrors(nil)))
	res, err := a.Generate(context.Background(), core.Prompt("look"))
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := json.Marshal(res.Messages); strings.Contains(string(b), "s3cret") || len(res.ToolApprovals) != 0 {
		t.Fatalf("messages %s, waiting %+v: the error's text reached the model or the call waits", b, res.ToolApprovals)
	}

	ran := 0
	pay := core.Tool("pay", "Pay.", func(context.Context, struct{}) (string, error) { ran++; return "paid", nil }, core.RequireApproval())
	opaque := mw.MapErrors(func(error) error { return errors.New("something went wrong") })
	a = core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{}`}), wefttest.Say("ok")),
		pay, core.WrapTools(opaque))
	res, err = a.Generate(context.Background(), core.Prompt("pay"))
	if err != nil || len(res.ToolApprovals) != 1 || ran != 0 {
		t.Fatalf("run: %v, waiting %+v, ran %d; want the call waiting", err, res.ToolApprovals, ran)
	}
	if _, err := seam.ServeCallAs(context.Background(), a, core.ToolCallPart{ID: "c2", Name: "pay", Args: json.RawMessage(`{}`)}, core.Call{}); !errors.Is(err, core.ErrApprovalRequired) || ran != 0 {
		t.Fatalf("ServeCall = %v, ran %d; want ErrApprovalRequired, nothing run", err, ran)
	}
}

// A rule's ctx carries the run's metadata, as a tool handler's does: a
// rule deciding for a user reads the user there.
func TestApprovalRuleReadsTheRunsMetadata(t *testing.T) {
	var seen, handler map[string]string
	pay := core.Tool("pay", "Pay.", func(ctx context.Context, _ struct{}) (string, error) {
		handler = core.MetadataFromContext(ctx)
		return "paid", nil
	}, core.ApprovalRule(func(ctx context.Context, _ core.ToolCallPart) core.Verdict {
		seen = core.MetadataFromContext(ctx)
		return core.AutoApprove()
	}))
	a := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{}`}), wefttest.Say("ok")), pay)
	ctx := core.WithMetadata(context.Background(), map[string]string{"user": "u-7"})
	if _, err := a.Generate(ctx, core.Prompt("pay"), core.Metadata(map[string]string{"tenant": "acme"})); err != nil {
		t.Fatal(err)
	}
	if seen["user"] != "u-7" || seen["tenant"] != "acme" || fmt.Sprint(seen) != fmt.Sprint(handler) {
		t.Fatalf("rule read %v, handler %v; want the same run metadata", seen, handler)
	}
}

// A rule's refusal with no reason reads "DENIED", as in a durable
// session.
func TestAutoDenyWithNoReason(t *testing.T) {
	a := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{}`}), wefttest.Say("ok")),
		payWith(new(int), func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoDeny("") }))
	res, err := a.Generate(context.Background(), core.Prompt("pay"))
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Steps[0].Results[0].Content; got != "DENIED" {
		t.Fatalf("the model read %q, want DENIED", got)
	}
}

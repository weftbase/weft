package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
)

// A child tool's rule is asked in the parent's wake like any tool's, so
// under a push budget its bound is reserved (PushBudget.Rules) and a
// bound past the budget refuses the worker (ErrPushConfig); the child
// call itself takes no time of the wake.
func TestPushReservesAChildToolsRuleBound(t *testing.T) {
	for _, c := range []struct {
		rule time.Duration
		ok   bool
	}{{10 * time.Second, true}, {10*time.Second + time.Millisecond, false}} {
		ct := ChildTool("research", nil, RunsAgent("researcher"))
		ct.Rule = func(context.Context, core.ToolCallPart) (string, string) { return "", "" }
		ct.RuleTimeout = c.rule
		w := Worker{Budget: 10 * time.Second, ModelTimeout: time.Second, Tools: []Tool{ct}}
		b, err := w.push()
		if ok := err == nil; ok != c.ok || (!ok && !errors.Is(err, ErrPushConfig)) {
			t.Fatalf("rule bound %v: push() = %v, want accepted %v", c.rule, err, c.ok)
		}
		if c.ok && (b.Rules["research"] != c.rule || b.Tools["research"] != 0) {
			t.Fatalf("budget rules %v, tools %v: want the rule's bound reserved and no call time", b.Rules, b.Tools)
		}
	}
}

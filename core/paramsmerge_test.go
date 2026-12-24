package core_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
)

// A run-level Params merges with the agent's field by field: a field
// the run sets wins, a field it leaves unset keeps the agent's value,
// a field neither sets is not sent. Every field × agent set / run set /
// both / neither.
func TestParamsMergeFieldByField(t *testing.T) {
	f := func(v float64) *float64 { return &v }
	i := func(v int) *int { return &v }
	i64 := func(v int64) *int64 { return &v }
	fields := []struct {
		name       string
		agent, run core.RequestParams
		get        func(core.RequestParams) any
		agentWant  any
		runWant    any
	}{
		{"Temperature", core.RequestParams{Temperature: f(0.2)}, core.RequestParams{Temperature: f(0)},
			func(p core.RequestParams) any {
				if p.Temperature == nil {
					return nil
				}
				return *p.Temperature
			}, 0.2, 0.0},
		{"TopP", core.RequestParams{TopP: f(0.9)}, core.RequestParams{TopP: f(0.5)},
			func(p core.RequestParams) any {
				if p.TopP == nil {
					return nil
				}
				return *p.TopP
			}, 0.9, 0.5},
		{"MaxTokens", core.RequestParams{MaxTokens: i(512)}, core.RequestParams{MaxTokens: i(100)},
			func(p core.RequestParams) any {
				if p.MaxTokens == nil {
					return nil
				}
				return *p.MaxTokens
			}, 512, 100},
		{"Stop", core.RequestParams{Stop: []string{"A"}}, core.RequestParams{Stop: []string{"B"}},
			func(p core.RequestParams) any {
				if len(p.Stop) == 0 {
					return nil
				}
				b, _ := json.Marshal(p.Stop)
				return string(b)
			}, `["A"]`, `["B"]`},
		{"Seed", core.RequestParams{Seed: i64(7)}, core.RequestParams{Seed: i64(0)},
			func(p core.RequestParams) any {
				if p.Seed == nil {
					return nil
				}
				return *p.Seed
			}, int64(7), int64(0)},
	}
	for _, fd := range fields {
		for _, c := range []struct {
			name             string
			agentSet, runSet bool
			want             any
		}{
			{"neither", false, false, nil},
			{"agent", true, false, fd.agentWant},
			{"run", false, true, fd.runWant},
			{"both", true, true, fd.runWant},
		} {
			t.Run(fd.name+"/"+c.name, func(t *testing.T) {
				m := wefttest.Script(wefttest.Say("ok"))
				var agentOpts []core.Option
				if c.agentSet {
					agentOpts = append(agentOpts, core.Params(fd.agent))
				}
				var runOpts []core.RunOption
				if c.runSet {
					runOpts = append(runOpts, core.Params(fd.run))
				} else {
					// A run Params that sets another field: this one stays the agent's.
					other := 0.3
					if fd.name == "Temperature" {
						runOpts = append(runOpts, core.Params(core.RequestParams{TopP: &other}))
					} else {
						runOpts = append(runOpts, core.Params(core.RequestParams{Temperature: &other}))
					}
				}
				if _, err := core.New(m, agentOpts...).Generate(context.Background(), append(runOpts, core.Prompt("q"))...); err != nil {
					t.Fatal(err)
				}
				if got := fd.get(m.Requests()[0].Params); got != c.want {
					t.Errorf("%s = %v, want %v", fd.name, got, c.want)
				}
			})
		}
	}
}

// A run's MaxTokens of 0 is unset (0 means the default): the agent's
// cap stays, and with no agent cap none is sent.
func TestParamsMergeMaxTokensZeroKeepsTheAgents(t *testing.T) {
	zero, cap := 0, 512
	m := wefttest.Script(wefttest.Say("ok"), wefttest.Say("ok"))
	agt := core.New(m, core.Params(core.RequestParams{MaxTokens: &cap}))
	if _, err := agt.Generate(context.Background(), core.Params(core.RequestParams{MaxTokens: &zero}), core.Prompt("q")); err != nil {
		t.Fatal(err)
	}
	if got := m.Requests()[0].Params.MaxTokens; got == nil || *got != 512 {
		t.Errorf("MaxTokens = %v, want the agent's 512", got)
	}
	if _, err := core.New(m).Generate(context.Background(), core.Params(core.RequestParams{MaxTokens: &zero}), core.Prompt("q")); err != nil {
		t.Fatal(err)
	}
	if got := m.Requests()[1].Params.MaxTokens; got != nil {
		t.Errorf("MaxTokens = %v, want unset", *got)
	}
}

// Thinking merges by the same rule: a run's Level wins when set, its
// Budget when positive; the rest stays the agent's.
func TestThinkingMergeFieldByField(t *testing.T) {
	cases := []struct {
		name       string
		agent, run *core.ThinkingConfig
		want       core.ThinkingConfig
	}{
		{"neither", nil, nil, core.ThinkingConfig{}},
		{"agent", &core.ThinkingConfig{Level: core.ThinkHigh, Budget: 2048}, nil, core.ThinkingConfig{Level: core.ThinkHigh, Budget: 2048}},
		{"run", nil, &core.ThinkingConfig{Level: core.ThinkLow, Budget: 512}, core.ThinkingConfig{Level: core.ThinkLow, Budget: 512}},
		{"both", &core.ThinkingConfig{Level: core.ThinkHigh, Budget: 2048}, &core.ThinkingConfig{Level: core.ThinkLow, Budget: 512}, core.ThinkingConfig{Level: core.ThinkLow, Budget: 512}},
		{"run level only keeps the agent budget", &core.ThinkingConfig{Level: core.ThinkHigh, Budget: 2048}, &core.ThinkingConfig{Level: core.ThinkLow}, core.ThinkingConfig{Level: core.ThinkLow, Budget: 2048}},
		{"run budget only keeps the agent level", &core.ThinkingConfig{Level: core.ThinkHigh}, &core.ThinkingConfig{Budget: 512}, core.ThinkingConfig{Level: core.ThinkHigh, Budget: 512}},
		{"run Off over an agent budget: Off is sent, the adapter's Off wins", &core.ThinkingConfig{Level: core.ThinkHigh, Budget: 2048}, &core.ThinkingConfig{Level: core.ThinkOff}, core.ThinkingConfig{Level: core.ThinkOff, Budget: 2048}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m := wefttest.Script(wefttest.Say("ok"))
			var agentOpts []core.Option
			if c.agent != nil {
				agentOpts = append(agentOpts, core.Thinking(*c.agent))
			}
			runOpts := []core.RunOption{core.Prompt("q")}
			if c.run != nil {
				runOpts = append(runOpts, core.Thinking(*c.run))
			}
			if _, err := core.New(m, agentOpts...).Generate(context.Background(), runOpts...); err != nil {
				t.Fatal(err)
			}
			if got := m.Requests()[0].Thinking; got != c.want {
				t.Errorf("Thinking = %+v, want %+v", got, c.want)
			}
		})
	}
}

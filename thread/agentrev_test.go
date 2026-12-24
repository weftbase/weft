package thread_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// turnRecords returns the turn records of s with the given phase, their
// heads decoded into a new T each.
func turnHeads[T any](t *testing.T, s *thread.Session, phase string) []T {
	t.Helper()
	recs, err := thread.JournalOf(thread.StorageOf(s)).Read(context.Background(), s.Key(), 0, 0)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	var out []T
	for _, r := range recs {
		if r.Kind != journal.KindTurn || r.Phase != phase {
			continue
		}
		var h T
		if err := json.Unmarshal(r.Head, &h); err != nil {
			t.Fatalf("head of %s: %v", r.ID, err)
		}
		out = append(out, h)
	}
	return out
}

// The agent's instructions are part of agent_rev (J13): a deploy that
// changes only the prompt stamps a new agent_rev and adopts the open
// turn to it.
func TestInstructionsChangeAgentRevAndAdopt(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		refund := func() *core.ToolDef {
			return core.Tool("refund", "refunds", func(ctx context.Context, in struct{}) (string, error) { return "refunded", nil },
				core.RequireApproval())
		}
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"})),
			refund(), core.Instructions("prompt v1"), core.Name("test-agent")))
		turn, err := s.Send(ctx, core.User("refund it"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wait(t, turn); err != nil || stateNow(turn) != thread.TurnAwaitingApproval {
			t.Fatalf("parked: %v, %v", err, stateNow(turn))
		}
		starts := turnHeads[journal.TurnStartHead](t, s, journal.PhaseStart)
		if len(starts) != 1 || starts[0].AgentRev == "" {
			t.Fatalf("turn starts = %+v", starts)
		}
		mustClose(t, ctx, s)

		again := mustOpen(t, ctx, st, s.Key().ID, core.New(wefttest.Script(wefttest.Say("done")), refund(), core.Instructions("prompt v2"), core.Name("test-agent")))
		ps := mustPending(t, again)
		if len(ps) != 1 {
			t.Fatalf("Pending = %+v", ps)
		}
		// No handle of the turn parked in this process: Decide wakes the
		// session and returns nil; the turn ends in the background.
		if _, err := decideAll(ctx, again, approveCall("c1").Bind(ps[0])); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() bool { return len(turnHeads[journal.TurnEndHead](t, again, journal.PhaseEnd)) == 1 })
		adopts := turnHeads[journal.TurnAdoptHead](t, again, journal.PhaseAdopt)
		if len(adopts) != 1 {
			t.Fatalf("adopts = %+v, want one (the prompt changed)", adopts)
		}
		if a := adopts[0]; a.From.AgentRev != starts[0].AgentRev || a.To.AgentRev == a.From.AgentRev || a.To.AgentRev == "" {
			t.Errorf("adopt %+v from turn start rev %s", a, starts[0].AgentRev)
		}
	})
}

// modelCfgs returns the cfg hash of each model result of s, in order.
func modelCfgs(t *testing.T, s *thread.Session) []string {
	t.Helper()
	recs, err := thread.JournalOf(thread.StorageOf(s)).Read(context.Background(), s.Key(), 0, 0)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	var out []string
	for _, r := range recs {
		if r.Kind != journal.KindModel || r.Phase != journal.PhaseResult {
			continue
		}
		var h journal.ModelResultHead
		if err := json.Unmarshal(r.Head, &h); err != nil {
			t.Fatalf("head of %s: %v", r.ID, err)
		}
		if h.Req == nil || h.Req.Cfg == "" {
			t.Fatalf("model result %s has no cfg hash: %+v", r.ID, h)
		}
		out = append(out, h.Req.Cfg)
	}
	return out
}

// The agent's model params (Params, Thinking, ToolChoice, a Parallelism
// of 1) are what each model step's cfg hash and agent_rev cover
// (J13): the same params record the same hashes, any change records
// another, and resuming a turn under changed params adopts it.
func TestParamsChangeHashesAndAdopt(t *testing.T) {
	temp := func(v float64) *float64 { return &v }
	stamps := 0
	stamp := func(t *testing.T, ctx context.Context, st *thread.Storage, opts ...core.Option) (cfg, rev string) {
		t.Helper()
		noop := core.Tool("noop", "does nothing", func(ctx context.Context, in struct{}) (string, error) { return "", nil }, core.NoApproval())
		stamps++ // each its own agent, so its own name (the name is in no hash)
		name := core.Name(fmt.Sprintf("stamp-%d", stamps))
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("hi")), append([]core.Option{name, noop}, opts...)...))
		turn, err := s.Send(ctx, core.User("hello"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wait(t, turn); err != nil {
			t.Fatal(err)
		}
		cfgs, starts := modelCfgs(t, s), turnHeads[journal.TurnStartHead](t, s, journal.PhaseStart)
		if len(cfgs) != 1 || len(starts) != 1 {
			t.Fatalf("cfgs %v, starts %+v", cfgs, starts)
		}
		return cfgs[0], starts[0].AgentRev
	}
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		base := []core.Option{core.Params(core.RequestParams{Temperature: temp(0.2)})}
		cfg, rev := stamp(t, ctx, st, base...)
		if c, r := stamp(t, ctx, st, core.Params(core.RequestParams{Temperature: temp(0.2)})); c != cfg || r != rev {
			t.Errorf("same params: cfg %s/%s, agent_rev %s/%s", c, cfg, r, rev)
		}
		for name, opts := range map[string][]core.Option{
			"none":          nil,
			"temperature":   {core.Params(core.RequestParams{Temperature: temp(0.7)})},
			"thinking":      append([]core.Option{core.Thinking(core.ThinkingConfig{Level: core.ThinkHigh})}, base...),
			"tool choice":   append([]core.Option{core.ToolChoice(core.ToolChoiceConfig{Mode: core.ToolChoiceNone})}, base...),
			"parallelism 1": append([]core.Option{core.Parallelism(1)}, base...),
		} {
			if c, r := stamp(t, ctx, st, opts...); c == cfg || r == rev {
				t.Errorf("%s: kept cfg %s or agent_rev %s", name, c, r)
			}
		}

		refund := func() *core.ToolDef {
			return core.Tool("refund", "refunds", func(ctx context.Context, in struct{}) (string, error) { return "refunded", nil },
				core.RequireApproval())
		}
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"})),
			refund(), core.Params(core.RequestParams{Temperature: temp(0.2)}), core.Name("test-agent")))
		turn, err := s.Send(ctx, core.User("refund it"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wait(t, turn); err != nil || stateNow(turn) != thread.TurnAwaitingApproval {
			t.Fatalf("parked: %v, %v", err, stateNow(turn))
		}
		mustClose(t, ctx, s)
		again := mustOpen(t, ctx, st, s.Key().ID, core.New(wefttest.Script(wefttest.Say("done")), refund(),
			core.Params(core.RequestParams{Temperature: temp(0.9)}), core.Name("test-agent")))
		ps := mustPending(t, again)
		if len(ps) != 1 {
			t.Fatalf("Pending = %+v", ps)
		}
		if _, err := decideAll(ctx, again, approveCall("c1").Bind(ps[0])); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() bool { return len(turnHeads[journal.TurnEndHead](t, again, journal.PhaseEnd)) == 1 })
		adopts := turnHeads[journal.TurnAdoptHead](t, again, journal.PhaseAdopt)
		if len(adopts) != 1 || adopts[0].To.AgentRev == adopts[0].From.AgentRev || adopts[0].Cause != journal.CauseConfig {
			t.Fatalf("adopts = %+v, want one config adopt (the params changed)", adopts)
		}
		if cfgs := modelCfgs(t, again); len(cfgs) != 2 || cfgs[0] == cfgs[1] {
			t.Errorf("cfg hashes across the adopt = %v, want two that differ", cfgs)
		}
	})
}

// ModelTimeout is the definition's, not the agent's: like every other
// DefineOption it is not part of agent_rev, so a definition that sets
// it stamps its turns with the agent_rev of one that does not.
func TestModelTimeoutLeavesAgentRev(t *testing.T) {
	ctx := context.Background()
	revOf := func(opts ...any) string {
		s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Say("hi")), core.Name("test-agent")), opts...)
		talk(t, s, "hello")
		heads := turnHeads[struct {
			AgentRev string `json:"agent_rev"`
		}](t, s, journal.PhaseStart)
		if len(heads) != 1 || heads[0].AgentRev == "" {
			t.Fatalf("turn starts %+v", heads)
		}
		return heads[0].AgentRev
	}
	without, with := revOf(), revOf(thread.ModelTimeout(time.Minute))
	if without != with {
		t.Errorf("agent_rev %s without ModelTimeout, %s with it", without, with)
	}
	t.Logf("agent_rev %s", without)
}

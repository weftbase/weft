package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// bothWays is one agent and one conversation, run by Agent.Generate and
// by a session. A session's engine drives core's loop one model step at a
// time and applies the loop's rules itself, so every rule has two homes:
// this test is what keeps them equal.
type bothWays struct {
	name  string
	turns int // user messages sent; 0: one
	steps []wefttest.Step
	// agent builds the agent's options, once per way; ran logs a handler
	// that ran.
	agent func(ran func(string)) []core.Option
	// decide and handle answer each waiting call, in a run and in a
	// session.
	decide func(call core.ToolCallPart) core.Decision
	handle func(ctx context.Context, h *thread.ToolApprovalHandle) error
	// differs lists what the two ways may differ in (a key of outcome's
	// map) with the reason. A difference not listed fails the test, and so
	// does a listed one that is gone.
	differs map[string]string
}

// outcome is what a caller, the model and the outside world saw.
type outcome map[string]string

func (b bothWays) inputs() []string {
	in := []string{"go"}
	for i := 1; i < b.turns; i++ {
		in = append(in, fmt.Sprint("go on ", i))
	}
	return in
}

// see fills o with what the model was asked, the handlers that ran and
// the last turn's result.
func see(o outcome, m *wefttest.Model, ran []string, res *core.RunResult, err error, usage core.Usage) outcome {
	o["ran"] = strings.Join(ran, ",")
	o["usage"] = fmt.Sprintf("%+v", usage)
	if err != nil {
		o["error"] = err.Error()
	}
	if res != nil {
		o["text"] = res.Text()
		o["waiting"] = fmt.Sprint(len(res.ToolApprovals))
	}
	reqs := m.Requests()
	o["model calls"] = fmt.Sprint(len(reqs))
	var shown, results []string
	for i, r := range reqs {
		for _, msg := range r.Messages {
			for _, p := range msg.Content {
				if tr, ok := p.(core.ToolResultPart); ok && i == len(reqs)-1 {
					results = append(results, fmt.Sprintf("%v %q", tr.IsError, tr.Content))
				}
			}
			shown = append(shown, fmt.Sprintf("%d %s %d", i, msg.Role, len(msg.Content)))
		}
	}
	o["shown"], o["results"] = strings.Join(shown, "\n"), strings.Join(results, "\n")
	return o
}

// spent fills o with the usage on the last turn's result. A decided call
// makes two runs of what is one turn in a session, so there it says
// nothing.
func (b bothWays) spent(o outcome, res *core.RunResult) outcome {
	if res == nil || b.decide != nil {
		return o
	}
	o["result usage"] = fmt.Sprintf("%+v", res.Usage)
	for i, s := range res.Steps {
		o["subagents"] += fmt.Sprintf("%d %+v\n", i, s.SubagentUsage)
	}
	return o
}

func (b bothWays) run(t *testing.T) outcome {
	var ran []string
	m := wefttest.Script(b.steps...)
	a := core.New(m, append(b.agent(func(s string) { ran = append(ran, s) }), core.Name("bot"))...)
	var (
		msgs  []core.Message
		usage core.Usage
		res   *core.RunResult
		err   error
	)
	for _, in := range b.inputs() {
		res, err = a.Generate(t.Context(), core.Messages(msgs...), core.Prompt(in))
		for {
			var re *core.RunError
			if errors.As(err, &re) {
				res = re.Result
			}
			if res != nil {
				msgs, usage = res.Messages, usage.Add(res.Usage)
			}
			if err != nil || b.decide == nil || len(res.ToolApprovals) == 0 {
				break
			}
			var ds []core.Decision
			for _, p := range res.ToolApprovals {
				ds = append(ds, b.decide(p.Call))
			}
			res, err = a.Generate(t.Context(), res.Resume(ds...))
		}
	}
	return see(b.spent(outcome{}, res), m, ran, res, err, usage)
}

func (b bothWays) session(t *testing.T) outcome {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var ran []string
	m := wefttest.Script(b.steps...)
	def, err := thread.Define("bot", core.New(m, append(b.agent(func(s string) { ran = append(ran, s) }), core.Name("bot"))...))
	if err != nil {
		t.Fatal(err)
	}
	st := thread.Memory()
	w, err := thread.NewWorker(st, def)
	if err != nil {
		t.Fatal(err)
	}
	s := st.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	var res thread.Result
	var end error
	for _, in := range b.inputs() {
		turn, err := s.Send(ctx, core.User(in))
		if err != nil {
			t.Fatal(err)
		}
		for {
			if _, err := w.Wake(ctx, s.Key()); err != nil {
				t.Fatal(err)
			}
			if res, end = turn.Wait(ctx); end != nil || b.handle == nil || len(res.ToolApprovals) == 0 {
				break
			}
			for _, p := range res.ToolApprovals {
				if err := b.handle(ctx, st.ToolApproval(p.ID)); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	u, err := s.Usage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return see(b.spent(outcome{"waiting": fmt.Sprint(len(res.ToolApprovals))}, res.Run), m, ran, res.Run, end, u.Turns)
}

// one is a tool that logs its argument and answers "done N".
func one(name string, ran func(string), opts ...core.ToolOption) *core.ToolDef {
	type in struct {
		N int `json:"n"`
	}
	return core.Tool(name, name, func(_ context.Context, i in) (string, error) {
		ran(fmt.Sprint(name, i.N))
		return fmt.Sprint("done ", i.N), nil
	}, core.NoApproval()).With(opts...)
}

// toolThat is a tool that returns err, or runs fn.
func toolThat(name string, fn func(ctx context.Context) (string, error), opts ...core.ToolOption) *core.ToolDef {
	return core.Tool(name, name, func(ctx context.Context, _ struct{}) (string, error) { return fn(ctx) }, core.NoApproval()).With(opts...)
}

var stepUsage = core.Usage{InputTokens: 10, OutputTokens: 5}

// asks is a model step that calls tool id with args; cut, one the output
// limit ended; nothing, one that says nothing.
func asks(id, tool, args string) wefttest.Step { return asksBy(core.StopToolCalls, id, tool, args) }

func cut(id, tool, args string) wefttest.Step { return asksBy(core.StopMaxTokens, id, tool, args) }

func asksBy(why core.StopReason, id, tool, args string) wefttest.Step {
	return wefttest.Raw(core.ModelToolCall{ID: id, Name: tool, Args: json.RawMessage(args)}, core.ModelFinish{Reason: why, Usage: stepUsage})
}

func nothing() wefttest.Step {
	return wefttest.Raw(core.ModelFinish{Reason: core.StopEndTurn, Usage: stepUsage})
}

func TestRunAndSessionAgree(t *testing.T) {
	work := func(opts ...core.Option) func(func(string)) []core.Option {
		return func(ran func(string)) []core.Option { return append([]core.Option{one("work", ran)}, opts...) }
	}
	say := wefttest.Say
	hold := make(chan struct{})
	t.Cleanup(func() { close(hold) })
	delegates := []wefttest.Step{asks("c1", "research", `{"prompt":"x"}`), say("ok")}
	spends := func(n int64) *core.Agent {
		return core.New(wefttest.Script(say("found").WithUsage(core.Usage{InputTokens: n, OutputTokens: n})), core.Name("child"))
	}
	cases := []bothWays{
		{name: "a call and an answer", steps: []wefttest.Step{asks("c1", "work", `{"n":1}`), say("ok")}, agent: work()},
		{name: "a second turn", turns: 2, steps: []wefttest.Step{asks("c1", "work", `{"n":1}`), say("ok"), say("more")}, agent: work()},
		{name: "an empty answer", steps: []wefttest.Step{nothing()}, agent: work()},
		{name: "an empty answer after a call", steps: []wefttest.Step{asks("c1", "work", `{"n":1}`), nothing(), say("no")}, agent: work()},
		{name: "an empty answer, then a turn", turns: 2, steps: []wefttest.Step{nothing(), say("ok")}, agent: work()},
		{name: "an empty second turn", turns: 2, steps: []wefttest.Step{say("first"), nothing()}, agent: work(),
			differs: map[string]string{"text": "a session's result holds its own turn only; a run's holds the transcript it was given, whose last text is the first turn's"}},

		{name: "a cut step", steps: []wefttest.Step{cut("c1", "work", `{"n":1}`), asks("c2", "work", `{"n":2}`), say("ok")}, agent: work()},
		{name: "a cut step and StopWhen a call", steps: []wefttest.Step{cut("c1", "work", `{"n":1}`), say("no")}, agent: work(core.StopWhen(core.HasToolCall("work")))},
		{name: "a cut step and StopWhen a count", steps: []wefttest.Step{cut("c1", "work", `{"n":1}`), say("no")}, agent: work(core.StopWhen(core.StepCountIs(1)))},
		{name: "a cut step that calls a gated tool", steps: []wefttest.Step{cut("c1", "pay", `{"n":1}`), say("ok")},
			agent: func(ran func(string)) []core.Option { return []core.Option{one("pay", ran, core.RequireApproval())} }},
		{name: "a cut submission", steps: []wefttest.Step{cut("c1", "submit_output", `{"N":1}`), asks("c2", "submit_output", `{"N":1}`)},
			agent: work(core.Output[struct{ N int }]())},
		{name: "cut steps count toward MaxSteps", steps: []wefttest.Step{cut("c1", "work", `{"n":1}`), cut("c2", "work", `{"n":2}`), asks("c3", "work", `{"n":3}`), say("no")},
			agent: work(core.MaxSteps(3))},
		{name: "cut steps count toward UsageLimit", steps: []wefttest.Step{cut("c1", "work", `{"n":1}`), cut("c2", "work", `{"n":2}`), say("no")},
			agent: work(core.UsageLimit(core.Usage{OutputTokens: 7}))},
		{name: "cut steps count toward DetectLoops", steps: []wefttest.Step{cut("c1", "work", `{"n":1}`), cut("c2", "work", `{"n":1}`), say("no")},
			agent: work(core.DetectLoops(2))},

		{name: "arguments that are not JSON", steps: []wefttest.Step{asks("c1", "work", `{"n":1`), asks("c2", "work", `{"n":2}`), say("ok")}, agent: work(),
			differs: map[string]string{"results": "a journal holds JSON only, so the bad text is recorded as a JSON string and refused as one"}},
		{name: "no arguments", steps: []wefttest.Step{asks("c1", "work", ``), say("ok")}, agent: work()},
		{name: "bad arguments every time", steps: []wefttest.Step{asks("c1", "work", `{`), asks("c2", "work", `{`), say("no")}, agent: work(core.MaxSteps(2)),
			differs: map[string]string{"results": "as above"}},

		{name: "a tool that asks to retry for ever", steps: slices.Repeat([]wefttest.Step{asks("c1", "again", `{}`)}, 6), agent: func(func(string)) []core.Option {
			return []core.Option{toolThat("again", func(context.Context) (string, error) { return "", core.ModelRetry("again") })}
		}},
		{name: "what a subagent spends", steps: delegates, agent: func(func(string)) []core.Option {
			return []core.Option{core.Subagent("research", "Research.", spends(100), core.NoApproval())}
		}},
		{name: "what a subagent of a subagent spends", steps: delegates, agent: func(func(string)) []core.Option {
			mid := core.New(wefttest.Script(asks("k1", "deeper", `{"prompt":"y"}`), say("found")), core.Name("mid"), core.Subagent("deeper", "Deeper.", spends(1000), core.NoApproval()))
			return []core.Option{core.Subagent("research", "Research.", mid, core.NoApproval())}
		}},
		{name: "what a subagent that fails spent", steps: delegates, agent: func(func(string)) []core.Option {
			child := core.New(wefttest.Script(asks("k1", "nosuch", `{}`), wefttest.Fail(errors.New("down"))), core.Name("child"))
			return []core.Option{core.Subagent("research", "Research.", child, core.NoApproval())}
		}},
		{name: "a subagent that spends past the limit", steps: delegates, agent: func(func(string)) []core.Option {
			return []core.Option{core.Subagent("research", "Research.", spends(100), core.NoApproval()), core.UsageLimit(core.Usage{OutputTokens: 50})}
		}},
		{name: "a call that times out in its second subagent", steps: []wefttest.Step{asks("c1", "both", `{}`), say("ok")}, agent: func(func(string)) []core.Option {
			quick := core.Subagent("quick", "Quick.", spends(100), core.NoApproval())
			// The child never honours its context, so it is abandoned.
			stuck := core.Subagent("stuck", "Stuck.", core.New(wefttest.Script(asks("k1", "hold", `{}`)), core.Name("stuck"),
				toolThat("hold", func(context.Context) (string, error) { <-hold; return "", nil })), core.NoApproval())
			return []core.Option{toolThat("both", func(ctx context.Context) (string, error) {
				if _, err := quick.Invoke(ctx, json.RawMessage(`{"prompt":"x"}`)); err != nil {
					return "", err
				}
				return stuck.Invoke(ctx, json.RawMessage(`{"prompt":"x"}`))
			}, core.Timeout(time.Second))}
		}},
	}

	// What the model reads of one call that ends in some way.
	hang := func(ctx context.Context) (string, error) { <-ctx.Done(); return "", ctx.Err() }
	boom := func(context.Context) (string, error) { panic("boom") }
	lost := func(context.Context) (string, error) { return "", fmt.Errorf("net: %w", core.ErrOutcomeUnknown) }
	says := func(text string) func(context.Context) (string, error) {
		return func(context.Context) (string, error) { return text, nil }
	}
	fails := func(text string) func(context.Context) (string, error) {
		return func(context.Context) (string, error) { return "", errors.New(text) }
	}
	// Long enough that the call has started when it passes, on a slow
	// machine too: one that has not reads differently in a session.
	short := core.Timeout(500 * time.Millisecond)
	bytesReason := map[string]string{"results": "a journal holds valid UTF-8 only: a bad byte is recorded as U+FFFD"}
	for _, c := range []struct {
		tool    *core.ToolDef
		differs map[string]string
	}{
		{tool: toolThat("times out", hang, short)},
		{tool: toolThat("times out, idempotent", hang, short, core.Idempotent())},
		{tool: toolThat("panics", boom)},
		{tool: toolThat("panics, idempotent", boom, core.Idempotent())},
		{tool: toolThat("loses its answer", lost)},
		{tool: toolThat("loses its answer, idempotent", lost, core.Idempotent())},
		{tool: toolThat("fails", fails("no such order"))},
		{tool: toolThat("fails with no text", fails(""))},
		{tool: toolThat("answers nothing", says(""))},
		{tool: toolThat("answers a JSON string", says(`"q"`))},
		{tool: toolThat("answers more than the cap", says(strings.Repeat("y", 100<<10)))},
		{tool: toolThat("answers bad UTF-8", says("a\xffb<&>")), differs: bytesReason},
		{tool: toolThat("fails in bad UTF-8", fails("a\xffb<&>")), differs: bytesReason},
		{tool: toolThat("answers past the journal's cap", says(strings.Repeat("y", 3<<20)), core.MaxResultBytes(0)),
			differs: map[string]string{"results": "a record holds 2 MiB (journal.MaxInlineBytes)"}},
		{tool: toolThat("is denied", says("no"), core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoDeny("") }))},
		{tool: toolThat("is denied for a reason", says("no"), core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoDeny("why") }))},
	} {
		cases = append(cases, bothWays{name: "a tool that " + c.tool.Name, steps: []wefttest.Step{asks("c1", c.tool.Name, `{}`), say("ok")},
			agent: func(func(string)) []core.Option { return []core.Option{c.tool} }, differs: c.differs})
	}

	// What the model reads when a person answers a call.
	big := strings.Repeat("x", 100<<10)
	edit := json.RawMessage(`{"memo":"` + big + `","n":2}`)
	for _, c := range []struct {
		name   string
		out    string
		opts   []core.ToolOption
		decide func(call core.ToolCallPart) core.Decision
		handle func(ctx context.Context, h *thread.ToolApprovalHandle) error
	}{
		{name: "approves", decide: func(c core.ToolCallPart) core.Decision { return core.ApproveToolCall(c.ID) },
			handle: func(ctx context.Context, h *thread.ToolApprovalHandle) error { return h.Approve(ctx) }},
		{name: "denies", decide: func(c core.ToolCallPart) core.Decision { return core.DenyToolCall(c.ID, "no") },
			handle: func(ctx context.Context, h *thread.ToolApprovalHandle) error { return h.Deny(ctx, "no") }},
		{name: "denies without a reason", decide: func(c core.ToolCallPart) core.Decision { return core.DenyToolCall(c.ID, "") },
			handle: func(ctx context.Context, h *thread.ToolApprovalHandle) error { return h.Deny(ctx, "") }},
		{name: "answers", decide: func(c core.ToolCallPart) core.Decision { return core.ResolveToolCall(c.ID, `"quoted"`) },
			handle: func(ctx context.Context, h *thread.ToolApprovalHandle) error { return h.Resolve(ctx, `"quoted"`) }},
		{name: "answers more than the cap", decide: func(c core.ToolCallPart) core.Decision { return core.ResolveToolCall(c.ID, big) },
			handle: func(ctx context.Context, h *thread.ToolApprovalHandle) error { return h.Resolve(ctx, big) }},
		{name: "answers more than the tool's cap", opts: []core.ToolOption{core.MaxResultBytes(8)},
			decide: func(c core.ToolCallPart) core.Decision { return core.ResolveToolCall(c.ID, "ééééééé") },
			handle: func(ctx context.Context, h *thread.ToolApprovalHandle) error { return h.Resolve(ctx, "ééééééé") }},
		{name: "answers with a long error", decide: func(c core.ToolCallPart) core.Decision { return core.ResolveToolCallError(c.ID, big) },
			handle: func(ctx context.Context, h *thread.ToolApprovalHandle) error { return h.ResolveError(ctx, big) }},
		{name: "answers with an error of no text", decide: func(c core.ToolCallPart) core.Decision { return core.ResolveToolCallError(c.ID, "") },
			handle: func(ctx context.Context, h *thread.ToolApprovalHandle) error { return h.ResolveError(ctx, "") }},
		{name: "edits", decide: func(c core.ToolCallPart) core.Decision {
			return core.EditToolCall(c.ID, json.RawMessage(`{"n":2}`))
		},
			handle: func(ctx context.Context, h *thread.ToolApprovalHandle) error {
				return h.Edit(ctx, json.RawMessage(`{"n":2}`))
			}},
		{name: "edits past the cap", decide: func(c core.ToolCallPart) core.Decision { return core.EditToolCall(c.ID, edit) },
			handle: func(ctx context.Context, h *thread.ToolApprovalHandle) error { return h.Edit(ctx, edit) }},
		{name: "edits a call whose answer is past the cap", out: big,
			decide: func(c core.ToolCallPart) core.Decision { return core.EditToolCall(c.ID, json.RawMessage(`{"n":2}`)) },
			handle: func(ctx context.Context, h *thread.ToolApprovalHandle) error {
				return h.Edit(ctx, json.RawMessage(`{"n":2}`))
			}},
		{name: "edits a call with a tiny cap", opts: []core.ToolOption{core.MaxResultBytes(4)},
			decide: func(c core.ToolCallPart) core.Decision { return core.EditToolCall(c.ID, json.RawMessage(`{"n":2}`)) },
			handle: func(ctx context.Context, h *thread.ToolApprovalHandle) error {
				return h.Edit(ctx, json.RawMessage(`{"n":2}`))
			}},
	} {
		cases = append(cases, bothWays{name: "a person " + c.name, steps: []wefttest.Step{asks("c1", "pay", `{"n":1}`), say("ok")},
			agent: func(ran func(string)) []core.Option {
				return []core.Option{core.RawTool("pay", "p", nil, func(_ context.Context, raw json.RawMessage) (string, error) {
					ran(clip(string(raw)))
					return "paid" + c.out, nil
				}, core.NoApproval()).With(append(c.opts, core.RequireApproval())...)}
			}, decide: c.decide, handle: c.handle})
	}

	down := func(context.Context) []string { panic("breakpoints down") }
	named := func(names ...string) func(context.Context) []string {
		return func(context.Context) []string { return names }
	}
	type total struct{ N int }
	submits := []wefttest.Step{asks("c1", "submit_output", `{"N":1}`), say("no")}
	cases = append(cases,
		bothWays{name: "a park source that names a tool", steps: []wefttest.Step{asks("c1", "work", `{"n":1}`), say("no")}, agent: work(seam.ParkSource(named("work")))},
		bothWays{name: "a park source that names the submission", steps: submits, agent: work(core.Output[total](), seam.ParkSource(named("submit_output")))},
		bothWays{name: "a park source that panics", steps: []wefttest.Step{asks("c1", "work", `{"n":1}`), say("no")}, agent: work(seam.ParkSource(down))},
		bothWays{name: "a park source that panics, and a submission", steps: submits, agent: work(core.Output[total](), seam.ParkSource(down))},
		bothWays{name: "a park source that panics beside one that names the submission", steps: submits,
			agent: work(core.Output[total](), seam.ParkSource(down), seam.ParkSource(named("submit_output")))},
	)
	cases = append(cases, bothWays{name: "a tool that does not exist", steps: []wefttest.Step{asks("c1", "nosuch", `{}`), say("ok")}, agent: work()})

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			run, session := c.run(t), c.session(t)
			keys := maps.Clone(run)
			maps.Copy(keys, session)
			for _, k := range slices.Sorted(maps.Keys(keys)) {
				why, listed := c.differs[k]
				switch same := run[k] == session[k]; {
				case !same && !listed:
					t.Errorf("%s differ:\nrun     %s\nsession %s", k, clip(run[k]), clip(session[k]))
				case same && listed:
					t.Errorf("%s no longer differ (%s): take the entry out", k, why)
				}
			}
		})
	}
}

// clip shortens a long value for a failure's text.
func clip(s string) string {
	if len(s) <= 600 {
		return s
	}
	return fmt.Sprintf("%s… (%d bytes)", s[:600], len(s))
}

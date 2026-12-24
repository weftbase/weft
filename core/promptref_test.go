package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// seam.PromptInstructions: a run whose instructions came from a prompt
// file names the prompt, and an id stands for the text in every hash.
// otel's TestPromptRunLeaksNoHashOfItsText holds what no destination
// may receive.

var hex64 = regexp.MustCompile(`^[0-9a-f]{64}$`)

const renderedPrompt = "You help Zebulon Quux. Be brief."

func promptRef(id string) seam.PromptRef {
	return seam.PromptRef{Name: "support/reply", VersionID: "p1:abc", InstructionsID: id}
}

// promptRun is one run of three steps and every hash it reported.
type promptRun struct {
	instructions, override string
	steps                  []string // StepRecord.SystemHash
	span, runStart         map[string]string
	prompts                []recLogRecord
	sent                   []string // the system text of each request
}

// runPrompt runs an agent of three steps with opts. The snippet of its
// one tool is snippets[step].
func runPrompt(t *testing.T, snippets [3]string, agentOpts []core.Option, opts ...core.RunOption) promptRun {
	t.Helper()
	tp, lp := newRecProvider(), newRecLogProvider()
	reads := 0
	source := core.ToolSource(func() []*core.ToolDef {
		s := snippets[min(reads, 2)]
		reads++
		return []*core.ToolDef{reqEcho("echo", core.PromptSnippet(s))}
	})
	var start core.RunStart
	model := wefttest.Script(toolTurns(2)...)
	agt := core.New(model, append([]core.Option{core.Name("demo"), source, core.TracerProvider(tp), core.LoggerProvider(lp),
		core.Tap(func(_ context.Context, ev core.Event) {
			if rs, ok := ev.(core.RunStart); ok {
				start = rs
			}
		})}, agentOpts...)...)
	res, err := agt.Generate(context.Background(), append([]core.RunOption{core.RunID("r1"), core.Prompt("go")}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	r := promptRun{span: tp.find(t, "invoke_agent demo").attrsMap(), runStart: map[string]string{}, prompts: lp.ofKind(t, "prompt")}
	for _, req := range model.Requests() {
		r.sent = append(r.sent, req.System)
	}
	for _, e := range lp.ofKind(t, "event") {
		if e.attr("weft.event.type") == "run_start" {
			for _, kv := range e.attrs {
				r.runStart[string(kv.Key)] = kv.Value.AsString()
			}
		}
	}
	r.instructions, r.override = r.span["weft.instructions.hash"], r.span["weft.override.hash"]
	if start.InstructionsHash != r.instructions || r.runStart["weft.instructions.hash"] != r.instructions {
		t.Errorf("instructions hash: RunStart %q, run_start record %q, span %q", start.InstructionsHash, r.runStart["weft.instructions.hash"], r.instructions)
	}
	reqs := lp.ofKind(t, "request")
	if len(res.Steps) != 3 || len(reqs) != 3 {
		t.Fatalf("%d steps, %d request records, want 3 and 3", len(res.Steps), len(reqs))
	}
	for i, s := range res.Steps {
		r.steps = append(r.steps, s.SystemHash)
		if body := decodeRequest(t, reqs[i]); body.SystemHash != s.SystemHash || reqs[i].attr("weft.system.hash") != s.SystemHash {
			t.Errorf("step %d: StepRecord %q, request body %q, attribute %q", i, s.SystemHash, body.SystemHash, reqs[i].attr("weft.system.hash"))
		}
	}
	return r
}

func TestPromptInstructions(t *testing.T) {
	r := runPrompt(t, [3]string{}, nil, seam.PromptInstructions(renderedPrompt, promptRef("turn-1")))
	if want := []string{renderedPrompt, renderedPrompt, renderedPrompt}; !slices.Equal(r.sent, want) {
		t.Errorf("the model was sent %q", r.sent)
	}
	for where, attrs := range map[string]map[string]string{"span": r.span, "run_start": r.runStart} {
		if attrs["weft.prompt.name"] != "support/reply" || attrs["weft.prompt.version_id"] != "p1:abc" {
			t.Errorf("%s: prompt %q, version %q", where, attrs["weft.prompt.name"], attrs["weft.prompt.version_id"])
		}
	}
	for name, h := range map[string]string{"instructions": r.instructions, "override": r.override, "system": r.steps[0]} {
		if !hex64.MatchString(h) {
			t.Errorf("%s hash %q is not 64 lowercase hex digits", name, h)
		}
	}
	if r.instructions == sha(renderedPrompt) || r.steps[0] == sha(renderedPrompt) {
		t.Error("a hash of the rendered text was reported")
	}
	// As for any run: no snippet, so the system text is the instructions.
	if want := []string{r.instructions, r.instructions, r.instructions}; !slices.Equal(r.steps, want) {
		t.Errorf("system hashes %q, want the instructions' %q each", r.steps, r.instructions)
	}
	// The prompt record is written once and carries the text under the id.
	if len(r.prompts) != 1 {
		t.Fatalf("%d prompt records, want 1", len(r.prompts))
	}
	var body struct{ Hash, Text string }
	if err := json.Unmarshal([]byte(r.prompts[0].body), &body); err != nil || body.Text != renderedPrompt ||
		body.Hash != r.steps[0] || r.prompts[0].attr("weft.system.hash") != r.steps[0] {
		t.Errorf("prompt record %s (%v)", r.prompts[0].body, err)
	}
}

// The id alone decides the hashes: another id, other hashes for one
// text; another text under one id, the same hashes.
func TestPromptInstructionsIDStandsForTheText(t *testing.T) {
	run := func(text, id string) promptRun {
		return runPrompt(t, [3]string{"S", "S", "S"}, nil, seam.PromptInstructions(text, promptRef(id)))
	}
	a, again, other, text := run(renderedPrompt, "turn-1"), run(renderedPrompt, "turn-1"), run(renderedPrompt, "turn-2"), run("Another text.", "turn-1")
	same := func(x, y promptRun) [3]bool {
		return [3]bool{x.instructions == y.instructions, x.override == y.override, x.steps[0] == y.steps[0]}
	}
	if same(a, again) != [3]bool{true, true, true} {
		t.Error("one text under one id hashed differently in two runs")
	}
	if same(a, other) != [3]bool{} {
		t.Errorf("another id left a hash equal (instructions, override, system): %v", same(a, other))
	}
	if same(a, text) != [3]bool{true, true, true} {
		t.Errorf("the text entered a hash (instructions, override, system equal): %v", same(a, text))
	}
}

// Tool snippets that change during a run change the system hash, and
// back again; the instructions hash is fixed.
func TestPromptInstructionsFollowTheSnippets(t *testing.T) {
	r := runPrompt(t, [3]string{"Use echo.", "Use echo twice.", "Use echo."}, nil, seam.PromptInstructions(renderedPrompt, promptRef("turn-1")))
	if r.sent[0] == r.sent[1] || r.sent[0] != r.sent[2] {
		t.Fatalf("the model was sent %q", r.sent)
	}
	if r.steps[0] == r.steps[1] || r.steps[0] != r.steps[2] || r.steps[0] == r.instructions {
		t.Errorf("system hashes %q, instructions %q", r.steps, r.instructions)
	}
	if len(r.prompts) != 2 {
		t.Errorf("%d prompt records, want one per distinct text: 2", len(r.prompts))
	}
	for i, h := range r.steps {
		if h == sha(r.sent[i]) {
			t.Errorf("step %d reported the hash of its text", i)
		}
	}
}

// The text of a prompt's run is fixed: an agent with a PrepareStep,
// which may rewrite it, is refused before any model call.
func TestPromptInstructionsRefusesPrepareStep(t *testing.T) {
	model, prepared := wefttest.Script(wefttest.Say("never")), false
	agt := core.New(model, core.PrepareStep(func(_ context.Context, _ int, req core.ModelRequest) (core.ModelRequest, error) {
		prepared = true
		return req, nil
	}))
	_, err := agt.Generate(context.Background(), core.Prompt("go"), seam.PromptInstructions(renderedPrompt, promptRef("turn-1")))
	if !errors.Is(err, core.ErrInvalidRunOption) || !strings.Contains(err.Error(), "PrepareStep") ||
		!strings.Contains(err.Error(), "is fixed") || strings.Contains(err.Error(), "Zebulon") {
		t.Errorf("err = %v, want ErrInvalidRunOption saying the text is fixed", err)
	}
	if prepared || len(model.Requests()) != 0 {
		t.Errorf("PrepareStep ran: %v, model calls: %d; want neither", prepared, len(model.Requests()))
	}
}

// The last of Instructions and PromptInstructions wins, whole; without
// the seam the hashes are the text's and the prompt keys are absent.
func TestPromptInstructionsLastWins(t *testing.T) {
	agent := []core.Option{core.Instructions("agent")}
	for name, r := range map[string]promptRun{
		"over a prompt": runPrompt(t, [3]string{"S", "S", "S"}, agent, seam.PromptInstructions(renderedPrompt, promptRef("turn-1")), core.Instructions("plain")),
		"alone":         runPrompt(t, [3]string{"S", "S", "S"}, agent, core.Instructions("plain")),
	} {
		_, onSpan := r.span["weft.prompt.name"]
		_, onStart := r.runStart["weft.prompt.version_id"]
		if onSpan || onStart || r.instructions != sha("plain") || r.steps[0] != sha("plain\n\nS") || r.override != sha(`{"instructions":"plain"}`) {
			t.Errorf("%s: prompt keys %v/%v, instructions %q, system %q, override %q", name, onSpan, onStart, r.instructions, r.steps[0], r.override)
		}
	}
	r := runPrompt(t, [3]string{}, agent, core.Instructions("plain"), seam.PromptInstructions(renderedPrompt, promptRef("turn-1")))
	if r.sent[0] != renderedPrompt || r.span["weft.prompt.name"] != "support/reply" || r.instructions == sha(renderedPrompt) {
		t.Errorf("a prompt over Instructions: sent %q, span %v", r.sent[0], r.span)
	}
	// An agent whose own text is the rendered one has its hash at hand:
	// the run must not take it.
	r = runPrompt(t, [3]string{}, []core.Option{core.Instructions(renderedPrompt)}, seam.PromptInstructions(renderedPrompt, promptRef("turn-1")))
	if r.instructions == sha(renderedPrompt) || r.steps[0] == sha(renderedPrompt) {
		t.Error("the agent's own hash of the same text was reported")
	}
}

// A missing name, version or id fails the run before a model call, and
// neither the error nor the telemetry of the failed run holds the text
// or its hash.
func TestPromptInstructionsRefusesAnEmptyField(t *testing.T) {
	full := promptRef("turn-1")
	for name, ref := range map[string]seam.PromptRef{
		"Name":           {VersionID: full.VersionID, InstructionsID: full.InstructionsID},
		"VersionID":      {Name: full.Name, InstructionsID: full.InstructionsID},
		"InstructionsID": {Name: full.Name, VersionID: full.VersionID},
	} {
		tp := newRecProvider()
		model := wefttest.Script(wefttest.Say("never"))
		_, err := core.New(model, core.Name("demo"), core.TracerProvider(tp)).Generate(context.Background(),
			core.RunID("r1"), core.Prompt("go"), seam.PromptInstructions(renderedPrompt, ref))
		if !errors.Is(err, core.ErrInvalidRunOption) || !strings.Contains(err.Error(), name) || strings.Contains(err.Error(), "Zebulon") {
			t.Errorf("no %s: err = %v, want ErrInvalidRunOption naming the field", name, err)
		}
		if len(model.Requests()) != 0 {
			t.Errorf("no %s: the model was called", name)
		}
		if h := spanAttrsByID(t, tp, "r1")["weft.instructions.hash"]; h == sha(renderedPrompt) || !hex64.MatchString(h) {
			t.Errorf("no %s: instructions hash %q", name, h)
		}
	}
}

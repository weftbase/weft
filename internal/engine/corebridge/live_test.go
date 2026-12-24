package corebridge_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/engine/corebridge"
	"github.com/weftbase/weft/journal"
)

// With Request.Live set, Respond streams the step's run: each text,
// reasoning and argument delta reaches Live as the model sends it. The
// answer is the one Respond returns without Live.
func TestRespondStreamsToLive(t *testing.T) {
	script := func() core.Model {
		return wefttest.Script(
			wefttest.Raw(core.ModelReasoningDelta{Text: "think"}, core.ModelTextDelta{Text: "fu"}, core.ModelTextDelta{Text: "ll"},
				core.ModelFinish{Reason: core.StopEndTurn}),
		)
	}
	respond := func(live func(core.Event)) engine.Response {
		t.Helper()
		agent := core.New(script(), core.Name("bridge"))
		set, err := seam.ReadTools(agent)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := corebridge.Model{Agent: agent, Tools: set}.Respond(ctx, engine.Request{Step: "m1", Live: live})
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	var got []string
	streamedResp := respond(func(ev core.Event) {
		switch e := ev.(type) {
		case core.TextDelta:
			got = append(got, "text:"+e.Text)
		case core.ReasoningDelta:
			got = append(got, "reasoning:"+e.Text)
		default:
			got = append(got, "other")
		}
	})
	want := []string{"reasoning:think", "text:fu", "text:ll"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Live got %v, want %v", got, want)
	}
	if plain := respond(nil); !reflect.DeepEqual(streamedResp, plain) || plain.Message.Text() != "full" {
		t.Fatalf("streamed answer %+v, plain %+v; want the same, text full", streamedResp, plain)
	}
}

// The text a run stored is the one the provider is sent, an empty one
// too: the agent's own instructions never take its place. It is passed as
// a prompt's (seam.PromptInstructions): no hash core reports is the
// text's, and the steps of one run share theirs.
func TestRespondSendsTheStoredText(t *testing.T) {
	const secret = "You help Zebulon."
	ref := &journal.PromptRef{Name: "support", Version: "p1:abc"}
	hashes := map[string]string{} // by InstructionsID
	for _, c := range []struct {
		req  engine.Request
		want string
	}{
		{engine.Request{Step: "m1", System: secret, Prompt: ref, InstructionsID: "run-1"}, secret},
		{engine.Request{Step: "m2", System: secret, Prompt: ref, InstructionsID: "run-1", Index: 1}, secret},
		{engine.Request{Step: "m3", System: secret, Prompt: ref, InstructionsID: "run-2"}, secret},
		{engine.Request{Step: "m1", Prompt: ref, InstructionsID: "run-3"}, ""},
		{engine.Request{Step: "m1"}, "the agent's"},
	} {
		model := wefttest.Script(wefttest.Say("ok"))
		var start core.RunStart
		agent := core.New(model, core.Name("bridge"), core.Instructions("the agent's"), core.Tap(func(_ context.Context, ev core.Event) {
			if e, ok := ev.(core.RunStart); ok {
				start = e
			}
		}))
		set, err := seam.ReadTools(agent)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := (corebridge.Model{Agent: agent, Tools: set}).Respond(ctx, c.req)
		if err != nil {
			t.Fatal(err)
		}
		if got := model.Requests()[0].System; got != c.want {
			t.Errorf("prompt %v: the provider got %q, want %q", c.req.Prompt, got, c.want)
		}
		plain := journal.ChainHash([]byte(c.want))
		if c.req.Prompt == nil {
			if resp.SystemHash != plain {
				t.Errorf("no prompt: SystemHash %q, want the text's %q", resp.SystemHash, plain)
			}
			continue
		}
		if resp.SystemHash == plain || journal.TagH1+":"+start.InstructionsHash == plain {
			t.Errorf("%s: a hash of the text is reported: step %q, run start %q", c.req.Step, resp.SystemHash, start.InstructionsHash)
		}
		if h, ok := hashes[c.req.InstructionsID]; ok && h != start.InstructionsHash {
			t.Errorf("%s: two steps of one run report %q and %q", c.req.Step, h, start.InstructionsHash)
		}
		hashes[c.req.InstructionsID] = start.InstructionsHash
	}
	if hashes["run-1"] == hashes["run-2"] {
		t.Error("two runs share an instructions hash")
	}
}

package thread_test

import (
	"context"
	"embed"
	"fmt"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/prompt"
	"github.com/weftbase/weft/thread"
)

//go:embed testdata/prompts
var promptFiles embed.FS

// The instructions come from a prompt file, a Markdown text with declared
// values. A message sets values for its run and the runs after it, so the
// next message sends only what changes. Here the model answers with the
// instructions it was sent.
func ExampleInstructions() {
	ctx := context.Background()
	support, err := prompt.Load(promptFiles, "testdata/prompts/v1/support.md")
	if err != nil {
		fmt.Println(err)
		return
	}
	echo := wefttest.Respond(func(r wefttest.Request) wefttest.Step { return wefttest.Say(r.System) })
	def, err := thread.Define("support", core.New(wefttest.Script(echo, echo)), thread.Instructions(support))
	if err != nil {
		fmt.Println(err)
		return
	}
	store := thread.Memory()
	defer serve(store, def)()
	s := begin(store, def)

	ask := func(text string, opts ...thread.SendOption) {
		turn, err := s.Send(ctx, core.User(text), opts...)
		if err != nil {
			fmt.Println(err)
			return
		}
		res, err := turn.Wait(ctx)
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Println(res.Run.Text())
	}
	ask("Hello", thread.Values(map[string]any{"customer": "Acme", "vip": true}))
	ask("Shorter, please", thread.Values(map[string]any{"tone": "brief"}))
	// Output:
	// You help Acme. Be friendly. Offer a call back.
	// You help Acme. Be brief. Offer a call back.
}

// A run keeps its instructions until it ends. This one waits for an
// approval while a new version of the program, with a changed prompt file,
// takes over: the run ends on the old text, the next message gets the new
// one.
func ExampleInstructions_deploy() {
	ctx := context.Background()
	store := thread.Memory()
	// program is one version of the program: its Worker, with the prompt
	// file of that version.
	program := func(version string, steps ...wefttest.Step) (*thread.Definition, *thread.Worker) {
		support, err := prompt.Load(promptFiles, "testdata/prompts/"+version+"/support.md")
		if err != nil {
			panic(err)
		}
		refund := core.Tool("refund", "Refund an order.", func(context.Context, struct{}) (string, error) { return "refunded", nil }, core.RequireApproval())
		def, err := thread.Define("support", core.New(wefttest.Script(steps...), refund), thread.Instructions(support))
		if err != nil {
			panic(err)
		}
		w, err := thread.NewWorker(store, def)
		if err != nil {
			panic(err)
		}
		return def, w
	}
	echo := wefttest.Respond(func(r wefttest.Request) wefttest.Step { return wefttest.Say(r.System) })

	def, old := program("v1", wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}))
	s := begin(store, def)
	turn, err := s.Send(ctx, core.User("Refund my order"), thread.Values(map[string]any{"customer": "Acme"}))
	if err != nil {
		fmt.Println(err)
		return
	}
	_, _ = old.Wake(ctx, s.Key())
	res, _ := turn.Wait(ctx)
	fmt.Println(res.State)

	_, next := program("v2", echo, echo)
	_ = store.ToolApproval(res.ToolApprovals[0].ID).Approve(ctx)
	_, _ = next.Wake(ctx, s.Key())
	res, _ = turn.Wait(ctx)
	fmt.Println(res.Run.Text())

	turn, _ = s.Send(ctx, core.User("Thanks"))
	_, _ = next.Wake(ctx, s.Key())
	res, _ = turn.Wait(ctx)
	fmt.Println(res.Run.Text())
	fmt.Println(res.PromptName, res.Values)
	// Output:
	// awaiting_approval
	// You help Acme. Be friendly.
	// You are the support agent of Acme. Be friendly and short.
	// support map[customer:Acme tone:friendly]
}

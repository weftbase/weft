package thread_test

import (
	"context"
	"fmt"
	"iter"
	"strings"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// receiptReader is a model that starts a background task, and later
// reads its answer by the id its receipt line named.
type receiptReader struct{}

func (receiptReader) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	var task, last string
	for _, m := range req.Messages {
		for _, p := range m.Content {
			if r, ok := p.(core.ToolResultPart); ok {
				last = r.Content
				if id, ok := strings.CutPrefix(r.Content, "background task accepted; receipt "); ok {
					task = id
				}
			}
		}
		if m.Role == core.RoleUser {
			last = ""
		}
	}
	turn := wefttest.Say(last)
	switch prompt := req.Messages[len(req.Messages)-1].Text(); {
	case prompt == "Survey vendors.":
		turn = wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "research", Args: `{"prompt":"survey vendors"}`})
	case prompt == "Is it done?":
		turn = wefttest.ToolCalls(wefttest.Call{ID: "c2", Name: "research_result", Args: `{"id":"` + task + `"}`})
	case strings.HasPrefix(last, "background task accepted"):
		turn = wefttest.Say("Started.")
	}
	return wefttest.Script(turn).Stream(ctx, req)
}

// ModelControls gives the model tools over an Async subagent's tasks:
// here research_status and research_result. The model names a task by
// the id its receipt line named, and reads its answer once it finished.
func ExampleModelControls() {
	ctx := context.Background()
	researcher, err := thread.Define("researcher", core.New(wefttest.Script(wefttest.Say("Three vendors fit."))))
	if err != nil {
		fmt.Println(err)
		return
	}
	lead, err := thread.Define("lead", core.New(receiptReader{}),
		thread.Subagent("research", "Research a question in the background.", researcher,
			thread.Async(), thread.ModelControls(thread.ControlStatus, thread.ControlResult), thread.ToolPolicy(core.NoApproval())))
	if err != nil {
		fmt.Println(err)
		return
	}
	st := thread.Memory()
	stop := serve(st, lead)
	defer stop()
	s := begin(st, lead)

	turn, err := s.Send(ctx, core.User("Survey vendors."))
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
	for c, err := range s.Children(ctx) { // wait for the task, as a test does
		if err != nil {
			fmt.Println(err)
			return
		}
		if _, err := st.Session(c.Key).Turn(c.Turn).Wait(ctx); err != nil {
			fmt.Println(err)
			return
		}
	}

	turn, err = s.Send(ctx, core.User("Is it done?"))
	if err != nil {
		fmt.Println(err)
		return
	}
	if res, err = turn.Wait(ctx); err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(res.Run.Text())
	// Output:
	// Started.
	// Three vendors fit.
}

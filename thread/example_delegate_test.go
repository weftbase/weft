package thread_test

import (
	"context"
	"fmt"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// Code delegates a task to a child session: Delegate returns the Turn
// the task starts in the child, and a retry under the same key is the
// same child and the same turn.
func ExampleSession_Delegate() {
	ctx := context.Background()
	researcher, err := thread.Define("researcher", core.New(wefttest.Script(wefttest.Say("Three vendors fit."))))
	if err != nil {
		fmt.Println(err)
		return
	}
	lead, err := thread.Define("lead", core.New(wefttest.Script()))
	if err != nil {
		fmt.Println(err)
		return
	}
	st := thread.Memory()
	stop := serve(st, lead, researcher)
	defer stop()
	s := begin(st, lead)

	turn, err := s.Delegate(ctx, researcher, "survey vendors", thread.IdempotencyKey("job-42"))
	if err != nil {
		fmt.Println(err)
		return
	}
	res, err := turn.Wait(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(res.State, res.Run.Text())

	again, err := s.Delegate(ctx, researcher, "survey vendors", thread.IdempotencyKey("job-42"))
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("retry is the same turn:", again.ID() == turn.ID())
	// Output:
	// answered Three vendors fit.
	// retry is the same turn: true
}

// Children lists a session's child sessions: a subagent call of its model
// (Subagent and CallID set) and a delegation by code. Each child's handle
// is Storage.Session(child.Key).
func ExampleSession_Children() {
	ctx := context.Background()
	researcher, err := thread.Define("researcher", core.New(wefttest.Script(wefttest.Say("Monday."), wefttest.Say("Three vendors fit."))))
	if err != nil {
		fmt.Println(err)
		return
	}
	call := wefttest.ToolCalls(wefttest.Call{ID: "call-1", Name: "research", Args: `{"prompt":"when did it ship?"}`})
	lead, err := thread.Define("lead", core.New(wefttest.Script(call, wefttest.Say("It shipped Monday."))),
		thread.Subagent("research", "Research a question.", researcher, thread.ToolPolicy(core.NoApproval())))
	if err != nil {
		fmt.Println(err)
		return
	}
	st := thread.Memory()
	stop := serve(st, lead)
	defer stop()
	s := begin(st, lead)

	turn, err := s.Send(ctx, core.User("When did it ship?"))
	if err != nil {
		fmt.Println(err)
		return
	}
	if _, err := turn.Wait(ctx); err != nil {
		fmt.Println(err)
		return
	}
	job, err := s.Delegate(ctx, researcher, "survey vendors", thread.IdempotencyKey("job-42"))
	if err != nil {
		fmt.Println(err)
		return
	}
	if _, err := job.Wait(ctx); err != nil {
		fmt.Println(err)
		return
	}
	for child, err := range s.Children(ctx) {
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Printf("subagent=%q call=%q definition=%s state=%s: %s\n", child.Subagent, child.CallID, child.Definition, child.State, child.Result)
		msgs, err := st.Session(child.Key).Messages(ctx)
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Println("  the child's first message:", msgs[0].Text())
	}
	// Output:
	// subagent="research" call="call-1" definition=researcher state=answered: Monday.
	//   the child's first message: when did it ship?
	// subagent="" call="" definition=researcher state=answered: Three vendors fit.
	//   the child's first message: survey vendors
}

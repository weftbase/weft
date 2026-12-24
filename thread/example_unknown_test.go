package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// A refund was cut off: nobody knows whether the money went out, and the
// run went on without it. A person sees the call, looks at the bank by the
// payment key, and says what happened. NotDone is taken only once the old
// call is expected to be over; Done at any time. An applied answer
// is final, and the model reads it with the next message.
func ExampleStorage_UnknownCall() {
	ctx := context.Background()
	st := thread.Memory()
	type refundInput struct {
		Order int `json:"order"`
		Euros int `json:"euros"`
	}
	small := core.ApprovalRule(func(_ context.Context, call core.ToolCallPart) core.Verdict {
		var in refundInput
		if json.Unmarshal(call.Args, &in) == nil && in.Euros <= 50 {
			return core.AutoApprove()
		}
		return core.AskApprover()
	})
	refund := core.Tool("refund", "Pay money back for an order.",
		func(ctx context.Context, in refundInput) (string, error) {
			return "", fmt.Errorf("%w: the bank did not answer", core.ErrOutcomeUnknown)
		}, small)
	agent := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", Args: `{"order":7,"euros":40}`}),
		wefttest.Say("I could not confirm the refund. A colleague checks it."),
	), refund, core.Name("support"))
	s, stop := served(st, agent)
	defer stop()
	turn, _ := s.Send(ctx, core.User("Refund order 7."))
	fmt.Println(settle(turn).Text())

	calls, err := s.UnknownCalls(ctx) // its own and its subagents'
	if err != nil {
		fmt.Println(err)
		return
	}
	c := calls[0]
	fmt.Println(c.State, c.Call.Name, string(c.Call.Args), "look it up by its key:", c.IdempotencyKey != "")

	h := st.UnknownCall(c.ID) // what a screen or a link carries
	var early *thread.TooEarlyError
	if err := h.NotDone(ctx, "no refund at the bank", thread.Actor("lea")); errors.As(err, &early) {
		fmt.Println("too early, not before c.NotDoneFrom:", early.NotBefore.Equal(c.NotDoneFrom))
	}
	if err := h.Done(ctx, "refund re_123, 40 EUR", thread.Actor("lea"), thread.WaitApplied()); err != nil {
		fmt.Println(err)
		return
	}
	err = h.NotDone(ctx, "I see nothing", thread.Actor("tom"))
	fmt.Println("tom comes second:", errors.Is(err, thread.ErrUnknownCallClosed))

	c, _ = h.Info(ctx)
	fmt.Println(c.State, c.Answer.Outcome, "by", c.Answer.By)
	// Output:
	// I could not confirm the refund. A colleague checks it.
	// open refund {"order":7,"euros":40} look it up by its key: true
	// too early, not before c.NotDoneFrom: true
	// tom comes second: true
	// closed done by lea
}

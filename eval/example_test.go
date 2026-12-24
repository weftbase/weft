package eval_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"testing/fstest"

	"github.com/weftbase/weft"
	"github.com/weftbase/weft/eval"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/wefttest"
)

type order struct {
	ID int `json:"id"`
}

// shop is an app's agent; here its model is a script.
func shop(steps ...wefttest.Step) *thread.Definition {
	never := func(context.Context, order) (string, error) { panic("a tool ran in a trial") }
	def, err := thread.Define("shop", weft.New(wefttest.Script(steps...),
		weft.Tool("find_order", "Finds an order.", never, weft.NoApproval()),
		weft.Tool("refund", "Pays an order back.", never, weft.RequireApproval())))
	if err != nil {
		panic(err)
	}
	return def
}

var t *testing.T // in a real test, the function's own

// The agent must look an order up before it pays: a check reads the order
// of the calls in the trial's session.
func ExampleTrial_Session() {
	suite := eval.Suite{
		Name:       "refund",
		Cases:      os.DirFS("evals/refund"),
		Definition: shop(),
		MaxTokens:  600_000,
		Setup: func(tr *eval.Trial) {
			tr.Fake("refund", func(context.Context, json.RawMessage) (string, error) { return "paid", nil })
			tr.Check("looked up first", func(ctx context.Context) (string, error) {
				messages, err := tr.Session().Messages(ctx)
				if err != nil {
					return "", err
				}
				found := false
				for _, m := range messages {
					for _, p := range m.Content {
						call, ok := p.(weft.ToolCallPart)
						switch {
						case ok && call.Name == "find_order":
							found = true
						case ok && call.Name == "refund" && !found:
							return "refund was called before find_order", nil
						}
					}
				}
				return "", nil
			})
		},
	}
	_ = func() { eval.Test(t, suite) } // in func TestRefund(t *testing.T)
}

// A program plays a suite itself and reads the result.
func ExampleRun() {
	res, err := eval.Run(context.Background(), eval.Suite{
		Name: "orders",
		Cases: fstest.MapFS{"late-parcel.json": {Data: []byte(`{
  "weft_case": 1,
  "title": "A late parcel is found",
  "must": true,
  "tools": {"find_order": [{"args": {"id": 7}, "result": {"status": "late"}}]},
  "turns": [{"user": "Where is order 7?", "checks": {"answer_has": ["late"]}}]
}`)}},
		Definition: shop(wefttest.ToolCalls(wefttest.Call{Name: "find_order", Args: `{"id":7}`}), wefttest.Say("It is late.")),
		Repeats:    1,
		MaxTokens:  1000,
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(res.Verdict == eval.VerdictPass, res.Totals.Passed, "of", res.Totals.Trials)
	// Output: true 1 of 1
}

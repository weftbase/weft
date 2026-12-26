package thread_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// A Summarizer of the user's gets, byte for byte, what weft 0.29.1 gave it:
// testdata/own-summarizer-input.json was written by this test at v0.29.1. It
// covers tool calls and results, a range that ends with an answer, a
// previous summary and the instructions.
func TestOwnSummarizerInputIsUnchanged(t *testing.T) {
	ctx := context.Background()
	lookup := core.Tool("lookup", "Look up.", func(context.Context, struct {
		ID string `json:"id"`
	}) (string, error) {
		return "found 42", nil
	}, core.Idempotent(), core.NoApproval())
	steps := append([]wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1", Args: `{"id":"x7"}`})}, says(6)...)
	sum := &sumRec{}
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(steps...), core.Name("test-agent"), lookup),
		thread.Compaction(thread.CompactionConfig{KeepRecent: 2, Estimator: eachOne{}, Summarizer: sum, SummaryInstructions: "keep ids"}))
	talk(t, s, "q1", "q2", "q3")
	compactNow(t, s)
	talk(t, s, "q4")
	compactNow(t, s, thread.SummaryInstructions("be short"))
	got, err := json.MarshalIndent(sum.calls(), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	want, err := os.ReadFile("testdata/own-summarizer-input.json")
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(want) {
		t.Errorf("the Summarizer was given\n%s\nweft 0.29.1 gave it\n%s", got, want)
	}
}

// eachOne estimates each message as one token.
type eachOne struct{}

func (eachOne) Estimate(m []core.Message) int64 { return int64(len(m)) }

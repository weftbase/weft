package corebridge_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/engine/corebridge"
	"github.com/weftbase/weft/wefttest"
)

// Summarizer makes one text step under the prompt with the output cap;
// a max_tokens finish is ErrSummaryTruncated.
func TestSummarizer(t *testing.T) {
	in := engine.SummaryInput{Messages: []core.Message{core.User("long talk")}, PrevSummary: "before", SystemPrompt: "SYS", MaxTokens: 100}
	m := wefttest.Script(wefttest.Say("  the summary  "))
	sum, err := corebridge.Summarizer{Model: m}.Summarize(ctx, in)
	if err != nil || sum.Text != "the summary" {
		t.Fatalf("summary %+v, %v", sum, err)
	}
	req := m.Requests()[0]
	if req.System != "SYS" || *req.Params.MaxTokens != 100 || len(req.Messages) != 2 || !strings.Contains(req.Messages[0].Text(), "before") || len(req.Tools) != 0 {
		t.Fatalf("request %+v", req)
	}
	if _, err := (corebridge.Summarizer{Model: wefttest.Script(wefttest.Truncated("half"))}).Summarize(ctx, in); !errors.Is(err, engine.ErrSummaryTruncated) {
		t.Fatalf("truncated: %v", err)
	}
}

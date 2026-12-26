package corebridge

import (
	"context"
	"fmt"
	"strings"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/compaction"
	"github.com/weftbase/weft/internal/engine"
)

// Summarizer is the engine.CompactSummarizer of a core model: the
// agent's own (Agent.Model) or a cheaper one. Each summary is one text
// step under the summary prompt, capped at the input's MaxTokens, with
// no tools and no cache hints, over compaction.SummaryInput: the range's
// tool calls as text, and a user message that asks for the summary last; a max_tokens finish is
// engine.ErrSummaryTruncated, never half a summary.
type Summarizer struct {
	Model core.Model
}

// Summarize implements engine.CompactSummarizer.
func (s Summarizer) Summarize(ctx context.Context, in engine.SummaryInput) (engine.Summary, error) {
	info := core.InfoOf(s.Model)
	input := compaction.SummaryInput(in.PrevSummary, in.Messages)
	sum, err := s.text(ctx, in.SystemPrompt, input, int(in.MaxTokens))
	if err != nil {
		return engine.Summary{}, err
	}
	sum.Provider, sum.Model = info.Provider, info.Name
	return sum, nil
}

// text is one summary step over the model's stream, the loop's stream
// contract enforced: one ModelFinish, nothing after it.
func (s Summarizer) text(ctx context.Context, system string, input []core.Message, maxTokens int) (engine.Summary, error) {
	req := core.ModelRequest{System: system, Messages: input, Params: core.RequestParams{MaxTokens: &maxTokens}}
	var sb strings.Builder
	var usage core.Usage
	var stop core.StopReason
	finished := false
	for ev, err := range s.Model.Stream(ctx, req) {
		if err != nil {
			return engine.Summary{}, fmt.Errorf("summarizer: %w", err)
		}
		if finished {
			return engine.Summary{}, fmt.Errorf("%w: the summarizer stream continued after ModelFinish", core.ErrModelContract)
		}
		switch ev := ev.(type) {
		case core.ModelTextDelta:
			sb.WriteString(ev.Text)
		case core.ModelFinish:
			usage, stop, finished = ev.Usage, ev.Reason, true
		}
	}
	switch {
	case !finished:
		return engine.Summary{}, fmt.Errorf("%w: the summarizer stream ended without ModelFinish", core.ErrModelContract)
	case stop == core.StopMaxTokens:
		return engine.Summary{}, fmt.Errorf("%w: the summarizer stopped at %d output tokens", engine.ErrSummaryTruncated, maxTokens)
	}
	return engine.Summary{Text: strings.TrimSpace(sb.String()), Usage: usage}, nil
}

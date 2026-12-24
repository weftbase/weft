package thread_test

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// exampleTalk runs one turn per prompt, waiting for each.
func exampleTalk(s *thread.Session, prompts ...string) {
	for _, p := range prompts {
		turn, _ := s.Send(context.Background(), core.User(p))
		_, _ = turn.Wait(context.Background())
	}
}

// wakeEach runs one turn per prompt, each by a wake of w.
func wakeEach(w *thread.Worker, s *thread.Session, prompts ...string) {
	ctx := context.Background()
	for _, p := range prompts {
		_, _ = s.Send(ctx, core.User(p))
		_, _ = w.Wake(ctx, s.Key())
	}
}

// fixedSummarizer answers every summary with its text.
type fixedSummarizer string

func (f fixedSummarizer) Summarize(context.Context, thread.SummaryInput) (thread.Summary, error) {
	return thread.Summary{Text: string(f)}, nil
}

// Compaction configures a definition's compaction with one struct:
// here a 200,000-token window armed with a cheaper summary model, rate
// limited, and a hook that skips every compaction while a flag is set.
// The zero CompactionConfig is the default.
func ExampleCompaction() {
	var cheap core.Model = wefttest.Script()
	var frozen bool
	def, err := thread.Define("support", core.New(wefttest.Script()), thread.Compaction(thread.CompactionConfig{
		Window: 200_000, Reserve: 16_000, KeepRecent: 20_000,
		SummaryModel: cheap, MinTurnsBetween: 3,
		SummaryInstructions: "keep every order id",
		Before: func(context.Context, *thread.Preparation) (thread.CompactionVerdict, error) {
			if frozen {
				return thread.SkipCompaction(), nil
			}
			return thread.KeepPlan(), nil
		},
	}))
	fmt.Println(def.Name(), err)
	_, err = thread.Define("support", core.New(wefttest.Script()), thread.Compaction(thread.CompactionConfig{Window: 1000, Reserve: 5000}))
	fmt.Println(errors.Is(err, thread.ErrCompactConfig))
	// Output:
	// support <nil>
	// true
}

// Worker.Compact summarizes the older part of a session now, under the
// definition's CompactionConfig, and returns the plan it offered; the
// next wake writes it. With IdempotencyKey a retry never compacts twice.
func ExampleWorker_Compact() {
	ctx := context.Background()
	s, w := local(thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("assistant")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: fixedSummarizer("We agreed on the plan.")}))
	wakeEach(w, s, "q1", "q2", "q3")

	plan, err := w.Compact(ctx, s.Key(), thread.SummaryInstructions("keep the order ids"), thread.Actor("ops:7"), thread.IdempotencyKey("c1"))
	fmt.Println(plan.Reason, plan.Summary, err)
	_, _ = w.Wake(ctx, s.Key())
	msgs, err := s.Messages(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(len(msgs), strings.Contains(msgs[0].Text(), "We agreed on the plan."))
	// Output:
	// manual We agreed on the plan. <nil>
	// 2 true
}

// PreviewCompaction computes the compaction Compact would offer now
// without writing it (the cut, the summary, the token estimate, to
// inspect or approve), under the CompactionConfig of the definition the
// Worker serves it with, and ApplyCompaction offers the plan as it
// stands for the next wake. Nothing to compact is an error saying why.
func ExampleWorker_PreviewCompaction() {
	ctx := context.Background()
	s, w := local(thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("assistant")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: fixedSummarizer("We agreed on the plan.")}))
	_, err := w.PreviewCompaction(ctx, s.Key())
	fmt.Println(errors.Is(err, thread.ErrNothingToCompact))
	wakeEach(w, s, "q1", "q2", "q3")

	plan, _ := w.PreviewCompaction(ctx, s.Key())
	fmt.Println("plan:", plan.Summary, plan.TokensBefore > 0)
	_ = s.ApplyCompaction(ctx, plan)
	_, _ = w.Wake(ctx, s.Key())
	msgs, err := s.Messages(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(strings.Contains(msgs[0].Text(), "We agreed on the plan."))
	// Output:
	// true
	// plan: We agreed on the plan. true
	// true
}

// ApplyCompaction validates a plan against the leaf's path: a boundary
// off the path is refused, matchable with errors.Is.
func ExampleSession_ApplyCompaction() {
	ctx := context.Background()
	s, w := local(thread.Memory(), core.New(wefttest.Script(says(2)...), core.Name("assistant")))
	wakeEach(w, s, "q1", "q2")

	plan, _ := w.PreviewCompaction(ctx, s.Key())
	plan.FirstKept = "r_nowhere"
	err := s.ApplyCompaction(ctx, plan)
	fmt.Println(errors.Is(err, thread.ErrInvalidCompaction))
	// Output:
	// true
}

// SummarizeAbandoned leaves a branch behind as a summary: the new line's
// context carries it in the abandoned branch's place.
func ExampleSummarizeAbandoned() {
	ctx := context.Background()
	s, w := local(thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("assistant")))
	wakeEach(w, s, "base", "try a rewrite")
	var firstEnd string
	for e, err := range s.Entries(ctx) {
		if err != nil {
			fmt.Println(err)
			return
		}
		if e.Kind == thread.KindTurn && e.Phase == thread.PhaseEnd {
			firstEnd = e.ID
			break
		}
	}
	_ = s.Branch(ctx, firstEnd, thread.SummarizeAbandoned(func(context.Context, []core.Message) (string, error) {
		return "A rewrite was tried and dropped.", nil
	}))
	_, _ = w.Wake(ctx, s.Key())
	msgs, err := s.Messages(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	ctxt := msgs
	fmt.Println(ctxt[0].Text())
	fmt.Println(strings.Contains(ctxt[len(ctxt)-1].Text(), "A rewrite was tried and dropped."))
	// Output:
	// base
	// true
}

// KeepPlan lets a compaction go on with the Before hook's edits: the
// hook sees every compaction before the summarizer runs, and a
// redaction hook rewrites p.Messages, so the summarizer is fed the
// redacted range.
func ExampleKeepPlan() {
	ctx := context.Background()
	sum := &sumRec{}
	redact := func(_ context.Context, p *thread.Preparation) (thread.CompactionVerdict, error) {
		for i, m := range p.Messages {
			if strings.Contains(m.Text(), "4111") {
				p.Messages[i] = core.User("[card number redacted]")
			}
		}
		return thread.KeepPlan(), nil
	}
	s, w := local(thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("assistant")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: sum, Before: redact}))
	wakeEach(w, s, "my card is 4111 1111", "q2", "q3")
	_, _ = w.Compact(ctx, s.Key())
	_, _ = w.Wake(ctx, s.Key())
	fmt.Println(sum.calls()[0].Messages[0].Text())
	// Output:
	// [card number redacted]
}

// CheckSummary validates each summary: a rejected one is retried, and
// one the check keeps rejecting is never stored.
func ExampleCompactionConfig_checkSummary() {
	ctx := context.Background()
	summarizer := wefttest.Script(wefttest.Say("too short"), wefttest.Say("Goal: ship. Progress: done."))
	s, w := local(thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("assistant")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, SummaryModel: summarizer, CheckSummary: func(sum thread.Summary) error {
		if !strings.Contains(sum.Text, "Goal:") {
			return errors.New("no Goal heading")
		}
		return nil
	}}))
	wakeEach(w, s, "q1", "q2", "q3")
	_, _ = w.Compact(ctx, s.Key())
	_, _ = w.Wake(ctx, s.Key())
	msgs, err := s.Messages(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(strings.Contains(msgs[0].Text(), "Goal: ship."))
	// Output:
	// true
}

// SummaryModel summarizes with a different, cheaper model; its cost
// lands in the ledger's own bucket, never mixed with the turns'.
func ExampleCompactionConfig_summaryModel() {
	ctx := context.Background()
	cheap := wefttest.Script(wefttest.Say("summary"))
	s, w := local(thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("assistant")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, SummaryModel: cheap}))
	wakeEach(w, s, "q1", "q2", "q3")
	_, _ = w.Compact(ctx, s.Key())
	_, _ = w.Wake(ctx, s.Key())
	usage, err := s.Usage(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	u := usage
	fmt.Println(u.Turns.InputTokens, u.Summaries.InputTokens > 0)
	// Output:
	// 30 true
}

// ClearOldToolResults is the cheap pre-pass: when the trigger fires, old
// tool results are stubbed, and if that is enough no summary is made — a
// trim record lands instead, and the records keep the results.
func ExampleClearOldToolResults() {
	big := strings.Repeat("x", 6000)
	read := core.Tool("read", "reads", func(context.Context, struct{}) (string, error) { return big, nil }, core.Idempotent(), core.NoApproval())
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "read"}), wefttest.Say("one"),
		wefttest.ToolCalls(wefttest.Call{ID: "c2", Name: "read"}), wefttest.Say("two").WithUsage(core.Usage{InputTokens: 3600}),
		wefttest.Say("three"))
	s, w := local(thread.Memory(), core.New(model, read, core.Name("assistant")), thread.Compaction(thread.CompactionConfig{Window: 4000, Reserve: 500, KeepRecent: 500, Trimmer: thread.ClearOldToolResults(1)}))
	wakeEach(w, s, "read", "read again", "go on")
	fmt.Println(toolResults(s)[0])
	// Output:
	// [cleared tool result read c1]
}

// Trigger replaces the trigger's condition: here, compact as soon as
// the reported input passes half the window.
func ExampleCompactionConfig_trigger() {
	ctx := context.Background()
	model := wefttest.Script(wefttest.Say("a1"), wefttest.Say("a2").WithUsage(core.Usage{InputTokens: 60_000}), wefttest.Say("a3"))
	s, w := local(thread.Memory(), core.New(model, core.Name("assistant")), thread.Compaction(thread.CompactionConfig{Window: 100_000, KeepRecent: 1, Summarizer: fixedSummarizer("earlier talk"), Trigger: func(in thread.TriggerInput) bool { return in.LastInput > in.Window/2 }}))
	wakeEach(w, s, "q1", "q2", "q3")
	msgs, err := s.Messages(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(strings.Contains(msgs[0].Text(), "earlier talk"))
	// Output:
	// true
}

// Summarizer swaps text production — just the text: the cut and the
// record stay the session's.
func ExampleCompactionConfig_summarizer() {
	ctx := context.Background()
	s, w := local(thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("assistant")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: fixedSummarizer("from my summarizer")}))
	wakeEach(w, s, "q1", "q2", "q3")
	_, _ = w.Compact(ctx, s.Key())
	_, _ = w.Wake(ctx, s.Key())
	msgs, err := s.Messages(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(msgs[0].Text())
	// Output:
	// <weft-summary>
	// from my summarizer
	// </weft-summary>
}

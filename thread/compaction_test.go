package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// Ported from the format-7 compaction_test.go, compaction_hooks_test.go,
// compaction_trim_test.go, compactopts_test.go, compactopts_more_test.go
// and custom_reserved_test.go. Format 8: a compaction
// is a critical `compaction` record the next wake appends from an inbox
// row; a session's history comes only from turns (no hand-appended
// entries), and the algorithm lives in internal/compaction (its cut and
// trigger tables are tested there).

// sumRec is a Summarizer that records what it was asked and answers
// "summary N".
type sumRec struct {
	mu   sync.Mutex
	ins  []thread.SummaryInput
	fail error
}

func (r *sumRec) Summarize(_ context.Context, in thread.SummaryInput) (thread.Summary, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fail != nil {
		return thread.Summary{}, r.fail
	}
	r.ins = append(r.ins, in)
	return thread.Summary{Text: "summary " + string(rune('0'+len(r.ins))), Usage: core.Usage{InputTokens: 7, OutputTokens: 3}}, nil
}

func (r *sumRec) calls() []thread.SummaryInput {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]thread.SummaryInput(nil), r.ins...)
}

// says is a script of n plain answers "a1".."an".
func says(n int) []wefttest.Step {
	out := make([]wefttest.Step, n)
	for i := range out {
		out[i] = wefttest.Say("a" + string(rune('1'+i)))
	}
	return out
}

// heavy is a script of n answers each reporting input past a 4000
// window's line: the trigger reads the provider's report.
func heavy(n int) []wefttest.Step {
	out := says(n)
	for i := range out {
		out[i] = out[i].WithUsage(core.Usage{InputTokens: 3900, OutputTokens: 5})
	}
	return out
}

// talk runs one turn per text and fails the test on an error.
func talk(t *testing.T, s *thread.Session, texts ...string) {
	t.Helper()
	for _, x := range texts {
		turn, err := s.Send(context.Background(), core.User(x))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wait(t, turn); err != nil {
			t.Fatalf("turn %q: %v", x, err)
		}
	}
}

// compactions lists the session's compaction records' heads.
func compactions(t *testing.T, s *thread.Session) []thread.CompactionPlan {
	t.Helper()
	var out []thread.CompactionPlan
	for _, e := range records(t, s) {
		if e.Kind != journal.KindCompaction {
			continue
		}
		var c thread.CompactionPlan // the payload's text and stubs, the head's facts over them
		if len(e.Payload.Inline) > 0 {
			if err := json.Unmarshal(e.Payload.Inline, &c); err != nil {
				t.Fatal(err)
			}
		}
		if err := json.Unmarshal(e.Head, &c); err != nil {
			t.Fatal(err)
		}
		c.ID = e.ID
		out = append(out, c)
	}
	return out
}

// compactNow offers a manual compaction and waits for its wake.
func compactNow(t *testing.T, s *thread.Session, opts ...thread.CompactOption) {
	t.Helper()
	ctx := context.Background()
	if err := workerCompact(ctx, s, opts...); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	idle(t, ctx, s)
}

// long is a message heavy enough to cross a small window.
func long(c string) string { return strings.Repeat(c, 4000) }

// recordID is the id of the n-th (1-based) record of kind and phase.
func recordID(t *testing.T, s *thread.Session, kind, phase string, n int) string {
	t.Helper()
	for _, e := range mustEntries(t, s) {
		if e.Kind == kind && e.Phase == phase {
			if n--; n == 0 {
				return e.ID
			}
		}
	}
	t.Fatalf("no record %s/%s #%d", kind, phase, n)
	return ""
}

// The trigger end to end: past window − reserve the session compacts
// before the next model call (reason threshold); the model is shown the
// summary behind the marker, then the kept tail; the raw records stay.
func TestCompactionEndToEnd(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		sum := &sumRec{}
		model := wefttest.Script(heavy(4)...)
		s := mustCreate(t, ctx, st, core.New(model, core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{Window: 4000, Reserve: 500, KeepRecent: 500, Summarizer: sum}))
		talk(t, s, long("a"), long("b"), long("c"), "short")
		cs := compactions(t, s)
		if len(cs) == 0 || cs[0].Reason != thread.ReasonThreshold || cs[0].Summary == "" {
			t.Fatalf("compactions = %+v, want a threshold summary", cs)
		}
		got := mustMessages(t, s)
		if !strings.HasPrefix(got[0].Text(), "<weft-summary>\n") {
			t.Errorf("context starts %q, want the summary marker", got[0].Text())
		}
		if !hasText(s, long("a")) {
			t.Error("the summarized records were deleted")
		}
		last := model.Requests()[len(model.Requests())-1].Messages
		if !strings.HasPrefix(last[0].Text(), "<weft-summary>") {
			t.Error("the model was not shown the compacted context")
		}
		if u := mustUsage(t, reopen(t, ctx, st, s)); u.Summaries.InputTokens == 0 {
			t.Errorf("summary usage not in its own bucket: %+v", u)
		}
	})
}

// Iterative compaction: the second summarizer call carries the previous
// summary and only the messages past that compaction's boundary.
func TestCompactionIterative(t *testing.T) {
	ctx := context.Background()
	sum := &sumRec{}
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(6)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: sum}))
	talk(t, s, "q1", "q2", "q3")
	compactNow(t, s)
	talk(t, s, "q4", "q5")
	compactNow(t, s)
	calls := sum.calls()
	if len(calls) != 2 {
		t.Fatalf("summarizer called %d times", len(calls))
	}
	if calls[1].PrevSummary != "summary 1" {
		t.Errorf("second PrevSummary = %q", calls[1].PrevSummary)
	}
	for _, m := range calls[1].Messages {
		if m.Text() == "q1" || m.Text() == "q2" {
			t.Errorf("second range re-summarized %q", m.Text())
		}
	}
	if cs := compactions(t, s); len(cs) != 2 || cs[1].Summary != "summary 2" {
		t.Errorf("compactions = %+v", cs)
	}
	if got := mustMessages(t, s)[0].Text(); !strings.Contains(got, "summary 2") {
		t.Errorf("context leads with %q", got)
	}
}

// Uncompact undoes the latest compaction on the path: the raw context
// returns (the compaction was a view, never a rewrite).
func TestCompactionUndo(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}))
		talk(t, s, "q1", "q2", "q3")
		before := contextTexts(s)
		compactNow(t, s)
		if equalStrings(contextTexts(s), before) {
			t.Fatal("the compaction changed nothing")
		}
		if err := s.Uncompact(ctx); err != nil {
			t.Fatal(err)
		}
		idle(t, ctx, s)
		if got := contextTexts(reopen(t, ctx, st, s)); !equalStrings(got, before) {
			t.Errorf("after Uncompact = %v, want %v", got, before)
		}
	})
}

// With no window the trigger and the trimmer are off: nothing compacts
// on its own, and a manual Compact still works. A window is only ever
// the configuration's (no model or adapter supplies one): a ModelWindows
// entry for another model leaves the agent's model with none.
func TestCompactionNoWindow(t *testing.T) {
	ctx := context.Background()
	for name, cfg := range map[string]thread.CompactionConfig{
		"no window":           {Trimmer: thread.ClearOldToolResults(0)},
		"another model's one": {Reserve: 500, ModelWindows: map[core.ModelInfo]int64{{Provider: "other", Name: "m"}: 4000}},
	} {
		t.Run(name, func(t *testing.T) {
			sum := &sumRec{}
			cfg.Summarizer, cfg.KeepRecent = sum, 1
			s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(4)...), core.Name("test-agent")), thread.Compaction(cfg))
			talk(t, s, long("a"), long("b"), long("c"), "d")
			if n := len(compactions(t, s)); n != 0 {
				t.Fatalf("%d automatic compactions", n)
			}
			compactNow(t, s)
			if cs := compactions(t, s); len(cs) != 1 || cs[0].Reason != thread.ReasonManual {
				t.Errorf("manual compaction = %+v", cs)
			}
		})
	}
}

// The model-visible compaction bytes are golden-pinned (ADR 0020 §2):
// the marker, and a whole compacted context — summary behind the marker,
// then the kept tail from its first kept record.
func TestCompactionGoldens(t *testing.T) {
	marker, err := json.Marshal(core.User("<weft-summary>\nSUMMARY TEXT\n</weft-summary>"))
	if err != nil {
		t.Fatal(err)
	}
	wantGolden(t, "summary-marker.txt", append(marker, '\n'))

	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Say("hi there")), core.Name("test-agent")))
	talk(t, s, "hello")
	if err := s.ApplyCompaction(ctx, thread.CompactionPlan{Leaf: mustLeaf(t, s), Summary: "The work is done.",
		FirstKept: recordID(t, s, "model", "result", 1), TokensBefore: 42, Reason: thread.ReasonManual}); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	got, err := json.MarshalIndent(mustMessages(t, s), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	wantGolden(t, "compacted-context.txt", append(got, '\n'))
	wantGolden(t, "cleared-stub.txt", []byte("[cleared tool result read c1]\n"))
}

// The compacted context's whole shape (ADR 0020, amendment 2026-10-01):
// the summary first, the pinned records in path order, the kept tail
// with a trim's stubs replayed over it, a branch summary where it sits
// on the path — byte for byte what the model is sent.
func TestCompactedContextShapeGolden(t *testing.T) {
	ctx := context.Background()
	read := core.Tool("read", "reads", func(_ context.Context, in struct {
		Path string `json:"path"`
	}) (string, error) {
		if in.Path == "a.go" {
			return "package a // a long file", nil
		}
		return "package b", nil
	}, core.Idempotent(), core.NoApproval())
	model := wefttest.Script(
		wefttest.Say("Understood."),
		wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "read", Args: `{"path":"a.go"}`}, wefttest.Call{ID: "c2", Name: "read", Args: `{"path":"b.go"}`}),
		wefttest.Fail(errors.New("provider down")), // the turn ends on its tool results
		wefttest.Say("rewriting everything"),
		wefttest.Say("fixing"),
	)
	s := mustCreate(t, ctx, thread.Memory(), core.New(model, read, core.Name("test-agent")))
	talk(t, s, "THE REQUIREMENT: ship by Friday")
	if turn, err := s.Send(ctx, core.User("read both files")); err != nil {
		t.Fatal(err)
	} else if _, err := wait(t, turn); err == nil {
		t.Fatal("the read turn answered; want it to end on its results")
	}
	req, start2 := recordID(t, s, "turn", "start", 1), recordID(t, s, "turn", "start", 2)
	model2 := recordID(t, s, "model", "result", 2)
	idleAfter := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		idle(t, ctx, s)
	}
	idleAfter(s.Pin(ctx, req))
	idleAfter(s.ApplyCompaction(ctx, thread.CompactionPlan{Leaf: mustLeaf(t, s), Reason: thread.ReasonManual,
		Summary: "Goal: ship by Friday. Progress: plan agreed.", FirstKept: start2, TokensBefore: 120, Pinned: []string{req}}))
	idleAfter(s.ApplyCompaction(ctx, thread.CompactionPlan{Leaf: mustLeaf(t, s), Reason: thread.ReasonTrim, FirstKept: start2, TokensBefore: 80,
		Stubs: []thread.TrimStub{{Record: model2, CallID: "c1", Content: "[cleared tool result read c1]"}}}))
	trim := mustLeaf(t, s)
	talk(t, s, "rewrite it all")
	idleAfter(s.Branch(ctx, trim, thread.SummarizeAbandoned(func(context.Context, []core.Message) (string, error) {
		return "The abandoned branch tried a rewrite; it was dropped.", nil
	})))
	talk(t, s, "now fix a.go")
	reqs := model.Requests()
	got, err := json.MarshalIndent(reqs[len(reqs)-1].Messages, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	wantGolden(t, "compacted-context-full.txt", append(got, '\n'))
}

// compactionGolden is the path of a compaction golden thread pins too:
// the marker, prompt and stub live with internal/compaction, which writes
// them; the compacted contexts with internal/engine, which builds them.
func compactionGolden(name string) string {
	if strings.HasPrefix(name, "compacted-context") {
		return filepath.Join("..", "internal", "engine", "testdata", "compaction", name)
	}
	return filepath.Join("..", "internal", "compaction", "testdata", name)
}

func wantGolden(t *testing.T, name string, got []byte) {
	t.Helper()
	want, err := os.ReadFile(compactionGolden(name))
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != string(got) {
		t.Errorf("%s changed:\n want %q\n got  %q", name, want, got)
	}
}

// The summary prompt is golden-pinned: the summarizer over a core model
// is sent it as the system prompt.
func TestCompactionSummaryPromptGolden(t *testing.T) {
	ctx := context.Background()
	summarizer := wefttest.Script(wefttest.Say("the summary"))
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, SummaryModel: summarizer}))
	talk(t, s, "q1", "q2", "q3")
	compactNow(t, s)
	want, err := os.ReadFile(compactionGolden("summary-prompt.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if got := summarizer.LastRequest().System; !strings.HasPrefix(got, strings.TrimRight(string(want), "\n")) {
		t.Errorf("summary prompt = %q, want the golden", got)
	}
}

// A summarizer error leaves the session unchanged: no record, the same
// context; Failed hears it.
func TestCompactionSummarizerFailure(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		var failed []error
		var mu sync.Mutex
		sum := &sumRec{fail: errors.New("summarizer down")}
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: sum, Failed: func(_ context.Context, r thread.Reason, err error) {
			mu.Lock()
			failed = append(failed, err)
			mu.Unlock()
		}}))
		talk(t, s, "q1", "q2", "q3")
		before, n := contextTexts(s), len(mustEntries(t, s))
		if err := workerCompact(ctx, s); err == nil {
			untilIdle(s)
		}
		if len(mustEntries(t, s)) != n || !equalStrings(contextTexts(s), before) {
			t.Errorf("a failed compaction changed the session: %d → %d records", n, len(mustEntries(t, s)))
		}
		mu.Lock()
		defer mu.Unlock()
		if len(failed) != 1 {
			t.Errorf("Failed fired %d times", len(failed))
		}
	})
}

// PreviewCompaction is a dry run: nothing is written and Failed never
// fires for it.
func TestFailedFiresForWritesNotPreviews(t *testing.T) {
	ctx := context.Background()
	fired := 0
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{fail: errors.New("down")}, Failed: func(context.Context, thread.Reason, error) { fired++ }}))
	talk(t, s, "q1", "q2", "q3")
	n := len(mustEntries(t, s))
	if _, err := previewCompaction(ctx, s); err == nil {
		t.Error("a failing preview reported no error")
	}
	if fired != 0 || len(mustEntries(t, s)) != n {
		t.Errorf("a dry run fired Failed %d times or wrote", fired)
	}
}

// ApplyCompaction validates the plan against the leaf's path: a
// boundary off the path, a boundary not past the previous compaction's,
// the same boundary twice, and a summary-less compaction that is not a
// trim are refused, matchable with errors.Is.
func TestApplyCompactionValidates(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}))
	talk(t, s, "q1", "q2", "q3")
	p, err := previewCompaction(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]thread.CompactionPlan{
		"off path":     {Leaf: mustLeaf(t, s), Reason: thread.ReasonManual, Summary: "x", FirstKept: "r_nowhere"},
		"no summary":   {Leaf: mustLeaf(t, s), Reason: thread.ReasonManual, FirstKept: p.FirstKept},
		"stubs on sum": {Leaf: mustLeaf(t, s), Reason: thread.ReasonManual, Summary: "x", FirstKept: p.FirstKept, Stubs: []thread.TrimStub{{Record: "r", CallID: "c"}}},
	} {
		if err := s.ApplyCompaction(ctx, c); !errors.Is(err, thread.ErrInvalidCompaction) {
			t.Errorf("%s: ApplyCompaction = %v, want ErrInvalidCompaction", name, err)
		}
	}
	if err := s.ApplyCompaction(ctx, p); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	again := p
	again.Leaf = mustLeaf(t, s)
	if err := s.ApplyCompaction(ctx, again); !errors.Is(err, thread.ErrNothingToCompact) && !errors.Is(err, thread.ErrInvalidCompaction) {
		t.Errorf("the same boundary twice = %v, want a refusal", err)
	}
	if n := len(compactions(t, s)); n != 1 {
		t.Errorf("%d compactions, want 1", n)
	}
}

// A compaction with nothing to summarize is ErrNothingToCompact.
func TestCompactNothingToCompact(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(1)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{Summarizer: &sumRec{}}))
	if _, err := previewCompaction(ctx, s); !errors.Is(err, thread.ErrNothingToCompact) {
		t.Errorf("preview of an empty session = %v, want ErrNothingToCompact", err)
	}
	talk(t, s, "only")
	if err := workerCompact(ctx, s); !errors.Is(err, thread.ErrNothingToCompact) {
		t.Errorf("Compact over one turn = %v, want ErrNothingToCompact", err)
	}
}

// Compaction is a between-turns operation: while a turn runs, Compact,
// ApplyCompaction and Uncompact fail with ErrBusy and write nothing.
func TestCompactWhileATurnRunsIsBusy(t *testing.T) {
	ctx := context.Background()
	tool, r := blockingTool()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(append(says(3), wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("done"))...), tool, core.Name("test-agent")),
		thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}))
	talk(t, s, "q1", "q2", "q3")
	p, err := previewCompaction(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	turn, _ := s.Send(ctx, core.User("long"))
	<-r.entered
	rows := inboxRows(t, s)
	if err := workerCompact(ctx, s); !errors.Is(err, thread.ErrBusy) {
		t.Errorf("Compact = %v, want ErrBusy", err)
	}
	if err := s.ApplyCompaction(ctx, p); !errors.Is(err, thread.ErrBusy) {
		t.Errorf("ApplyCompaction = %v, want ErrBusy", err)
	}
	if err := s.Uncompact(ctx); !errors.Is(err, thread.ErrBusy) {
		t.Errorf("Uncompact = %v, want ErrBusy", err)
	}
	if inboxRows(t, s) != rows {
		t.Error("a busy compaction offered a row")
	}
	r.open()
	if _, err := wait(t, turn); err != nil {
		t.Fatal(err)
	}
}

// Every caller-supplied compaction hook runs from the wake holding no
// session lock: each may read the session it is told about.
func TestEveryCompactionHookMayCallTheSession(t *testing.T) {
	ctx := context.Background()
	var s *thread.Session
	var mu sync.Mutex
	seen := map[string]int{}
	touch := func(name string) {
		_ = mustMessages(t, s)
		_ = mustEntries(t, s)
		mu.Lock()
		seen[name]++
		mu.Unlock()
	}
	s = mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}, Before: func(context.Context, *thread.Preparation) (thread.CompactionVerdict, error) {
		touch("before")
		return thread.KeepPlan(), nil
	}, CheckSummary: func(thread.Summary) error { touch("check"); return nil }, After: func(context.Context, thread.CompactionPlan) { touch("after") }, Estimator: estimatorFunc(func(msgs []core.Message) int64 { return int64(len(msgs)) * 10 })}))
	talk(t, s, "q1", "q2", "q3")
	compactNow(t, s)
	mu.Lock()
	defer mu.Unlock()
	for _, h := range []string{"before", "check", "after"} {
		if seen[h] == 0 {
			t.Errorf("hook %s never ran", h)
		}
	}
}

type estimatorFunc func([]core.Message) int64

func (f estimatorFunc) Estimate(msgs []core.Message) int64 { return f(msgs) }

// The Before hook's verdicts: SkipCompaction stops the compaction
// (ErrCompactionSkipped, nothing written), ReplacePlan writes the hook's
// compaction (reason manual for Worker.Compact, hook for the trigger's),
// and an edit of Messages is what the summarizer is fed (a redaction
// hook).
func TestBeforeVerdicts(t *testing.T) {
	ctx := context.Background()
	t.Run("cancel", func(t *testing.T) {
		var failed error
		s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}, Before: func(context.Context, *thread.Preparation) (thread.CompactionVerdict, error) {
			return thread.SkipCompaction(), nil
		}, Failed: func(_ context.Context, _ thread.Reason, err error) { failed = err }}))
		talk(t, s, "q1", "q2", "q3")
		if err := workerCompact(ctx, s); err == nil {
			untilIdle(s)
		} else if !errors.Is(err, thread.ErrCompactionSkipped) {
			t.Errorf("Compact = %v", err)
		}
		if len(compactions(t, s)) != 0 {
			t.Error("a canceled compaction was written")
		}
		_ = failed
	})
	t.Run("replace", func(t *testing.T) {
		s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}, Before: func(_ context.Context, p *thread.Preparation) (thread.CompactionVerdict, error) {
			return thread.ReplacePlan(thread.CompactionPlan{Summary: "hand-written", FirstKept: p.FirstKept}), nil
		}}))
		talk(t, s, "q1", "q2", "q3")
		compactNow(t, s)
		if cs := compactions(t, s); len(cs) != 1 || cs[0].Summary != "hand-written" || cs[0].Reason != thread.ReasonManual {
			t.Errorf("compactions = %+v", cs)
		}
	})
	t.Run("replace the trigger's", func(t *testing.T) {
		s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{Window: 100_000, KeepRecent: 1, Summarizer: &sumRec{},
			Trigger: func(in thread.TriggerInput) bool { return in.LastInput > 0 },
			Before: func(_ context.Context, p *thread.Preparation) (thread.CompactionVerdict, error) {
				return thread.ReplacePlan(thread.CompactionPlan{Summary: "hand-written", FirstKept: p.FirstKept}), nil
			}}))
		talk(t, s, "q1", "q2", "q3")
		if cs := compactions(t, s); len(cs) == 0 || cs[0].Summary != "hand-written" || cs[0].Reason != thread.ReasonHook {
			t.Errorf("compactions = %+v", cs)
		}
	})
	t.Run("redact", func(t *testing.T) {
		sum := &sumRec{}
		s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: sum, Before: func(_ context.Context, p *thread.Preparation) (thread.CompactionVerdict, error) {
			for i, m := range p.Messages {
				if m.Role == core.RoleUser {
					p.Messages[i] = core.User("[redacted]")
				}
			}
			return thread.KeepPlan(), nil
		}}))
		talk(t, s, "secret 1", "secret 2", "q3")
		compactNow(t, s)
		for _, m := range sum.calls()[0].Messages {
			if strings.Contains(m.Text(), "secret") {
				t.Errorf("the summarizer saw %q", m.Text())
			}
		}
	})
}

// CheckSummary validates each summary: a rejected one is retried, and a
// summary the check keeps rejecting is never stored.
func TestCheckSummaryRetriesThenFails(t *testing.T) {
	ctx := context.Background()
	checks := 0
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}, CheckSummary: func(thread.Summary) error { checks++; return errors.New("no headings") }}))
	talk(t, s, "q1", "q2", "q3")
	if err := workerCompact(ctx, s); err == nil {
		untilIdle(s)
	}
	if checks < 2 {
		t.Errorf("CheckSummary ran %d times, want a retry", checks)
	}
	if len(compactions(t, s)) != 0 {
		t.Error("a rejected summary was stored")
	}
}

// A summary cut off at the output cap is never stored.
func TestTruncatedSummaryIsNeverStored(t *testing.T) {
	ctx := context.Background()
	summarizer := wefttest.Script(wefttest.Truncated("cut o"), wefttest.Truncated("cut o"), wefttest.Truncated("cut o"))
	var failed error
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, SummaryModel: summarizer, Failed: func(_ context.Context, _ thread.Reason, err error) { failed = err }}))
	talk(t, s, "q1", "q2", "q3")
	if err := workerCompact(ctx, s); err == nil {
		untilIdle(s)
	} else if !errors.Is(err, thread.ErrSummaryTruncated) {
		t.Errorf("Compact = %v", err)
	}
	if len(compactions(t, s)) != 0 {
		t.Error("a truncated summary was stored")
	}
	if failed != nil && !errors.Is(failed, thread.ErrSummaryTruncated) {
		t.Errorf("Failed = %v, want ErrSummaryTruncated", failed)
	}
}

// SummaryModel summarizes with another model: its cost lands in the
// Summaries bucket, never in Turns; SummaryPrompt replaces the prompt,
// the config's SummaryInstructions and the call's append to it.
func TestSummaryModelPromptFocusInstructions(t *testing.T) {
	ctx := context.Background()
	summarizer := wefttest.Script(wefttest.Say("cheap summary"))
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, SummaryModel: summarizer, SummaryPrompt: "SUMMARIZE PLEASE", SummaryInstructions: "keep the order ids"}))
	talk(t, s, "q1", "q2", "q3")
	turns := mustUsage(t, s).Turns
	compactNow(t, s, thread.SummaryInstructions("mention the refund"))
	sys := summarizer.LastRequest().System
	for _, want := range []string{"SUMMARIZE PLEASE", "keep the order ids", "mention the refund"} {
		if !strings.Contains(sys, want) {
			t.Errorf("summary prompt %q lacks %q", sys, want)
		}
	}
	u := mustUsage(t, s)
	if u.Turns != turns || u.Summaries.InputTokens == 0 {
		t.Errorf("usage = %+v, want the summary in its own bucket", u)
	}
	if cs := compactions(t, s); len(cs) != 1 || cs[0].Summary != "cheap summary" {
		t.Errorf("compactions = %+v", cs)
	}
}

// A Before hook returning ReplacePlan replaces the whole result past the
// cut without asking the summarizer (verification V-j: no Compactor
// field is needed): the summary model set beside it never runs, in a
// preview or a compaction, and the hook's plan is written (a manual
// one, reason manual).
func TestReplacePlanAsksNoSummaryModel(t *testing.T) {
	ctx := context.Background()
	summarizer := wefttest.Script(wefttest.Say("never"))
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{
		KeepRecent: 1, SummaryModel: summarizer,
		Before: func(_ context.Context, p *thread.Preparation) (thread.CompactionVerdict, error) {
			return thread.ReplacePlan(thread.CompactionPlan{Summary: "from the hook", FirstKept: p.FirstKept}), nil
		},
	}))
	talk(t, s, "q1", "q2", "q3")
	if p, err := previewCompaction(ctx, s); err != nil || p.Summary != "from the hook" || p.Reason != thread.ReasonManual {
		t.Fatalf("preview = %+v, %v", p, err)
	}
	compactNow(t, s)
	if len(summarizer.Requests()) != 0 {
		t.Error("the summary model ran beside a ReplacePlan")
	}
	if cs := compactions(t, s); len(cs) != 1 || cs[0].Summary != "from the hook" || cs[0].Reason != thread.ReasonManual {
		t.Errorf("compactions = %+v", cs)
	}
}

// A hook panic is contained: a panicking Before hook fails the manual
// compaction (nothing written) and the session keeps working.
func TestHookPanicsContained(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(4)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}, Before: func(context.Context, *thread.Preparation) (thread.CompactionVerdict, error) { panic("hook blew up") }}))
	talk(t, s, "q1", "q2", "q3")
	if err := workerCompact(ctx, s); err == nil {
		untilIdle(s)
	}
	if len(compactions(t, s)) != 0 {
		t.Error("a panicking hook's compaction was written")
	}
	talk(t, s, "still alive")
}

// A pin keeps a record in the context through every compaction; Pin
// refuses a record that carries no message (ErrNotPinnable) and an
// unknown id.
func TestPinSurvivesCompactions(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(5)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}))
	talk(t, s, "THE RULE", "q2", "q3")
	if err := s.Pin(ctx, recordID(t, s, "turn", "start", 1)); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	compactNow(t, s)
	talk(t, s, "q4", "q5")
	compactNow(t, s)
	if !inContext(s, "THE RULE") {
		t.Errorf("the pinned message left the context: %v", contextTexts(s))
	}
	if err := s.Pin(ctx, recordID(t, s, "turn", "end", 1)); !errors.Is(err, thread.ErrNotPinnable) {
		t.Errorf("Pin of a turn end = %v, want ErrNotPinnable", err)
	}
	if err := s.Pin(ctx, "r_nowhere"); err == nil {
		t.Error("Pin of an unknown id succeeded")
	}
}

// A pin keeps a custom message through a compaction like any message.
func TestPinKeepsACustomMessageThroughCompaction(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}))
	if err := s.AddMessage(ctx, "note", core.User("APP NOTE")); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	note := mustLeaf(t, s)
	talk(t, s, "q1", "q2", "q3")
	if err := s.Pin(ctx, note); err != nil {
		t.Fatal(err)
	}
	compactNow(t, s)
	if !inContext(s, "APP NOTE") {
		t.Errorf("the pinned custom message left the context: %v", contextTexts(s))
	}
}

// Custom refuses a kind under the reserved "weft/" prefix and writes
// nothing.
func TestCustomRefusesAReservedKind(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(), core.Name("test-agent")))
	if err := s.AddRecord(ctx, "weft/pin", json.RawMessage(`{}`)); err == nil {
		t.Error("Custom accepted a reserved kind")
	}
	if inboxRows(t, s) != 0 || len(mustEntries(t, s)) != 0 {
		t.Error("a refused Custom wrote something")
	}
	if err := s.AddRecord(ctx, "app/state", json.RawMessage(`{"k":1}`)); err != nil {
		t.Fatal(err)
	}
}

// ClearOldToolResults is the cheap pre-pass: when the trigger fires,
// old tool results are stubbed and, if that is enough, a trim record
// lands instead of a summary; the records keep the raw results, and
// Uncompact brings them back.
func TestTrimmerOnlyPath(t *testing.T) {
	ctx := context.Background()
	big := strings.Repeat("x", 6000)
	read := core.Tool("read", "reads", func(context.Context, struct{}) (string, error) { return big, nil }, core.Idempotent(), core.NoApproval())
	script := []wefttest.Step{
		wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "read", Args: `{}`}), wefttest.Say("read one"),
		wefttest.ToolCalls(wefttest.Call{ID: "c2", Name: "read", Args: `{}`}), wefttest.Say("read two").WithUsage(core.Usage{InputTokens: 3600}),
		wefttest.Say("three"),
	}
	sum := &sumRec{}
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(script...), read, core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{Window: 4000, Reserve: 500, KeepRecent: 500, Trimmer: thread.ClearOldToolResults(1), Summarizer: sum}))
	talk(t, s, "one", "two", "three")
	cs := compactions(t, s)
	if len(cs) == 0 || cs[0].Reason != thread.ReasonTrim || len(cs[0].Stubs) == 0 {
		t.Fatalf("compactions = %+v, want a trim", cs)
	}
	if len(sum.calls()) != 0 {
		t.Error("a trim that sufficed still summarized")
	}
	res := toolResults(s)
	if len(res) != 2 || res[0] == big || res[1] != big {
		t.Errorf("results = %d, want the old one stubbed, the newest raw", len(res))
	}
	if !hasText(s, big) {
		t.Error("the trim rewrote the records")
	}
}

// Trigger replaces the trigger's condition both ways and is told
// the numbers in force.
func TestTriggerReplacesTheCondition(t *testing.T) {
	ctx := context.Background()
	var seen []thread.TriggerInput
	var mu sync.Mutex
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{Window: 100_000, KeepRecent: 1, Summarizer: &sumRec{}, Trigger: func(in thread.TriggerInput) bool {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, in)
		return in.LastInput > 0 // fire once a provider reported
	}}))
	talk(t, s, "q1", "q2", "q3")
	mu.Lock()
	n := len(seen)
	in := seen[len(seen)-1]
	mu.Unlock()
	if n == 0 || in.Window != 100_000 {
		t.Fatalf("trigger saw %+v (%d calls)", in, n)
	}
	if cs := compactions(t, s); len(cs) == 0 || cs[0].Reason != thread.ReasonThreshold {
		t.Errorf("a firing Trigger compacted nothing: %+v", cs)
	}
}

// MaxPerSession caps the automatic compactions.
func TestRateLimitsCapAutomaticCompactions(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(6)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{Window: 100_000, KeepRecent: 1, Summarizer: &sumRec{}, MaxPerSession: 1, Trigger: func(in thread.TriggerInput) bool { return in.LastInput > 0 }}))
	talk(t, s, "q1", "q2", "q3", "q4", "q5", "q6")
	if n := len(compactions(t, s)); n != 1 {
		t.Errorf("%d automatic compactions under MaxPerSession(1)", n)
	}
}

// A manual compaction is recorded as manual whatever its Before hook
// returned (a ReplacePlan included) and never counts toward
// MaxPerSession: under a cap of one, a replaced manual compaction still
// leaves the automatic one its turn.
func TestManualReplacedCompactionIsManual(t *testing.T) {
	ctx := context.Background()
	var armed atomic.Bool
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(6)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{
		Window: 100_000, KeepRecent: 1, Summarizer: &sumRec{}, MaxPerSession: 1,
		Trigger: func(in thread.TriggerInput) bool { return armed.Load() && in.LastInput > 0 },
		Before: func(_ context.Context, p *thread.Preparation) (thread.CompactionVerdict, error) {
			if p.Reason == thread.ReasonManual {
				return thread.ReplacePlan(thread.CompactionPlan{Summary: "by hand", FirstKept: p.FirstKept}), nil
			}
			return thread.KeepPlan(), nil
		}}))
	talk(t, s, "q1", "q2", "q3")
	compactNow(t, s)
	armed.Store(true)
	talk(t, s, "q4", "q5", "q6")
	var reasons []thread.Reason
	for _, c := range compactions(t, s) {
		reasons = append(reasons, c.Reason)
	}
	if !slices.Equal(reasons, []thread.Reason{thread.ReasonManual, thread.ReasonThreshold}) {
		t.Errorf("reasons = %v, want [manual threshold]", reasons)
	}
}

// ModelWindows overrides the window for the session agent's model only.
func TestModelWindowsOverride(t *testing.T) {
	ctx := context.Background()
	model := wefttest.Script(heavy(4)...)
	s := mustCreate(t, ctx, thread.Memory(), core.New(model, core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{Window: 1_000_000, Reserve: 500, KeepRecent: 500, ModelWindows: map[core.ModelInfo]int64{core.InfoOf(model): 4000}, Summarizer: &sumRec{}}))
	talk(t, s, long("a"), long("b"), long("c"), "d")
	if cs := compactions(t, s); len(cs) == 0 || cs[0].Reason != thread.ReasonThreshold {
		t.Errorf("the model's window never fired: %+v", cs)
	}
}

// A fork of a compacted session reads the same context and compacts on
// its own.
func TestForkOfACompactedSession(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(6)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}))
	talk(t, s, "q1", "q2", "q3")
	compactNow(t, s)
	f := mustFork(t, ctx, s, mustLeaf(t, s), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}))
	if !equalStrings(contextTexts(f), contextTexts(s)) {
		t.Errorf("fork context %v, origin %v", contextTexts(f), contextTexts(s))
	}
	talk(t, f, "f1", "f2")
	compactNow(t, f)
	if n := len(compactions(t, f)); n != 2 {
		t.Errorf("fork compactions = %d, want the copied one and its own", n)
	}
}

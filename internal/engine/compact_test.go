package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/compaction"
	"github.com/weftbase/weft/journal"
)

// fakeSum is a CompactSummarizer that answers text (or err) and logs
// what it was asked.
type fakeSum struct {
	mu   sync.Mutex
	text string
	err  error
	got  []SummaryInput
}

func (f *fakeSum) Summarize(_ context.Context, in SummaryInput) (Summary, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.got = append(f.got, in)
	if f.err != nil {
		return Summary{}, f.err
	}
	return Summary{Text: f.text, Provider: "p", Model: "cheap", Usage: core.Usage{InputTokens: 7, OutputTokens: 3}}, nil
}

func (f *fakeSum) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.got)
}

// stepModel answers each ask with answer(n, req), n counting from 1,
// and logs what each ask was shown.
type stepModel struct {
	mu     sync.Mutex
	n      int
	shown  [][]core.Message
	answer func(n int, req Request) (Response, error)
}

func (m *stepModel) Respond(_ context.Context, req Request) (Response, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.n++
	m.shown = append(m.shown, req.Transcript)
	return m.answer(m.n, req)
}

func (m *stepModel) last() []core.Message {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.shown[len(m.shown)-1]
}

// measuredSay answers "re <last text>" reporting input tokens.
func measuredSay(input int64) func(int, Request) (Response, error) {
	return func(_ int, req Request) (Response, error) {
		r := Say("re " + req.Transcript[len(req.Transcript)-1].Text())
		r.Usage = core.Usage{InputTokens: input}
		return r, nil
	}
}

// compactEnv is an env whose worker answers with a stepModel and
// compacts with cfg.
type compactEnv struct {
	*env
	in  Inbox
	m   *stepModel
	cfg CompactConfig
	sum *fakeSum
}

func newCompactEnv(t *testing.T) *compactEnv { return newCompactEnvOn(t, "sqlite") }

// newCompactEnvOn is newCompactEnv on the named backend.
func newCompactEnvOn(t *testing.T, backend string) *compactEnv {
	e := newEnvOn(t, backend)
	s := &fakeSum{text: "SUMMARY"}
	return &compactEnv{env: e, in: Inbox{Store: e.store}, sum: s, m: &stepModel{answer: measuredSay(0)},
		cfg: CompactConfig{KeepRecent: 1, Summarizers: []CompactSummarizer{s}}}
}

func (e *compactEnv) worker() Worker {
	w := e.env.worker(nil, nil)
	w.Model = e.m
	cfg := e.cfg
	w.Compact = &cfg
	return w
}

func (e *compactEnv) turn(key, text string) {
	e.t.Helper()
	e.offer(key, text)
	e.wake(e.worker())
}

func (e *compactEnv) compactions() []journal.CompactionHead {
	e.t.Helper()
	var out []journal.CompactionHead
	for _, r := range recsOf(e.read(), journal.KindCompaction) {
		if r.Flags&journal.FlagCritical == 0 {
			e.t.Fatalf("compaction seq %d is not critical", r.Seq)
		}
		var h journal.CompactionHead
		if err := DecodeHead(r.Head, &h); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, h)
	}
	return out
}

func golden(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "compaction", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func wantGolden(t *testing.T, name string, v any) {
	t.Helper()
	got, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if want := golden(t, name); !bytes.Equal(append(got, '\n'), want) {
		t.Fatalf("%s differs\n got %s\nwant %s", name, got, want)
	}
}

// The engine's model context is pinned byte for byte: the goldens
// in testdata/compaction (ADR 0020) read the same from compaction records. A
// summary compaction leads with its summary behind the marker, its
// pinned records follow, then the records from its first kept one; a
// trim above it replays its stubs; a message recorded before the
// latest compaction drops its signed reasoning; a branch summary sits
// where it is on the path.
func TestCompactionContextGoldens(t *testing.T) {
	t.Run("compacted-context", func(t *testing.T) {
		e := newCompactEnv(t)
		e.m.answer = func(int, Request) (Response, error) { return Say("hi there"), nil }
		e.turn("m1", "hello")
		s := e.fold()
		if _, err := e.in.ApplyCompaction(ctx, e.k, user, "c1", Compaction{Leaf: s.Leaf, Summary: "The work is done.",
			FirstKept: nth(t, e.read(), journal.KindModel, journal.PhaseResult, 1), TokensBefore: 42}); err != nil {
			t.Fatal(err)
		}
		e.wake(e.worker())
		wantGolden(t, "compacted-context.txt", Transcript(e.fold()))
	})
	t.Run("compacted-context-full", func(t *testing.T) {
		e := newCompactEnv(t)
		read := Tool{Name: "read", Class: journal.ClassSafe, Answer: true, Run: func(_ context.Context, c ToolCall) (json.RawMessage, error) {
			if strings.Contains(string(c.Args), "a.go") {
				return json.RawMessage(`"package a // a long file"`), nil
			}
			return json.RawMessage(`"package b"`), nil
		}}
		e.m.answer = func(n int, _ Request) (Response, error) {
			switch n {
			case 2:
				r := CallTools(Call{ID: "c1", Name: "read", Args: json.RawMessage(`{"path":"a.go"}`)},
					Call{ID: "c2", Name: "read", Args: json.RawMessage(`{"path":"b.go"}`)})
				r.Message.Content = append([]core.Part{core.ReasoningPart{Text: "which first?", Signature: "sig-1"}}, r.Message.Content...)
				return r, nil
			case 3:
				return Say("rewriting everything"), nil
			}
			return Say("Understood."), nil
		}
		w := func() Worker {
			w := e.worker()
			w.Tools = []Tool{read}
			return w
		}
		e.offer("m1", "THE REQUIREMENT: ship by Friday")
		e.wake(w())
		e.offer("m2", "read both files")
		e.wake(w())
		rs := e.read()
		req, start2, model2 := nth(t, rs, journal.KindTurn, journal.PhaseStart, 1), nth(t, rs, journal.KindTurn, journal.PhaseStart, 2),
			nth(t, rs, journal.KindModel, journal.PhaseResult, 2)
		if _, err := e.in.Pin(ctx, e.k, user, "p1", req); err != nil {
			t.Fatal(err)
		}
		e.wake(w())
		if _, err := e.in.ApplyCompaction(ctx, e.k, user, "c1", Compaction{Leaf: e.fold().Leaf,
			Summary: "Goal: ship by Friday. Progress: plan agreed.", FirstKept: start2, TokensBefore: 120, Pinned: []string{req}}); err != nil {
			t.Fatal(err)
		}
		e.wake(w())
		if _, err := e.in.ApplyCompaction(ctx, e.k, user, "c2", Compaction{Leaf: e.fold().Leaf, Reason: journal.CompactTrim,
			FirstKept: start2, TokensBefore: 80, Stubs: []TrimStub{{Record: model2, CallID: "c1", Content: "[cleared tool result read c1]"}}}); err != nil {
			t.Fatal(err)
		}
		e.wake(w())
		trim := e.fold().Leaf
		e.offer("m3", "rewrite it all")
		e.wake(w())
		left := func(context.Context, []core.Message) (string, error) {
			return "The abandoned branch tried a rewrite; it was dropped.", nil
		}
		if _, err := e.in.Branch(ctx, e.k, user, "b1", trim, SummarizeLeft(left)); err != nil {
			t.Fatal(err)
		}
		e.wake(w())
		e.offer("m4", "now fix a.go")
		e.wake(w())
		wantGolden(t, "compacted-context-full.txt", e.m.last())
		if got := len(e.compactions()); got != 2 {
			t.Fatalf("%d compaction records, want 2", got)
		}
	})
}

// Compact plans with the summarizer and offers the plan; the writer
// appends one critical compaction record (reason manual, the
// summarizer's stamp and usage in its head) and every record before it
// stays byte for byte. The model is shown the summary, then the records
// from the first kept one. Uncompact branches back: the context is the
// raw transcript again, nothing rewritten.
func TestCompactManualAndUncompact(t *testing.T) {
	e := newCompactEnv(t)
	e.m.answer = measuredSay(0)
	for i, text := range []string{"one", "two", "three"} {
		e.turn(fmt.Sprintf("m%d", i), text)
	}
	before := e.read()
	raw := texts(Transcript(e.fold()))
	if _, _, err := e.in.Compact(ctx, e.k, user, "c1", e.cfg, SummaryInstructions("keep the numbers")); err != nil {
		t.Fatal(err)
	}
	e.wake(e.worker())
	hs := e.compactions()
	if len(hs) != 1 || hs[0].Reason != journal.CompactManual || hs[0].Provider != "p" || hs[0].Model != "cheap" ||
		hs[0].Usage == nil || hs[0].Usage.InputTokens != 7 || hs[0].FirstKept == "" || hs[0].InputID == "" {
		t.Fatalf("compaction heads %+v", hs)
	}
	after := e.read()
	for i, r := range before {
		if !bytes.Equal(r.Payload.Inline, after[i].Payload.Inline) || r.ID != after[i].ID || !bytes.Equal(r.Head, after[i].Head) {
			t.Fatalf("seq %d rewritten", r.Seq)
		}
	}
	got := texts(Transcript(e.fold()))
	if got[0] != "u:"+compaction.MarkerOpen+"\nSUMMARY\n"+compaction.MarkerClose || len(got) >= len(raw) {
		t.Fatalf("context %q, raw %q", got, raw)
	}
	in := e.sum.got[0]
	if !strings.HasPrefix(in.SystemPrompt, compaction.Skeleton) || !strings.HasSuffix(in.SystemPrompt, "\n\nkeep the numbers") ||
		in.Reason != journal.CompactManual || in.MaxTokens != compaction.MaxTokens(0, compaction.DefaultReserve) || in.Messages[0].Text() != "one" {
		t.Fatalf("summarizer asked %+v", in)
	}
	e.turn("m9", "four")
	if shown := texts(e.m.last()); shown[0] != got[0] || shown[len(shown)-1] != "u:four" {
		t.Fatalf("next step shown %q", shown)
	}
	if _, err := e.in.Uncompact(ctx, e.k, user, "u1"); err != nil {
		t.Fatal(err)
	}
	e.wake(e.worker())
	if got := texts(Transcript(e.fold())); strings.Join(got, "|") != strings.Join(raw, "|") {
		t.Fatalf("uncompacted %q, want %q", got, raw)
	}
	if _, err := e.in.Uncompact(ctx, e.k, user, "u2"); !errors.Is(err, ErrNoRecord) {
		t.Fatalf("second Uncompact: %v, want ErrNoRecord", err)
	}
	e.wellFormed()
}

// Compact is a between-turns call; a row whose leaf moved before the
// writer took it is evidence, and ApplyCompaction refuses a plan made
// at another leaf. A session whose tail fits is
// ErrNothingToCompact, without Failed.
func TestCompactRefusals(t *testing.T) {
	e := newCompactEnv(t)
	failed := 0
	e.cfg.Failed = func(context.Context, string, error) { failed++ }
	e.turn("m1", "one")
	big := e.cfg
	big.KeepRecent = 1 << 30
	if _, _, err := e.in.Compact(ctx, e.k, user, "c0", big); !errors.Is(err, ErrNothingToCompact) || failed != 0 {
		t.Fatalf("tail fits: %v, failed %d", err, failed)
	}
	e.turn("m2", "two")
	plan, err := e.in.PreviewCompaction(ctx, e.k, e.cfg)
	if err != nil || plan.Summary != "SUMMARY" || plan.Leaf != e.fold().Leaf {
		t.Fatalf("preview %+v, %v", plan, err)
	}
	if len(e.compactions()) != 0 {
		t.Fatal("a preview wrote")
	}
	// A label ahead of the row moves the leaf before the writer takes it.
	if _, err := e.in.Label(ctx, e.k, user, "l1", plan.FirstKept, "here"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.in.ApplyCompaction(ctx, e.k, user, "a1", plan); err != nil {
		t.Fatal(err)
	}
	e.wake(e.worker())
	if len(e.compactions()) != 0 || len(recsOf(e.read(), journal.KindInbox)) != 1 {
		t.Fatalf("a stale plan applied: %v", shape(e.read()))
	}
	if _, err := e.in.ApplyCompaction(ctx, e.k, user, "a2", plan); !errors.Is(err, ErrInvalidCompaction) {
		t.Fatalf("stale ApplyCompaction: %v", err)
	}
	e.offer("m4", "four")
	if _, _, err := e.in.Compact(ctx, e.k, user, "c1", e.cfg); !errors.Is(err, ErrBusy) || failed != 0 {
		t.Fatalf("busy Compact: %v, failed %d", err, failed)
	}
	e.wake(e.worker())
	e.sum.err = errors.New("model down")
	if _, _, err := e.in.Compact(ctx, e.k, user, "c2", e.cfg); err == nil || !strings.Contains(err.Error(), "model down") || failed != 1 {
		t.Fatalf("failing summarizer: %v, failed %d", err, failed)
	}
	e.wellFormed()
}

// The trigger runs before a model step: once a step has reported its
// input, the reported input plus the estimated delta past window −
// Reserve compacts (reason threshold) before the step is asked, and the
// step is shown the summary. MinTurnsBetween and MaxPerSession hold it
// back along the path. No step measured yet: no compaction.
func TestCompactTrigger(t *testing.T) {
	setup := func(t *testing.T, edit func(*CompactConfig)) *compactEnv {
		e := newCompactEnv(t)
		e.m.answer = measuredSay(1600)
		e.cfg.Window, e.cfg.Reserve = 2000, 500
		if edit != nil {
			edit(&e.cfg)
		}
		return e
	}
	t.Run("fires", func(t *testing.T) {
		e := setup(t, nil)
		e.turn("m1", "one")
		if len(e.compactions()) != 0 {
			t.Fatal("compacted with no measured step")
		}
		e.turn("m2", "two")
		hs := e.compactions()
		if len(hs) != 1 || hs[0].Reason != journal.CompactThreshold {
			t.Fatalf("heads %+v", hs)
		}
		sh := shape(e.read())
		if strings.Join(sh[len(sh)-4:], " ") != "model/intent compaction/ model/result turn/end" {
			t.Fatalf("journal %v", sh)
		}
		if got := e.m.last()[0].Text(); !strings.Contains(got, "SUMMARY") {
			t.Fatalf("step shown %q", got)
		}
	})
	t.Run("custom trigger", func(t *testing.T) {
		e := setup(t, func(c *CompactConfig) { c.Trigger = func(TriggerInput) bool { return false } })
		e.turn("m1", "one")
		e.turn("m2", "two")
		if len(e.compactions()) != 0 {
			t.Fatal("compacted against the trigger")
		}
	})
	t.Run("rate limits", func(t *testing.T) {
		e := setup(t, func(c *CompactConfig) { c.MinTurnsBetween, c.MaxPerSession = 2, 2 })
		for i := range 7 {
			e.turn(fmt.Sprintf("m%d", i), fmt.Sprintf("turn %d", i))
		}
		if n := len(e.compactions()); n != 2 {
			t.Fatalf("%d compactions, want MaxPerSession 2", n)
		}
		var turns []int
		n := 0
		for _, r := range e.read() {
			switch {
			case r.Kind == journal.KindTurn && r.Phase == journal.PhaseStart:
				n++
			case r.Kind == journal.KindCompaction:
				turns = append(turns, n)
			}
		}
		if fmt.Sprint(turns) != "[2 4]" {
			t.Fatalf("compacted in turns %v, want [2 4]", turns)
		}
	})
	t.Run("config", func(t *testing.T) {
		e := setup(t, func(c *CompactConfig) { c.Reserve = 3000 })
		e.offer("m1", "one")
		if err := e.worker().Wake(ctx, e.k); !errors.Is(err, ErrCompactConfig) {
			t.Fatalf("Wake: %v, want ErrCompactConfig", err)
		}
		if _, err := e.cfg.Resolve(core.ModelInfo{}); !errors.Is(err, ErrCompactConfig) {
			t.Fatalf("Resolve: %v", err)
		}
		m := core.ModelInfo{Provider: "p", Name: "small"}
		c, err := (CompactConfig{Window: 100, ModelWindows: map[core.ModelInfo]int64{m: 50_000}}).Resolve(m)
		if err != nil || c.Window != 50_000 {
			t.Fatalf("resolved %d, %v", c.Window, err)
		}
	})
}

// With a Trimmer, the trigger trims first: when stubbing the old tool
// results brings the context under the line, a trim record (reason
// trim, the stubs in its payload) is written and no summary is asked;
// the step is shown the stubs and the records keep the results.
func TestCompactTrimFirst(t *testing.T) {
	e := newCompactEnv(t)
	e.cfg.Window, e.cfg.Reserve, e.cfg.Trimmer = 3000, 500, ClearOldToolResults(0)
	long := strings.Repeat("x", 12_000)
	read := Tool{Name: "read", Class: journal.ClassSafe, Run: func(context.Context, ToolCall) (json.RawMessage, error) {
		return json.Marshal(long)
	}}
	e.m.answer = func(n int, req Request) (Response, error) {
		r := Say("done")
		if n == 1 {
			r = CallTools(Call{ID: "c1", Name: "read", Args: json.RawMessage(`{}`)})
		}
		r.Usage = core.Usage{InputTokens: 2400}
		return r, nil
	}
	w := e.worker()
	w.Tools = []Tool{read}
	e.offer("m1", "read it")
	e.wake(w)
	hs := e.compactions()
	if len(hs) != 1 || hs[0].Reason != journal.CompactTrim || e.sum.calls() != 0 {
		t.Fatalf("heads %+v, summaries %d", hs, e.sum.calls())
	}
	shown := e.m.last()
	if res := shown[2].Content[0].(core.ToolResultPart); res.Content != compaction.ClearedStub("c1", "read") {
		t.Fatalf("step shown %q", res.Content)
	}
	var p struct {
		Summary string     `json:"summary"`
		Stubs   []TrimStub `json:"stubs"`
	}
	r := recsOf(e.read(), journal.KindCompaction)[0]
	if err := json.Unmarshal(r.Payload.Inline, &p); err != nil || p.Summary != "" || len(p.Stubs) != 1 || p.Stubs[0].CallID != "c1" {
		t.Fatalf("trim payload %s", r.Payload.Inline)
	}
	if !strings.Contains(string(recsOf(e.read(), journal.KindTool)[1].Payload.Inline), long) {
		t.Fatal("the trim rewrote the result")
	}
	e.wellFormed()
}

// A model step that fails with core.ErrContextOverflow compacts (reason
// overflow) and is asked again, once: a second overflow, or a failed
// compaction, ends the turn model_error with both causes;
// NoOverflowReRun (or no Compact) ends it with the overflow.
func TestCompactOverflowReRun(t *testing.T) {
	run := func(t *testing.T, fails int, edit func(*compactEnv)) (*compactEnv, string) {
		e := newCompactEnv(t)
		e.m.answer = measuredSay(0)
		e.turn("m1", "one")
		e.turn("m2", "two")
		asked := e.m.n
		e.m.answer = func(n int, req Request) (Response, error) {
			if n-asked <= fails {
				return Response{}, fmt.Errorf("provider: %w", core.ErrContextOverflow)
			}
			return Say("ok"), nil
		}
		if edit != nil {
			edit(e)
		}
		e.turn("m3", "three")
		ends := recsOf(e.read(), journal.KindTurn)
		return e, string(ends[len(ends)-1].Payload.Inline)
	}
	t.Run("rerun", func(t *testing.T) {
		e, _ := run(t, 1, nil)
		hs := e.compactions()
		if len(hs) != 1 || hs[0].Reason != journal.CompactOverflow || turnOfState(e.fold()).Reason != "" {
			t.Fatalf("heads %+v, turn %+v", hs, turnOfState(e.fold()))
		}
		if !strings.Contains(e.m.last()[0].Text(), "SUMMARY") {
			t.Fatalf("re-ask shown %q", texts(e.m.last()))
		}
	})
	t.Run("twice", func(t *testing.T) {
		e, end := run(t, 2, nil)
		if turnOfState(e.fold()).Reason != EndModelError || strings.Count(end, "context window") != 2 {
			t.Fatalf("end %s", end)
		}
	})
	t.Run("compaction fails", func(t *testing.T) {
		e, end := run(t, 1, func(e *compactEnv) { e.sum.err = errors.New("summarizer down") })
		if turnOfState(e.fold()).Reason != EndModelError || !strings.Contains(end, "summarizer down") || !strings.Contains(end, "context window") {
			t.Fatalf("end %s", end)
		}
	})
	t.Run("off", func(t *testing.T) {
		e, end := run(t, 1, func(e *compactEnv) { e.cfg.NoOverflowReRun = true })
		if turnOfState(e.fold()).Reason != EndModelError || len(e.compactions()) != 0 || strings.Count(end, "context window") != 1 {
			t.Fatalf("end %s", end)
		}
	})
}

// An overflow re-ask is not a restart. The step that overflowed
// was answered (with the overflow), and its compaction record says so:
// Turn.Asks leaves it out. Under MaxRestarts(1), a kill before the
// re-ask's answer leaves one restart, not two, so the next wake asks the
// model again instead of ending the turn restart_limit, also when a
// Before hook replaced the plan (the record keeps reason
// overflow). A kill before the next answer is a second restart and ends
// it.
func TestCompactOverflowReAskNoRestart(t *testing.T) {
	setup := func(t *testing.T, edit func(*compactEnv)) *compactEnv {
		e := newCompactEnv(t)
		if edit != nil {
			edit(e)
		}
		e.m.answer = measuredSay(0)
		e.turn("m1", "one")
		e.turn("m2", "two")
		asked := e.m.n
		e.m.answer = func(n int, req Request) (Response, error) {
			if n-asked <= 1 {
				return Response{}, fmt.Errorf("provider: %w", core.ErrContextOverflow)
			}
			return Say("ok"), nil
		}
		e.offer("m3", "three")
		w := e.worker()
		w.MaxRestarts = 1
		w.Hook = func() func(Boundary) bool {
			n := 0
			return func(b Boundary) bool {
				if b.Kind == BModelBefore {
					n++
					return n == 2 // the re-ask
				}
				return false
			}
		}()
		killed(t, e.env, w)
		if hs := e.compactions(); len(hs) != 1 || hs[0].Reason != journal.CompactOverflow {
			t.Fatalf("compactions %+v", hs)
		}
		if a := turnOfState(e.fold()).Asks; a != 1 {
			t.Fatalf("Asks %d after an overflow re-ask, want 1", a)
		}
		return e
	}
	t.Run("asked again", func(t *testing.T) {
		e := setup(t, nil)
		w := e.worker()
		w.MaxRestarts = 1
		e.wake(w)
		if tr := turnOfState(e.fold()); !tr.Ended || tr.Reason != "" {
			t.Fatalf("turn %+v, want answered", tr)
		}
	})
	t.Run("a hook's plan stays overflow", func(t *testing.T) {
		e := setup(t, func(e *compactEnv) {
			e.cfg.Before = func(_ context.Context, p *Preparation) (CompactVerdict, error) {
				return Replace(Compaction{Summary: "HOOK", FirstKept: p.FirstKept}), nil
			}
		})
		w := e.worker()
		w.MaxRestarts = 1
		e.wake(w)
		if tr := turnOfState(e.fold()); !tr.Ended || tr.Reason != "" {
			t.Fatalf("turn %+v, want answered", tr)
		}
	})
	t.Run("a second restart ends it", func(t *testing.T) {
		e := setup(t, nil)
		w := e.worker()
		w.MaxRestarts = 1
		w.Hook = func(b Boundary) bool { return b.Kind == BModelBefore }
		killed(t, e.env, w)
		w = e.worker()
		w.MaxRestarts = 1
		e.wake(w)
		if tr := turnOfState(e.fold()); !tr.Ended || tr.Reason != EndRestartLimit {
			t.Fatalf("turn %+v, want %s", tr, EndRestartLimit)
		}
	})
}

// The hooks: Cancel writes nothing (ErrCompactCanceled, no Failed);
// Replace writes the hook's plan (a manual compaction's reason stays
// manual) and asks no summary;
// Proceed with a redacted range summarizes what the hook left; After
// sees the record once the writer appended it, with its id.
func TestCompactHooks(t *testing.T) {
	e := newCompactEnv(t)
	for i, text := range []string{"one", "secret two", "three"} {
		e.turn(fmt.Sprintf("m%d", i), text)
	}
	failed := 0
	e.cfg.Failed = func(context.Context, string, error) { failed++ }
	e.cfg.Before = func(context.Context, *Preparation) (CompactVerdict, error) { return Cancel(), nil }
	if _, _, err := e.in.Compact(ctx, e.k, user, "c1", e.cfg); !errors.Is(err, ErrCompactCanceled) || failed != 0 {
		t.Fatalf("cancel: %v, failed %d", err, failed)
	}
	e.cfg.Before = func(_ context.Context, p *Preparation) (CompactVerdict, error) {
		return Replace(Compaction{Summary: "HOOK", FirstKept: p.FirstKept}), nil
	}
	var after []Compaction
	e.cfg.After = func(_ context.Context, c Compaction) { after = append(after, c) }
	if _, _, err := e.in.Compact(ctx, e.k, user, "c2", e.cfg); err != nil {
		t.Fatal(err)
	}
	e.wake(e.worker())
	if hs := e.compactions(); len(hs) != 1 || hs[0].Reason != journal.CompactManual || e.sum.calls() != 0 {
		t.Fatalf("replace: %+v, summaries %d", hs, e.sum.calls())
	}
	if len(after) != 1 || after[0].ID != recsOf(e.read(), journal.KindCompaction)[0].ID || after[0].Summary != "HOOK" {
		t.Fatalf("after %+v", after)
	}
	if _, err := e.in.Uncompact(ctx, e.k, user, "u1"); err != nil {
		t.Fatal(err)
	}
	e.wake(e.worker())
	e.cfg.Before = func(_ context.Context, p *Preparation) (CompactVerdict, error) {
		p.Messages = []core.Message{core.User("[redacted]")}
		return Proceed(), nil
	}
	if _, _, err := e.in.Compact(ctx, e.k, user, "c3", e.cfg); err != nil {
		t.Fatal(err)
	}
	if got := e.sum.got[0].Messages; len(got) != 1 || got[0].Text() != "[redacted]" {
		t.Fatalf("summarized %q", texts(got))
	}
	e.cfg.Before = func(context.Context, *Preparation) (CompactVerdict, error) { panic("boom") }
	if _, _, err := e.in.Compact(ctx, e.k, user, "c4", e.cfg); err == nil || !strings.Contains(err.Error(), "boom") || failed != 1 {
		t.Fatalf("panicking hook: %v, failed %d", err, failed)
	}
}

// A pinned record stays in the context through compaction: shown, raw,
// right after the summary, and named in the record's head.
func TestCompactPins(t *testing.T) {
	e := newCompactEnv(t)
	for i, text := range []string{"THE REQUIREMENT", "two", "three", "four"} {
		e.turn(fmt.Sprintf("m%d", i), text)
	}
	req := nth(t, e.read(), journal.KindTurn, journal.PhaseStart, 1)
	if _, err := e.in.Pin(ctx, e.k, user, "p1", req); err != nil {
		t.Fatal(err)
	}
	e.wake(e.worker())
	if _, _, err := e.in.Compact(ctx, e.k, user, "c1", e.cfg); err != nil {
		t.Fatal(err)
	}
	e.wake(e.worker())
	if hs := e.compactions(); len(hs) != 1 || fmt.Sprint(hs[0].Pinned) != "["+req+"]" {
		t.Fatalf("heads %+v", hs)
	}
	got := texts(Transcript(e.fold()))
	if len(got) < 2 || !strings.Contains(got[0], "SUMMARY") || got[1] != "u:THE REQUIREMENT" {
		t.Fatalf("context %q", got)
	}
}

// The summary is a model call whose only record is the intent of the
// step it is for: a wake killed after the summary and before the append
// leaves that intent alone, and the next wake plans and asks again; one
// compaction lands.
func TestCompactCrashRedo(t *testing.T) {
	for _, at := range []string{BCompactBefore, BCompactAfter} {
		t.Run(at, func(t *testing.T) {
			e := newCompactEnv(t)
			e.m.answer = measuredSay(1600)
			e.cfg.Window, e.cfg.Reserve = 2000, 500
			e.turn("m1", "one")
			e.offer("m2", "two")
			before := len(e.read())
			w := e.worker()
			w.Hook = func(b Boundary) bool { return b.Kind == at }
			if err := w.Wake(ctx, e.k); !errors.Is(err, ErrKilled) {
				t.Fatalf("Wake: %v, want ErrKilled", err)
			}
			if got := len(e.read()); got != before+2 { // the turn start and the model intent
				t.Fatalf("killed wake left %v", shape(e.read()))
			}
			e.clk.Add(2 * ttl)
			e.wake(e.worker())
			want := 2
			if at == BCompactBefore {
				want = 1
			}
			if len(e.compactions()) != 1 || e.sum.calls() != want || turnOfState(e.fold()).Reason != "" {
				t.Fatalf("compactions %d, summaries %d, turn %+v", len(e.compactions()), e.sum.calls(), turnOfState(e.fold()))
			}
		})
	}
}

// A compaction record that breaks its rules is damage: a summary
// compaction keeping from a record off the path or with no summary, a
// trim with a summary or no stubs, a pin of nothing.
func TestCompactionFoldDamage(t *testing.T) {
	e := newCompactEnv(t)
	e.turn("m1", "one")
	rs := e.read()
	model := nth(t, rs, journal.KindModel, journal.PhaseResult, 1)
	next := rs[len(rs)-1].Seq + 1
	rec := func(head, payload string) journal.StoredRecord {
		r := treeRec(next, "rc", journal.KindCompaction, "", head, payload)
		r.Flags = journal.FlagCritical
		return r
	}
	for _, c := range []struct {
		name string
		r    journal.StoredRecord
	}{
		{"off the path", rec(`{"reason":"manual","first_kept":"zz"}`, `{"summary":"s"}`)},
		{"no summary", rec(`{"reason":"manual","first_kept":"`+model+`"}`, `{}`)},
		{"trim with a summary", rec(`{"reason":"trim"}`, `{"summary":"s","stubs":[{"record":"`+model+`","call_id":"c","content":"x"}]}`)},
		{"trim with no stubs", rec(`{"reason":"trim"}`, `{}`)},
		{"pin of nothing", rec(`{"reason":"manual","first_kept":"`+model+`","pinned":["zz"]}`, `{"summary":"s"}`)},
		{"no reason", rec(`{"first_kept":"`+model+`"}`, `{"summary":"s"}`)},
	} {
		if _, err := Fold("s1", append(rs[:len(rs):len(rs)], c.r)); !errors.Is(err, ErrDamaged) {
			t.Errorf("%s: %v, want ErrDamaged", c.name, err)
		}
	}
	ok := rec(`{"reason":"manual","first_kept":"`+model+`"}`, `{"summary":"s"}`)
	s, err := Fold("s1", append(rs[:len(rs):len(rs)], ok))
	if err != nil || !strings.Contains(Transcript(s)[0].Text(), "s") || len(Transcript(s)) != 2 {
		t.Fatalf("fold %v, context %q", err, texts(Transcript(s)))
	}
}

// turnOfState is s's latest turn.
func turnOfState(s State) *Turn { return s.Turn() }

// A compaction (or trim) inside an open turn never strips the turn's own
// messages: the turn's last assistant message keeps its signed reasoning
// beside its tool call, as a provider with thinking requires.
func TestCompactKeepsOpenTurnReasoning(t *testing.T) {
	e := newCompactEnv(t)
	e.cfg.Window, e.cfg.Reserve = 2000, 500
	signed := core.ReasoningPart{Text: "think", Signature: "sig"}
	e.m.answer = func(n int, req Request) (Response, error) {
		var r Response
		switch n {
		case 1, 4:
			r = Say("done")
		case 2:
			r = CallTools(Call{ID: "c1", Name: "read", Args: json.RawMessage(`{}`)})
		case 3:
			r = CallTools(Call{ID: "c2", Name: "read", Args: json.RawMessage(`{}`)})
			r.Message.Content = append([]core.Part{signed}, r.Message.Content...)
		}
		r.Usage = core.Usage{InputTokens: 1600}
		return r, nil
	}
	read := Tool{Name: "read", Class: journal.ClassSafe, Run: func(context.Context, ToolCall) (json.RawMessage, error) {
		return json.Marshal("contents")
	}}
	turn := func(key, text string) {
		w := e.worker()
		w.Tools = []Tool{read}
		e.offer(key, text)
		e.wake(w)
	}
	turn("m1", "one")
	turn("m2", "two")
	if len(e.compactions()) == 0 || e.m.n != 4 {
		t.Fatalf("%d compactions, %d asks", len(e.compactions()), e.m.n)
	}
	var kept bool
	for _, m := range e.m.last() {
		if m.Role == core.RoleAssistant && slices.Contains(m.Content, core.Part(signed)) {
			kept = true
		}
	}
	if !kept {
		t.Fatalf("step 3 was shown no signed reasoning: %+v", e.m.last())
	}
	e.wellFormed()
}

// A pinned tool result is kept through a compaction: the pin maps to the
// record that owns the result's message (its model step), which the
// compaction head pins, and the result stays in the context.
func TestCompactPinsToolResult(t *testing.T) {
	e := newCompactEnv(t)
	read := Tool{Name: "read", Class: journal.ClassSafe, Run: func(context.Context, ToolCall) (json.RawMessage, error) {
		return json.Marshal("THE RESULT")
	}}
	e.m.answer = func(n int, req Request) (Response, error) {
		if n == 1 {
			return CallTools(Call{ID: "c1", Name: "read", Args: json.RawMessage(`{}`)}), nil
		}
		return Say(fmt.Sprintf("answer %d", n)), nil
	}
	w := e.worker()
	w.Tools = []Tool{read}
	e.offer("m0", "read it")
	e.wake(w)
	for i, text := range []string{"two", "three", "four"} {
		e.turn(fmt.Sprintf("m%d", i+1), text)
	}
	res := nth(t, e.read(), journal.KindTool, journal.PhaseResult, 1)
	step := nth(t, e.read(), journal.KindModel, journal.PhaseResult, 1)
	if _, err := e.in.Pin(ctx, e.k, user, "p1", res); err != nil {
		t.Fatal(err)
	}
	e.wake(e.worker())
	if _, _, err := e.in.Compact(ctx, e.k, user, "c1", e.cfg); err != nil {
		t.Fatal(err)
	}
	e.wake(e.worker())
	if hs := e.compactions(); len(hs) != 1 || fmt.Sprint(hs[0].Pinned) != "["+step+"]" {
		t.Fatalf("heads %+v, want the model step %s pinned", hs, step)
	}
	var kept bool
	for _, m := range Transcript(e.fold()) {
		for _, p := range m.Content {
			if r, ok := p.(core.ToolResultPart); ok && r.Content == "THE RESULT" {
				kept = true
			}
		}
	}
	if !kept {
		t.Fatalf("the pinned result left the context: %q", texts(Transcript(e.fold())))
	}
	e.wellFormed()
}

// infoModel is a stepModel that reports which model it is.
type infoModel struct {
	*stepModel
	info core.ModelInfo
}

func (m infoModel) Info() core.ModelInfo { return m.info }

// Wake resolves the window and reserve for the model it asks (its
// Info): with only ModelWindows set, the trigger fires.
func TestCompactModelWindows(t *testing.T) {
	e := newCompactEnv(t)
	e.m.answer = measuredSay(1600)
	m := core.ModelInfo{Provider: "p", Name: "small"}
	e.cfg.ModelWindows = map[core.ModelInfo]int64{m: 2000}
	e.cfg.ModelReserves = map[core.ModelInfo]int64{m: 500}
	for i, text := range []string{"one", "two"} {
		w := e.worker()
		w.Model = infoModel{stepModel: e.m, info: m}
		e.offer(fmt.Sprintf("m%d", i), text)
		e.wake(w)
	}
	if hs := e.compactions(); len(hs) != 1 || hs[0].Reason != journal.CompactThreshold {
		t.Fatalf("heads %+v, want one threshold compaction", hs)
	}
}

// A session's Usage sums the summaries' cost apart from the turns', from the
// compaction records on every branch.
func TestCompactUsageSummaries(t *testing.T) {
	e := newCompactEnv(t)
	e.m.answer = measuredSay(5)
	for i, text := range []string{"one", "two", "three"} {
		e.turn(fmt.Sprintf("m%d", i), text)
	}
	if _, _, err := e.in.Compact(ctx, e.k, user, "c1", e.cfg); err != nil {
		t.Fatal(err)
	}
	e.wake(e.worker())
	if _, err := e.in.Uncompact(ctx, e.k, user, "u1"); err != nil {
		t.Fatal(err)
	}
	e.wake(e.worker())
	if _, _, err := e.in.Compact(ctx, e.k, user, "c2", e.cfg); err != nil {
		t.Fatal(err)
	}
	e.wake(e.worker())
	if n := len(e.compactions()); n != 2 {
		t.Fatalf("%d compactions, want 2", n)
	}
	var uv UsageView
	if err := NewViews(e.store).View(ctx, e.k, func(v *View) error {
		uv = UsageOf(v)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	u, err := Delegator{Store: e.store}.UsageFrom(ctx, e.k, uv)
	if err != nil {
		t.Fatal(err)
	}
	if u.Summaries != (core.Usage{InputTokens: 14, OutputTokens: 6}) || u.Turns != (core.Usage{InputTokens: 15}) {
		t.Fatalf("usage %+v", u)
	}
}

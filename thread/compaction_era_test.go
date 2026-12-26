package thread_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/compaction"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// The compaction-era fixtures were written by weft at 0d5d6a07, the
// build before CompactionConfig, through the options it replaced:
// ContextWindow(100_000), Reserve(1_000), KeepRecent(1), NoAutoCompact(),
// SummaryModel(m), SummaryPrompt("SUMMARIZE PLEASE"),
// SummaryFocus("keep the order ids"), SummaryMaxTokens(500), a
// BeforeCompact returning Proceed and a CheckSummary returning nil.
// compaction-era-before.jsonl is the session after three turns and a pin;
// compaction-era-after.jsonl is the same session after
// Worker.Compact(SummaryInstructions("mention the refund"),
// Actor("ops:maya"), IdempotencyKey("c1")) and the wake that applied it;
// compaction-era-plan.json holds the preview and the plan that build
// returned and what its summary model was asked.

// eraConfig is the fixtures' configuration as one CompactionConfig, the
// summary model answering what the fixtures' did.
func eraConfig() (thread.CompactionConfig, *wefttest.Model) {
	answer := wefttest.Say("Goal: refund order 42. Progress: q1 and q2 answered.").WithUsage(core.Usage{InputTokens: 70, OutputTokens: 12})
	summarizer := wefttest.Script(answer, answer)
	return thread.CompactionConfig{
		Reserve: 1_000, KeepRecent: 1,
		SummaryModel: summarizer, SummaryPrompt: "SUMMARIZE PLEASE", SummaryInstructions: "keep the order ids",
		SummaryMaxTokens: 500,
		Before: func(context.Context, *thread.Preparation) (thread.CompactionVerdict, error) {
			return thread.KeepPlan(), nil
		},
		CheckSummary: func(thread.Summary) error { return nil },
	}, summarizer
}

// exportLines is the export of s, one decoded line each.
func exportLines(t *testing.T, ctx context.Context, s *thread.Session) []map[string]json.RawMessage {
	t.Helper()
	var b bytes.Buffer
	if err := s.Export(ctx, &b); err != nil {
		t.Fatal(err)
	}
	return decodeLines(t, b.Bytes())
}

func decodeLines(t *testing.T, b []byte) []map[string]json.RawMessage {
	t.Helper()
	var out []map[string]json.RawMessage
	sc := bufio.NewScanner(bytes.NewReader(b))
	sc.Buffer(nil, 1<<24)
	for sc.Scan() {
		var m map[string]json.RawMessage
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			t.Fatal(err)
		}
		out = append(out, m)
	}
	return out
}

// normalized is a record line of an export with what differs between
// two writes of the same record taken out: its id, its time, its hash
// chain (commit, prev), the lease epoch it was written under, and the
// head's input_id (the inbox row's number in its store: an import starts
// a store's inbox afresh, so the row that was the session's fifth there
// is its first here).
func normalized(t *testing.T, line map[string]json.RawMessage) map[string]json.RawMessage {
	t.Helper()
	var env map[string]json.RawMessage
	if err := json.Unmarshal(line["envelope"], &env); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"id", "at", "commit", "prev", "epoch"} {
		delete(env, k)
	}
	var head map[string]json.RawMessage
	if err := json.Unmarshal(env["head"], &head); err != nil {
		t.Fatal(err)
	}
	if _, ok := head["input_id"]; !ok {
		t.Fatal("a compaction record from a row carries its input_id")
	}
	delete(head, "input_id")
	hb, err := json.Marshal(head)
	if err != nil {
		t.Fatal(err)
	}
	env["head"] = hb
	b, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]json.RawMessage{"envelope": b}
	for k, v := range line {
		if k != "envelope" {
			out[k] = v
		}
	}
	return out
}

// Worker.Compact under a CompactionConfig writes the same compaction
// record, byte for byte, as the build before it wrote through the
// scattered options, from the same session (ids, time, chain, epoch
// and the inbox row's number normalised): the same head (reason, first
// kept, pins, tokens, the summary model's provider, model and usage, the
// actor) and the same
// payload (the summary). The plan returned, the preview and what the
// summary model was asked (prompt, range, output cap) are the same too,
// but for the ask that ends the request.
func TestCompactWritesTheRecordTheOlderOptionsWrote(t *testing.T) {
	ctx := context.Background()
	st := fixtureStorage()
	k := importFixture(t, ctx, st, "testdata/compaction-era-before.jsonl")
	cfg, summarizer := eraConfig()
	w := mustWorker(t, st, mustDefine(t, core.New(wefttest.Script(), core.Name("compaction-era")), thread.Compaction(cfg)))
	preview, err := w.PreviewCompaction(ctx, k, thread.SummaryInstructions("mention the refund"))
	if err != nil {
		t.Fatal(err)
	}
	plan, err := w.Compact(ctx, k, thread.SummaryInstructions("mention the refund"), thread.Actor("ops:maya"), thread.IdempotencyKey("c1"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Wake(ctx, k); err != nil {
		t.Fatal(err)
	}

	raw, err := os.ReadFile("testdata/compaction-era-plan.json")
	if err != nil {
		t.Fatal(err)
	}
	var want struct {
		Preview  thread.CompactionPlan `json:"preview"`
		Plan     thread.CompactionPlan `json:"plan"`
		Requests []core.ModelRequest   `json:"summary_requests"`
	}
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(preview, want.Preview) || !reflect.DeepEqual(plan, want.Plan) {
		t.Errorf("preview %+v, plan %+v; the older build's %+v, %+v", preview, plan, want.Preview, want.Plan)
	}
	for i := range want.Requests { // since 0.29.2 the request ends with weft's own ask
		want.Requests[i].Messages = compaction.SummaryInput("", want.Requests[i].Messages)
	}
	got, _ := json.Marshal(summarizer.Requests())
	if old, _ := json.Marshal(want.Requests); !bytes.Equal(got, old) {
		t.Errorf("the summary model was asked\n %s\nthe older build asked\n %s", got, old)
	}

	after, err := os.ReadFile("testdata/compaction-era-after.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	gotLines, wantLines := exportLines(t, ctx, st.Session(k)), decodeLines(t, after)
	if len(gotLines) != len(wantLines) {
		t.Fatalf("export has %d lines, the older build's %d", len(gotLines), len(wantLines))
	}
	var compacted int
	for i := range wantLines {
		if !bytes.Contains(wantLines[i]["envelope"], []byte(`"kind":"compaction"`)) {
			continue
		}
		compacted++
		g, o := normalized(t, gotLines[i]), normalized(t, wantLines[i])
		gb, _ := json.Marshal(g)
		ob, _ := json.Marshal(o)
		if !bytes.Equal(gb, ob) {
			t.Errorf("compaction record differs from the older build's:\n got  %s\n want %s", gb, ob)
		}
		var env struct {
			Head json.RawMessage `json:"head"`
		}
		_ = json.Unmarshal(g["envelope"], &env)
		if !strings.Contains(string(env.Head), `"reason":"manual"`) {
			t.Errorf("head %s", env.Head)
		}
	}
	if compacted != 1 {
		t.Fatalf("%d compaction records in the older build's export, want 1", compacted)
	}
}

// compaction-era-compactor.jsonl was written by weft at 9a9864fb, the
// build before CompactionConfig, from compaction-era-before.jsonl
// through ContextWindow(100_000), Reserve(1_000), KeepRecent(1),
// NoAutoCompact() and a WithCompactor whose Compact returned
// CompactionPlan{Summary: compactorSummary, FirstKept: p.FirstKept},
// by Worker.Compact(Actor("ops:maya"), IdempotencyKey("c2")) and the wake
// that applied it.
const compactorSummary = "Order 42: refund agreed (written by hand)."

// A Before hook returning ReplacePlan is what WithCompactor was: the
// manual compaction it replaces writes, byte for byte, the record the
// older build's Compactor wrote (ids, time, chain, epoch and the inbox
// row's number normalised), reason manual.
func TestReplacePlanWritesTheRecordWithCompactorWrote(t *testing.T) {
	ctx := context.Background()
	st := fixtureStorage()
	k := importFixture(t, ctx, st, "testdata/compaction-era-before.jsonl")
	w := mustWorker(t, st, mustDefine(t, core.New(wefttest.Script(), core.Name("compaction-era")), thread.Compaction(thread.CompactionConfig{
		Reserve: 1_000, KeepRecent: 1,
		Before: func(_ context.Context, p *thread.Preparation) (thread.CompactionVerdict, error) {
			return thread.ReplacePlan(thread.CompactionPlan{Summary: compactorSummary, FirstKept: p.FirstKept}), nil
		},
	})))
	if _, err := w.Compact(ctx, k, thread.Actor("ops:maya"), thread.IdempotencyKey("c2")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Wake(ctx, k); err != nil {
		t.Fatal(err)
	}
	old, err := os.ReadFile("testdata/compaction-era-compactor.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	gotLines, wantLines := exportLines(t, ctx, st.Session(k)), decodeLines(t, old)
	if len(gotLines) != len(wantLines) {
		t.Fatalf("export has %d lines, the older build's %d", len(gotLines), len(wantLines))
	}
	var compacted int
	for i := range wantLines {
		if !bytes.Contains(wantLines[i]["envelope"], []byte(`"kind":"compaction"`)) {
			continue
		}
		compacted++
		gb, _ := json.Marshal(normalized(t, gotLines[i]))
		ob, _ := json.Marshal(normalized(t, wantLines[i]))
		if !bytes.Equal(gb, ob) {
			t.Errorf("compaction record differs from the older build's:\n got  %s\n want %s", gb, ob)
		}
		if !bytes.Contains(ob, []byte(`"reason":"manual"`)) {
			t.Errorf("the older build's record is not manual: %s", ob)
		}
	}
	if compacted != 1 {
		t.Fatalf("%d compaction records in the older build's export, want 1", compacted)
	}
}

// A compaction record an older build wrote still reads: the model is
// shown its summary, then the pinned record and the kept tail; Uncompact
// undoes it and the model is shown what it was shown before.
func TestAnOlderBuildsCompactionReadsAndUncompacts(t *testing.T) {
	ctx := context.Background()
	before := fixtureStorage()
	kb := importFixture(t, ctx, before, "testdata/compaction-era-before.jsonl")
	raw, err := before.Session(kb).Messages(ctx)
	if err != nil {
		t.Fatal(err)
	}
	st := fixtureStorage()
	k := importFixture(t, ctx, st, "testdata/compaction-era-after.jsonl")
	w := mustWorker(t, st, mustDefine(t, core.New(wefttest.Script(), core.Name("compaction-era"))))
	s := st.Session(k)
	msgs, err := s.Messages(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) < 2 || !strings.Contains(msgs[0].Text(), "Goal: refund order 42.") || msgs[1].Text() != "q1 order 42" {
		t.Fatalf("context = %v, want the summary, then the pinned first message", msgs)
	}
	if err := s.Uncompact(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Wake(ctx, k); err != nil {
		t.Fatal(err)
	}
	msgs, err = s.Messages(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(msgs, raw) {
		t.Errorf("after Uncompact = %v, want the context before the compaction %v", msgs, raw)
	}
	var kinds []string
	for e, err := range s.Entries(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		kinds = append(kinds, e.Kind)
	}
	if !strings.Contains(strings.Join(kinds, " "), journal.KindCompaction+" leaf") {
		t.Errorf("entries %v, want the older compaction then the undo's leaf", kinds)
	}
}

// askRec is a Summarizer that records what it is asked and answers one
// text.
type askRec struct {
	mu  sync.Mutex
	ins []thread.SummaryInput
}

func (r *askRec) Summarize(_ context.Context, in thread.SummaryInput) (thread.Summary, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ins = append(r.ins, in)
	return thread.Summary{Text: "the summary", Usage: core.Usage{InputTokens: 5, OutputTokens: 2}}, nil
}

// Automatic and manual compaction run one planner under one
// CompactionConfig: the plan the trigger wrote in a turn and the one
// PreviewCompaction makes of the same session state (exported from the
// Before hook as the trigger planned, imported elsewhere) are the same
// but for the reason, and the summarizer was asked the same.
func TestAutoAndManualCompactionPlanAlike(t *testing.T) {
	ctx := context.Background()
	var snap bytes.Buffer
	var auto []thread.CompactionPlan
	var mu sync.Mutex
	var s *thread.Session
	sum := &askRec{}
	cfg := thread.CompactionConfig{Window: 4000, Reserve: 500, KeepRecent: 500, Summarizer: sum, SummaryInstructions: "keep ids",
		Before: func(ctx context.Context, p *thread.Preparation) (thread.CompactionVerdict, error) {
			mu.Lock()
			defer mu.Unlock()
			if p.Reason == thread.ReasonThreshold && snap.Len() == 0 {
				if err := s.Export(ctx, &snap); err != nil {
					return thread.CompactionVerdict{}, err
				}
			}
			return thread.KeepPlan(), nil
		},
		After: func(_ context.Context, c thread.CompactionPlan) {
			mu.Lock()
			defer mu.Unlock()
			auto = append(auto, c)
		},
	}
	s = mustCreateManual(t, ctx, thread.Memory(), core.New(wefttest.Script(heavy(4)...), core.Name("test-agent")), thread.Compaction(cfg))
	for _, text := range []string{long("a"), long("b"), long("c"), "short"} {
		if _, err := s.Send(ctx, core.User(text)); err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s)
	}
	mu.Lock()
	if len(auto) == 0 || auto[0].Reason != thread.ReasonThreshold || snap.Len() == 0 {
		mu.Unlock()
		t.Fatalf("automatic compactions %+v (snapshot %d bytes), want a threshold one", auto, snap.Len())
	}
	first, exported := auto[0], snap.Bytes()
	asked := sum.ins[0]
	mu.Unlock()

	other := thread.Memory()
	k, err := other.Import(ctx, bytes.NewReader(exported))
	if err != nil {
		t.Fatal(err)
	}
	w := mustWorker(t, other, mustDefine(t, core.New(wefttest.Script(), core.Name("test-agent")), thread.Compaction(cfg)))
	manual, err := w.PreviewCompaction(ctx, k)
	if err != nil {
		t.Fatal(err)
	}
	if manual.Reason != thread.ReasonManual {
		t.Errorf("preview reason %s, want manual", manual.Reason)
	}
	first.ID, manual.Reason = "", first.Reason
	if !reflect.DeepEqual(manual, first) {
		t.Errorf("manual plan %+v\nautomatic plan %+v", manual, first)
	}
	sum.mu.Lock()
	again := sum.ins[len(sum.ins)-1]
	sum.mu.Unlock()
	if again.Reason != thread.ReasonManual {
		t.Errorf("the preview asked with reason %s", again.Reason)
	}
	again.Reason = asked.Reason
	if !reflect.DeepEqual(again, asked) {
		t.Errorf("the preview asked the summarizer %+v\nthe trigger asked %+v", again, asked)
	}
}

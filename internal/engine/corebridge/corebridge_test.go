package corebridge_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/mw"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/engine/corebridge"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/sqlitestore"
)

var (
	ctx    = context.Background()
	user   = engine.Verified("user")
	decKey = []byte("decision-key")
)

const system = "be useful"

// rig is one session on a SQLite file, driven by the engine over a core
// agent through the bridge.
type rig struct {
	t     *testing.T
	file  string
	store *sqlitestore.Store
	k     journal.SessionKey
	agent *core.Agent
	skew  atomic.Int64 // added to the store clock, in nanoseconds
}

func newRig(t *testing.T, agent *core.Agent) *rig {
	t.Helper()
	r := &rig{t: t, file: filepath.Join(t.TempDir(), "j.db"), agent: agent}
	r.store = r.open()
	h, err := r.store.Create(ctx, journal.Header{Format: journal.Format, ID: "s1", Namespace: "ns", KeyRef: "key1", IDScheme: journal.IDSchemeI1})
	if err != nil {
		t.Fatal(err)
	}
	r.k = journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
	return r
}

// open opens another handle on the session's file.
func (r *rig) open() *sqlitestore.Store {
	r.t.Helper()
	s, err := sqlitestore.Open(r.file, func() time.Time { return time.Now().Add(time.Duration(r.skew.Load())) })
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() { _ = s.Close() })
	return s
}

// bridge is one read of a's tools and the engine tools built from it.
func bridge(t *testing.T, a *core.Agent) (seam.ToolSet, []engine.Tool) {
	t.Helper()
	set, err := seam.ReadTools(a)
	if err != nil {
		t.Fatal(err)
	}
	tools, err := corebridge.Tools(a, set)
	if err != nil {
		t.Fatal(err)
	}
	return set, tools
}

func (r *rig) worker() engine.Worker {
	r.t.Helper()
	set, tools := bridge(r.t, r.agent)
	return engine.Worker{Store: r.store, Model: corebridge.Model{Agent: r.agent, Tools: set}, Tools: tools, System: system, Stop: corebridge.Stop(r.agent),
		Keyring: map[string][]byte{"key1": []byte("salt")}, Holder: "w1", TTL: 30 * time.Second,
		DecisionKeys: map[string][]byte{"dk1": decKey}}
}

func (r *rig) send(key string, msg core.Message) {
	r.t.Helper()
	if _, _, err := (engine.Inbox{Store: r.store}).Send(ctx, r.k, user, key, msg); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rig) wake() {
	r.t.Helper()
	if err := r.worker().Wake(ctx, r.k); err != nil {
		r.t.Fatal(err)
	}
}

// fold folds the session from a fresh handle on its file: what a new
// process reads back.
func (r *rig) fold() engine.State {
	r.t.Helper()
	recs, err := r.open().Read(ctx, r.k, 0, 0)
	if err != nil {
		r.t.Fatal(err)
	}
	s, err := engine.Fold(r.k.ID, recs)
	if err != nil {
		r.t.Fatal(err)
	}
	return s
}

func (r *rig) records(kind string) []journal.StoredRecord {
	r.t.Helper()
	recs, err := r.store.Read(ctx, r.k, 0, 0)
	if err != nil {
		r.t.Fatal(err)
	}
	var out []journal.StoredRecord
	for _, rec := range recs {
		if rec.Kind == kind {
			out = append(out, rec)
		}
	}
	return out
}

// modelResults returns the session's model result records (not the
// model intents written before each call).
func (r *rig) modelResults() []journal.StoredRecord {
	r.t.Helper()
	var out []journal.StoredRecord
	for _, rec := range r.records(journal.KindModel) {
		if rec.Phase == journal.PhaseResult {
			out = append(out, rec)
		}
	}
	return out
}

func toolResults(tr []core.Message) []core.ToolResultPart {
	var out []core.ToolResultPart
	for _, m := range tr {
		for _, p := range m.Content {
			if r, ok := p.(core.ToolResultPart); ok {
				out = append(out, r)
			}
		}
	}
	return out
}

// J13: a turn input with an image and a model answer with signed
// reasoning are stored on core's message wire and come back exactly as
// sent: the next model call is shown the image's bytes and the reasoning
// with its signature, tagged with the provider that issued it, and a new
// process folds the same transcript.
func TestImagesAndReasoningRoundTrip(t *testing.T) {
	png := []byte{0x89, 'P', 'N', 'G', 0, 1, 2, 3}
	model := wefttest.Script(
		wefttest.Raw(core.ModelReasoningDelta{Text: "it has whiskers", Signature: "sig-1"}, core.ModelTextDelta{Text: "a cat"},
			core.ModelFinish{Reason: core.StopEndTurn, Usage: core.Usage{InputTokens: 10, OutputTokens: 5, ReasoningTokens: 2}}),
		wefttest.Say("still a cat"),
	)
	r := newRig(t, core.New(model))
	in := core.UserParts(core.TextPart{Text: "what is this?"}, core.FilePart{MediaType: "image/png", Data: png})
	r.send("m1", in)
	r.wake()
	r.send("m2", core.User("sure?"))
	r.wake()

	answer := core.Message{Role: core.RoleAssistant, Content: []core.Part{
		core.ReasoningPart{Text: "it has whiskers", Signature: "sig-1", Provider: "wefttest"},
		core.TextPart{Text: "a cat"},
	}}
	shown := []core.Message{in, answer, core.User("sure?")}
	reqs := model.Requests()
	if len(reqs) != 2 || reqs[1].System != system || !reflect.DeepEqual(reqs[1].Messages, shown) {
		t.Fatalf("second model call shown %+v", reqs[len(reqs)-1].Messages)
	}
	if got, want := engine.Transcript(r.fold()), append(shown, core.Assistant("still a cat")); !reflect.DeepEqual(got, want) {
		t.Fatalf("folded transcript\n got %+v\nwant %+v", got, want)
	}
	models := r.modelResults()
	var h journal.ModelResultHead
	if err := json.Unmarshal(models[0].Head, &h); err != nil || h.Provider != "wefttest" || h.Model != "script" ||
		h.Usage == nil || h.Usage.ReasoningTokens != 2 {
		t.Fatalf("head %s %v", models[0].Head, err)
	}
	if s := string(models[0].Payload.Inline); strings.Contains(s, `"provider":"wefttest","model"`) || !strings.Contains(s, `"signature":"sig-1","provider":"wefttest"`) {
		t.Fatalf("payload %s", s)
	}
}

// slowIn is the input of the slow tool.
type slowIn struct{}

// The core rules a turn keeps when the engine drives it through the
// bridge: tool failures, panics, unknown tools and capped results are
// data the model sees (rules 1, 8), results are shown in call order
// (rule 3), a hung tool that is not Idempotent reads the one unknown
// sentence (rule 9, ADR 0033), every model step and served call passes
// the WrapModel and WrapTools chains, a retrying middleware included,
// and reports its run's events (rule 10), and the handler's Call carries
// the engine's key and attempt (the fence value).
func TestCoreRulesUnderTheEngine(t *testing.T) {
	var mu sync.Mutex
	var served []core.Call
	seeServed := func(next core.ToolCaller) core.ToolCaller {
		return func(ctx context.Context, call core.ToolCallPart) (string, error) {
			if c, ok := core.CallFromContext(ctx); ok {
				mu.Lock()
				served = append(served, c)
				mu.Unlock()
			}
			return next(ctx, call)
		}
	}
	var runs int
	tap := func(_ context.Context, ev core.Event) {
		if _, ok := ev.(core.RunStart); ok {
			mu.Lock()
			runs++
			mu.Unlock()
		}
	}
	fail := core.Tool("fail", "Fails.", func(context.Context, struct{}) (string, error) {
		return "", errors.New("card declined")
	}, core.Idempotent(), core.NoApproval())
	boom := core.Tool("boom", "Panics.", func(context.Context, struct{}) (string, error) {
		panic("kaboom")
	}, core.Idempotent(), core.NoApproval())
	big := core.Tool("big", "Big.", func(context.Context, struct{}) (string, error) {
		return strings.Repeat("x", 100), nil
	}, core.Idempotent(), core.MaxResultBytes(10), core.NoApproval())
	// It gives no answer of its own: a handler that answers after its
	// deadline has that answer applied over the `unknown` (see
	// the engine tests' TestLateAnswerReplacesATimeoutUnknown).
	slow := core.Tool("slow", "Hangs.", func(ctx context.Context, _ slowIn) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}, core.Timeout(50*time.Millisecond), core.NoApproval())
	pay := core.Tool("pay", "Pays.", func(ctx context.Context, _ struct{}) (string, error) {
		return "paid", nil
	}, core.IdempotentByKey(), core.NoApproval())
	model := wefttest.Script(
		wefttest.Fail(errors.New("503 overloaded")),
		wefttest.ToolCalls(
			wefttest.Call{Name: "fail"}, wefttest.Call{Name: "boom"}, wefttest.Call{Name: "big"},
			wefttest.Call{Name: "slow"}, wefttest.Call{Name: "pay"}, wefttest.Call{Name: "nosuch"},
		),
		wefttest.Say("done"),
	)
	agent := core.New(model, fail, boom, big, slow, pay, core.Tap(tap), core.WrapTools(seeServed),
		core.WrapModel(mw.Retry(mw.BaseDelay(time.Millisecond), mw.Classifier(func(error) bool { return true }))))
	r := newRig(t, agent)
	r.send("m1", core.User("go"))
	r.wake()

	s := r.fold()
	if tu := s.Turn(); !tu.Ended || tu.Reason != "" || len(tu.Models) != 2 {
		t.Fatalf("turn %+v", tu)
	}
	want := []core.ToolResultPart{
		{CallID: "call_1", Name: "fail", Content: "card declined", IsError: true},
		{CallID: "call_2", Name: "boom", Content: `tool "boom" panicked: kaboom`, IsError: true},
		{CallID: "call_3", Name: "big", Content: "xxxxxxxxxx\n…[truncated 90 bytes]"},
		{CallID: "call_4", Name: "slow", Content: `OUTCOME_UNKNOWN: tool "slow" did not answer within 50ms; ` + engine.UnknownText, IsError: true},
		{CallID: "call_5", Name: "pay", Content: "paid"},
		{CallID: "call_6", Name: "nosuch", Content: `NO_SUCH_TOOL: no tool named "nosuch"`, IsError: true},
	}
	if got := toolResults(engine.Transcript(s)); !reflect.DeepEqual(got, want) {
		t.Fatalf("results\n got %+v\nwant %+v", got, want)
	}
	if n := len(model.Requests()); n != 3 {
		t.Fatalf("%d model requests, want 3 (one retried)", n)
	}
	mu.Lock()
	defer mu.Unlock()
	if runs != 2 {
		t.Fatalf("%d runs reported, want one per engine model step", runs)
	}
	if len(served) != 5 {
		t.Fatalf("the tool chain ran %d times, want once per served call: %+v", len(served), served)
	}
	names := map[string]core.Call{}
	for _, c := range served {
		names[c.Name] = c
	}
	for _, n := range []string{"fail", "boom", "big", "slow", "pay"} {
		if c, ok := names[n]; !ok || c.Attempt != 1 || c.CallID == "" {
			t.Fatalf("%s served as %+v (seen %v)", n, c, ok)
		}
	}
	if c := names["pay"]; c.IdempotencyKey == "" || c.Approved {
		t.Fatalf("pay served as %+v, want the intent's key", c)
	}
}

// Rule 11: a max_tokens step with tool calls executes none of them. The
// step, its calls and their "not executed" results are one append, so a
// worker that takes over finds no call without a result; the model is
// asked again as the turn's next step. A call to a tool that needs
// approval opens no wait, and one to a child tool creates no child.
func TestMaxTokensCallsAreNotExecuted(t *testing.T) {
	ran := false
	pay := func(name string, opts ...core.ToolOption) *core.ToolDef {
		return core.Tool(name, "Pays.", func(context.Context, struct{}) (string, error) {
			ran = true
			return "paid", nil
		}, core.NoApproval()).With(opts...)
	}
	model := wefttest.Script(
		wefttest.Raw(core.ModelToolCall{ID: "c1", Name: "pay", Args: json.RawMessage(`{}`)},
			core.ModelToolCall{ID: "c2", Name: "gated", Args: json.RawMessage(`{}`)},
			core.ModelToolCall{ID: "c3", Name: "nosuch", Args: json.RawMessage(`{"a":`)},
			core.ModelFinish{Reason: core.StopMaxTokens, Usage: core.Usage{InputTokens: 7, OutputTokens: 3}}),
		wefttest.Truncated("cut"),
	)
	r := newRig(t, core.New(model, pay("pay"), pay("gated", core.RequireApproval())))
	r.send("m1", core.User("pay"))
	r.wake()

	s := r.fold()
	tu := s.Turn()
	if ran || len(r.records(journal.KindWait)) != 0 || !tu.Ended || len(tu.Models) != 2 {
		t.Fatalf("ran %v, turn %+v", ran, tu)
	}
	if u := tu.Models[0].Response.Usage; u.InputTokens != 7 || u.OutputTokens != 3 {
		t.Fatalf("the cut step's usage %+v is not recorded", u)
	}
	if resp := tu.Models[1].Response; resp.StopReason != core.StopMaxTokens || resp.Message.Text() != "cut" {
		t.Fatalf("recorded %+v", resp)
	}
	shown := toolResults(model.Requests()[1].Messages)
	if len(shown) != 3 {
		t.Fatalf("second ask shown %+v", shown)
	}
	for _, p := range shown {
		if want := "tool call " + p.Name + " was not executed: the response hit the output token limit"; !p.IsError || p.Content != want {
			t.Errorf("shown %+v, want %q", p, want)
		}
	}
	recs, err := r.store.Read(ctx, r.k, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	var batch []string // the records of the append that holds the cut step's answer
	for _, rec := range recs {
		if batch == nil && (rec.Kind != journal.KindModel || rec.Phase != journal.PhaseResult) {
			continue
		}
		batch = append(batch, rec.Kind+"/"+rec.Phase)
		if rec.End {
			break
		}
	}
	want := []string{"model/result", "tool/intent", "tool/intent", "tool/intent", "tool/result", "tool/result", "tool/result"}
	if !reflect.DeepEqual(batch, want) {
		t.Fatalf("the cut step's append holds %v, want %v", batch, want)
	}
}

// Rule 7: a model that breaks the stream contract is a model error: the
// turn ends EndModelError naming ErrModelContract, and nothing it streamed
// is recorded.
func TestModelContractUnderTheEngine(t *testing.T) {
	model := wefttest.Script(wefttest.Raw(core.ModelTextDelta{Text: "x"},
		core.ModelFinish{Reason: core.StopEndTurn}, core.ModelFinish{Reason: core.StopEndTurn}))
	r := newRig(t, core.New(model))
	r.send("m1", core.User("hi"))
	r.wake()
	s := r.fold()
	tu := s.Turn()
	ends := r.records(journal.KindTurn)
	end := ends[len(ends)-1]
	if !tu.Ended || tu.Reason != engine.EndModelError || len(tu.Models) != 0 ||
		!strings.Contains(string(end.Payload.Inline), core.ErrModelContract.Error()) {
		t.Fatalf("turn %+v, end %s", tu, end.Payload.Inline)
	}
}

// A RequireApproval tool parks as an engine wait (J3), never inside the
// model step; once a decision approves it, the handler runs with Approved
// set, the intent's key and its attempt.
func TestApprovalRunsApproved(t *testing.T) {
	var got core.Call
	refund := core.Tool("refund", "Refunds.", func(ctx context.Context, _ struct{}) (string, error) {
		got, _ = core.CallFromContext(ctx)
		return "refunded", nil
	}, core.RequireApproval(), core.IdempotentByKey())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund"}), wefttest.Say("done"))
	r := newRig(t, core.New(model, refund))
	r.send("m1", core.User("refund it"))
	r.wake()
	s := r.fold()
	var w *engine.Wait
	for _, ts := range s.Steps {
		if ts.Open() {
			w = ts.Wait
		}
	}
	if w == nil || got.CallID != "" {
		t.Fatalf("no open wait (handler saw %+v)", got)
	}
	if _, err := (engine.Inbox{Store: r.store}).Decide(ctx, r.k, user, "d1", engine.DecisionFor(w, engine.OutcomeApprove),
		engine.SigningKey{ID: "dk1", Key: decKey}); err != nil {
		t.Fatal(err)
	}
	r.wake()
	if !got.Approved || got.Attempt != 1 || got.IdempotencyKey == "" || got.CallID != "call_1" {
		t.Fatalf("handler saw %+v", got)
	}
	if s := r.fold(); !s.Turn().Ended || s.Turn().Reason != "" {
		t.Fatalf("turn %+v", s.Turn())
	}
}

// A RequireApproval core tool goes through the engine's decision chain:
// a session grant decides it with no wait (the handler runs with
// Approved set), and a deny grant refuses it with its reason, which the
// model is shown.
func TestGrantDecidesCoreApprovalTool(t *testing.T) {
	for _, deny := range []bool{false, true} {
		var got core.Call
		refund := core.Tool("refund", "Refunds.", func(ctx context.Context, _ struct{}) (string, error) {
			got, _ = core.CallFromContext(ctx)
			return "refunded", nil
		}, core.RequireApproval(), core.AllowAlways(), core.IdempotentByKey())
		model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund"}), wefttest.Say("done"))
		r := newRig(t, core.New(model, refund))
		if _, err := (engine.Inbox{Store: r.store}).Grant(ctx, r.k, user, "g1",
			engine.Grant{Tool: "refund", Deny: deny, Reason: "no refunds"}); err != nil {
			t.Fatal(err)
		}
		r.send("m1", core.User("refund it"))
		r.wake()
		s := r.fold()
		if !s.Turn().Ended || len(r.records(journal.KindWait)) != 0 {
			t.Fatalf("deny %v: turn %+v, waits %d", deny, s.Turn(), len(r.records(journal.KindWait)))
		}
		if deny {
			res := toolResults(engine.Transcript(s))
			if got.CallID != "" || len(res) != 1 || !strings.Contains(res[0].Content, "no refunds") {
				t.Fatalf("deny: handler saw %+v, results %+v", got, res)
			}
			continue
		}
		if !got.Approved || got.CallID != "call_1" {
			t.Fatalf("handler saw %+v", got)
		}
	}
}

// A tool built with core.Reconcile gets the engine's Reconcile, asked
// with the intent's key; a found result is the call's text, recorded as
// Run records it.
func TestToolsReconcile(t *testing.T) {
	refund := core.Tool("refund", "Refunds.", func(context.Context, struct{}) (string, error) { return "refunded", nil },
		core.Reconcile(func(_ context.Context, key string) (bool, string, error) { return key == "K1", "refunded " + key, nil }), core.NoApproval())
	plain := core.Tool("plain", "Plain.", func(context.Context, struct{}) (string, error) { return "", nil }, core.NoApproval())
	_, tools := bridge(t, core.New(wefttest.Script(), refund, plain))
	if len(tools) != 2 || tools[1].Reconcile != nil {
		t.Fatalf("tools %+v", tools)
	}
	found, result, err := tools[0].Reconcile(ctx, engine.ToolCall{Key: "K1", Attempt: 2})
	if !found || err != nil || string(result) != `"refunded K1"` {
		t.Fatalf("K1: %v %s %v", found, result, err)
	}
	if found, result, err := tools[0].Reconcile(ctx, engine.ToolCall{Key: "K2"}); found || result != nil || err != nil {
		t.Fatalf("K2: %v %s %v", found, result, err)
	}
}

// Reconcile through the bridge: a core.Reconcile tool whose call a crash cut off
// before it ran is asked first; "not found" asked once the old attempt
// can no longer land (its intent's At plus the tool's timeout plus the
// lease TTL, on the store clock) runs the call again, attempt 2 under the
// same key.
func TestReconcileNotFoundReruns(t *testing.T) {
	var asked []string
	var served []core.Call
	refund := core.Tool("refund", "Refunds.", func(ctx context.Context, _ struct{}) (string, error) {
		c, _ := core.CallFromContext(ctx)
		served = append(served, c)
		return "refunded", nil
	}, core.Reconcile(func(_ context.Context, key string) (bool, string, error) {
		asked = append(asked, key)
		return false, "", nil
	}), core.NoApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund"}), wefttest.Say("done"))
	r := newRig(t, core.New(model, refund))
	r.send("m1", core.User("refund it"))
	w := r.worker()
	w.Hook = func(b engine.Boundary) bool { return b.Kind == engine.BToolBefore }
	if err := w.Wake(ctx, r.k); !errors.Is(err, engine.ErrKilled) {
		t.Fatalf("want ErrKilled, got %v", err)
	}
	r.skew.Store(int64(engine.DefaultToolTimeout + time.Minute))
	r.wake()
	s := r.fold()
	if len(asked) != 1 || len(served) != 1 || served[0].Attempt != 2 || served[0].IdempotencyKey != asked[0] || asked[0] == "" {
		t.Fatalf("asked %v, served %+v", asked, served)
	}
	if tu := s.Turn(); !tu.Ended || tu.Reason != "" {
		t.Fatalf("turn %+v", tu)
	}
}

// toolPhases returns the phases of the tool records of the session, in
// record order.
func (r *rig) toolPhases() []string {
	var out []string
	for _, rec := range r.records(journal.KindTool) {
		out = append(out, rec.Phase)
	}
	return out
}

// The agent's WrapTools chain runs once per call, at the engine's
// dispatch, never inside the model step. A caching middleware that
// answers without calling next is the call's recorded answer, intent and
// result both in the journal, and the handler never runs; a pass-through
// middleware sees each call exactly once.
func TestMiddlewareRunsOnceAtDispatch(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]int{}
	count := func(next core.ToolCaller) core.ToolCaller {
		return func(ctx context.Context, call core.ToolCallPart) (string, error) {
			mu.Lock()
			seen[call.Name]++
			mu.Unlock()
			return next(ctx, call)
		}
	}
	cache := func(next core.ToolCaller) core.ToolCaller {
		return func(ctx context.Context, call core.ToolCallPart) (string, error) {
			if call.Name == "quote" {
				return "cached 42", nil
			}
			return next(ctx, call)
		}
	}
	ran := false
	quote := core.Tool("quote", "Quotes.", func(context.Context, struct{}) (string, error) {
		ran = true
		return "fresh", nil
	}, core.NoApproval())
	echo := core.Tool("echo", "Echoes.", func(context.Context, struct{}) (string, error) { return "echoed", nil }, core.NoApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "quote"}, wefttest.Call{Name: "echo"}), wefttest.Say("done"))
	r := newRig(t, core.New(model, quote, echo, core.WrapTools(count, cache)))
	r.send("m1", core.User("go"))
	r.wake()

	s := r.fold()
	want := []core.ToolResultPart{{CallID: "call_1", Name: "quote", Content: "cached 42"}, {CallID: "call_2", Name: "echo", Content: "echoed"}}
	if got := toolResults(engine.Transcript(s)); !reflect.DeepEqual(got, want) || ran {
		t.Fatalf("results %+v (handler ran %v)", got, ran)
	}
	phases := map[string]int{}
	for _, p := range r.toolPhases() {
		phases[p]++
	}
	if phases[journal.PhaseIntent] != 2 || phases[journal.PhaseResult] != 2 {
		t.Fatalf("tool records %v, want an intent and a result per call", r.toolPhases())
	}
	mu.Lock()
	defer mu.Unlock()
	if seen["quote"] != 1 || seen["echo"] != 1 {
		t.Fatalf("middleware saw %v, want each call once", seen)
	}
}

// A served call is reported as the loop reports its own:
// a ToolStart, then its ToolFinish with the recorded result, numbered
// under the call's engine step id, to the agent's taps.
func TestServedCallsAreReported(t *testing.T) {
	var mu sync.Mutex
	var events []core.Event
	tap := func(_ context.Context, ev core.Event) {
		switch ev.(type) {
		case core.ToolStart, core.ToolFinish:
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
		}
	}
	echo := core.Tool("echo", "Echoes.", func(context.Context, struct{}) (string, error) { return "echoed", nil }, core.NoApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "echo", Args: `{"a":1}`}), wefttest.Say("done"))
	r := newRig(t, core.New(model, echo, core.Tap(tap)))
	r.send("m1", core.User("go"))
	r.wake()

	step := r.records(journal.KindTool)[0].Step
	want := []core.Event{
		core.ToolStart{RunID: step, Seq: 1, CallID: "call_1", Name: "echo", Args: json.RawMessage(`{"a":1}`)},
		core.ToolFinish{RunID: step, Seq: 2, CallID: "call_1", Name: "echo", Content: "echoed"},
	}
	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events\n got %+v\nwant %+v", events, want)
	}
}

// A session's model step hands its calls back through ReturnCalls: an
// ungated call is dispatched with nobody asked, so the agent's taps see
// no ToolApprovalRequested.
func TestUngatedCallIsNotAnnouncedAsAnApproval(t *testing.T) {
	var mu sync.Mutex
	var asked []core.Event
	tap := func(_ context.Context, ev core.Event) {
		if _, ok := ev.(core.ToolApprovalRequested); ok {
			mu.Lock()
			asked = append(asked, ev)
			mu.Unlock()
		}
	}
	echo := core.Tool("echo", "Echoes.", func(context.Context, struct{}) (string, error) { return "echoed", nil }, core.NoApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "echo", Args: `{}`}), wefttest.Say("done"))
	r := newRig(t, core.New(model, echo, core.Tap(tap)))
	r.send("m1", core.User("go"))
	r.wake()

	if len(r.records(journal.KindTool)) == 0 {
		t.Fatal("no tool records: the call was not dispatched")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(asked) != 0 {
		t.Fatalf("approval announced for an ungated call: %+v", asked)
	}
}

// A call the agent's ParkSource names (a debugger breakpoint) is
// parked as an engine wait, its source park_source, never a tool error;
// once a decision approves it, the handler runs once, Approved.
func TestParkSourceParksAsAWait(t *testing.T) {
	var runs []core.Call
	pay := core.Tool("pay", "Pays.", func(ctx context.Context, _ struct{}) (string, error) {
		c, _ := core.CallFromContext(ctx)
		runs = append(runs, c)
		return "paid", nil
	}, core.IdempotentByKey(), core.NoApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay"}), wefttest.Say("done"))
	r := newRig(t, core.New(model, pay, seam.ParkSource(func(context.Context) []string { return []string{"pay"} })))
	r.send("m1", core.User("pay it"))
	r.wake()
	s := r.fold()
	var w *engine.Wait
	for _, ts := range s.Steps {
		if ts.Open() {
			w = ts.Wait
		}
	}
	if w == nil || len(runs) != 0 {
		t.Fatalf("no open wait (handler ran %d times; results %+v)", len(runs), toolResults(engine.Transcript(s)))
	}
	if w.Head.Source != journal.ParkSource {
		t.Fatalf("wait source %q", w.Head.Source)
	}
	if _, err := (engine.Inbox{Store: r.store}).Decide(ctx, r.k, user, "d1", engine.DecisionFor(w, engine.OutcomeApprove),
		engine.SigningKey{ID: "dk1", Key: decKey}); err != nil {
		t.Fatal(err)
	}
	r.wake()
	if len(runs) != 1 || !runs[0].Approved || runs[0].Attempt != 1 {
		t.Fatalf("handler ran %+v", runs)
	}
	want := []core.ToolResultPart{{CallID: "call_1", Name: "pay", Content: "paid"}}
	if s := r.fold(); !s.Turn().Ended || !reflect.DeepEqual(toolResults(engine.Transcript(s)), want) {
		t.Fatalf("turn %+v, results %+v", s.Turn(), toolResults(engine.Transcript(s)))
	}
}

// A tool that is not Idempotent whose handler panicked gave no answer of
// its own: core answers OUTCOME_UNKNOWN (ADR 0032), and the call is
// recorded `unknown`, never a plain `error`, its text core's.
func TestPanickingNeverToolIsUnknown(t *testing.T) {
	boom := core.Tool("boom", "Panics.", func(context.Context, struct{}) (string, error) {
		panic("kaboom")
	}, core.NoApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "boom"}), wefttest.Say("done"))
	r := newRig(t, core.New(model, boom))
	r.send("m1", core.User("go"))
	r.wake()

	var status string
	for _, rec := range r.records(journal.KindTool) {
		if rec.Phase == journal.PhaseResult {
			var h journal.ToolResultHead
			if err := json.Unmarshal(rec.Head, &h); err != nil {
				t.Fatal(err)
			}
			status = h.Status
		}
	}
	want := []core.ToolResultPart{{CallID: "call_1", Name: "boom", IsError: true,
		Content: `OUTCOME_UNKNOWN: tool "boom" panicked before it answered (kaboom); ` + engine.UnknownText}}
	if got := toolResults(engine.Transcript(r.fold())); status != journal.ToolUnknown || !reflect.DeepEqual(got, want) {
		t.Fatalf("status %q, results %+v", status, got)
	}
}

// named is a model with an identity of its own.
type named struct {
	core.Model
	info core.ModelInfo
}

func (n named) Info() core.ModelInfo { return n.info }

// J13: under mw.Fallback the stamp names the model that answered,
// not the agent's primary: a backup's answer is stamped with the backup,
// and its untagged signature is tagged with the backup's provider.
func TestFallbackAnswerIsStampedWithTheBackup(t *testing.T) {
	primary := named{wefttest.Script(wefttest.Fail(errors.New("503 overloaded"))), core.ModelInfo{Provider: "openai", Name: "gpt-x"}}
	backup := named{wefttest.Script(wefttest.Raw(core.ModelReasoningDelta{Text: "hm", Signature: "sig-b"}, core.ModelTextDelta{Text: "hi"},
		core.ModelFinish{Reason: core.StopEndTurn})), core.ModelInfo{Provider: "anthropic", Name: "claude-y"}}
	r := newRig(t, core.New(primary, core.WrapModel(mw.Fallback(backup))))
	r.send("m1", core.User("hello"))
	r.wake()

	models := r.modelResults()
	var h journal.ModelResultHead
	if err := json.Unmarshal(models[0].Head, &h); err != nil || h.Provider != "anthropic" || h.Model != "claude-y" {
		t.Fatalf("head %s %v", models[0].Head, err)
	}
	if s := string(models[0].Payload.Inline); !strings.Contains(s, `"signature":"sig-b","provider":"anthropic"`) {
		t.Fatalf("payload %s", s)
	}
}

// verdict is the structured output of the Output test.
type verdict struct {
	Approved bool   `json:"approved"`
	Reason   string `json:"reason"`
}

// With core.Output[T] the submit_output call is the turn's answer.
// An invalid submission is an error result the model repairs; a valid one
// is recorded once (intent and result) and ends the turn — the model is
// not asked again — and the host reads the typed output from the session
// as core reads it from a run.
func TestOutputSubmissionEndsTheTurn(t *testing.T) {
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "submit_output", Args: `{"approved":"yes"}`}),
		wefttest.ToolCalls(wefttest.Call{Name: "submit_output", Args: `{"approved":true,"reason":"fine"}`}),
		wefttest.Say("never asked"),
	)
	r := newRig(t, core.New(model, core.Output[verdict]()))
	r.send("m1", core.User("review"))
	r.wake()

	s := r.fold()
	if tu := s.Turn(); !tu.Ended || tu.Reason != "" || len(tu.Models) != 2 {
		t.Fatalf("turn %+v", tu)
	}
	if n := len(model.Requests()); n != 2 {
		t.Fatalf("%d model requests, want 2: a valid submission ends the turn", n)
	}
	results := toolResults(engine.Transcript(s))
	if len(results) != 2 || !results[0].IsError || results[1].IsError || results[1].Content != "recorded" {
		t.Fatalf("results %+v", results)
	}
	if n := len(r.records(journal.KindTool)); n != 4 {
		t.Fatalf("%d tool records, want an intent and a result per submission", n)
	}
	v, err := core.OutputFromTranscript[verdict](engine.Transcript(s))
	if err != nil || v != (verdict{Approved: true, Reason: "fine"}) {
		t.Fatalf("output %+v %v", v, err)
	}
}

// An agent whose model reports core.ErrContextOverflow reaches the
// engine's overflow re-run through the bridge: the session compacts
// (reason overflow) with a Summarizer over a core model, the step is
// asked again once, and the turn ends with the second answer.
func TestOverflowCompactsAndReRuns(t *testing.T) {
	model := wefttest.Script(wefttest.Say("first"), wefttest.Fail(fmt.Errorf("adapter: %w", core.ErrContextOverflow)), wefttest.Say("fits now"))
	r := newRig(t, core.New(model))
	cfg := &engine.CompactConfig{KeepRecent: 1, Summarizers: []engine.CompactSummarizer{corebridge.Summarizer{Model: wefttest.Script(wefttest.Say("SUMMARY"))}}}
	for _, m := range []string{"m1", "m2"} {
		r.send(m, core.User("hi "+m))
		w := r.worker()
		w.Compact = cfg
		if err := w.Wake(ctx, r.k); err != nil {
			t.Fatal(err)
		}
	}
	s := r.fold()
	tu := s.Turn()
	if !tu.Ended || tu.Reason != "" || len(tu.Models) != 1 || tu.Models[0].Response.Message.Text() != "fits now" || len(r.records(journal.KindCompaction)) != 1 {
		t.Fatalf("turn %+v, compactions %d", tu, len(r.records(journal.KindCompaction)))
	}
	if got := engine.Transcript(s)[0].Text(); !strings.Contains(got, "SUMMARY") {
		t.Fatalf("context starts %q", got)
	}
}

// A WrapTools layer's ErrApprovalRequired is an ordinary failure: the
// call's `error` result reading its text, no wait.
func TestMiddlewareApprovalRequiredIsAnError(t *testing.T) {
	ran := 0
	pay := core.Tool("pay", "Pays.", func(context.Context, struct{}) (string, error) { ran++; return "paid", nil }, core.NoApproval())
	gate := func(core.ToolCaller) core.ToolCaller {
		return func(context.Context, core.ToolCallPart) (string, error) {
			return "", fmt.Errorf("%w: a person must look", core.ErrApprovalRequired)
		}
	}
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay"}), wefttest.Say("done"))
	r := newRig(t, core.New(model, pay, core.WrapTools(gate)))
	r.send("m1", core.User("pay it"))
	r.wake()
	s := r.fold()
	want := []core.ToolResultPart{{CallID: "call_1", Name: "pay", Content: "weft: tool call requires approval: a person must look", IsError: true}}
	if ran != 0 || !s.Turn().Ended || !reflect.DeepEqual(toolResults(engine.Transcript(s)), want) {
		t.Fatalf("ran %d, turn %+v, results %+v", ran, s.Turn(), toolResults(engine.Transcript(s)))
	}
}

// A tool's core.ApprovalRule is the engine tool's Rule: its verdict
// decides the call before any wait opens (AutoApprove runs it Approved,
// AutoDeny refuses it with "DENIED: <reason>"), and AskApprover leaves
// it waiting for a person. RequireApproval has no rule: it always waits.
func TestApprovalRuleBridged(t *testing.T) {
	for _, c := range []struct {
		name string
		opt  core.ToolOption
		want string // the result; "": the call waits
	}{
		{"approve", core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoApprove() }), "paid"},
		{"deny", core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoDeny("over the limit") }), "DENIED: over the limit"},
		{"ask", core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AskApprover() }), ""},
		{"RequireApproval", core.RequireApproval(), ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			var runs []core.Call
			pay := core.Tool("pay", "Pays.", func(ctx context.Context, _ struct{}) (string, error) {
				cl, _ := core.CallFromContext(ctx)
				runs = append(runs, cl)
				return "paid", nil
			}, core.NoApproval()).With(c.opt)
			model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay"}), wefttest.Say("done"))
			r := newRig(t, core.New(model, pay))
			r.send("m1", core.User("pay it"))
			r.wake()
			s := r.fold()
			open := false
			for _, ts := range s.Steps {
				open = open || ts.Open()
			}
			if c.want == "" {
				if !open || len(runs) != 0 {
					t.Fatalf("open %v, ran %d", open, len(runs))
				}
				return
			}
			res := toolResults(engine.Transcript(s))
			if open || len(res) != 1 || res[0].Content != c.want || c.want == "paid" && (len(runs) != 1 || !runs[0].Approved) {
				t.Fatalf("open %v, results %+v, runs %+v", open, res, runs)
			}
		})
	}
}

// The bridge reports the agent's model, which the worker resolves the
// compaction window for.
func TestModelInfo(t *testing.T) {
	m := corebridge.Model{Agent: core.New(wefttest.Script())}
	if got := m.Info(); got != (core.ModelInfo{Provider: "wefttest", Name: "script"}) {
		t.Fatalf("Info %+v", got)
	}
}

// The agent's StopWhen is asked once the step's calls have their
// results; a met condition ends the turn answered (reason ""), and a
// condition that panics ends it EndModelError naming the panic, the
// worker's process unharmed.
func TestStopWhenUnderTheEngine(t *testing.T) {
	submit := core.Tool("submit", "", func(context.Context, struct{}) (string, error) { return "done", nil }, core.NoApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "submit"}), wefttest.Say("never asked"))
	r := newRig(t, core.New(model, submit, core.StopWhen(core.HasToolCall("submit"))))
	r.send("m1", core.User("go"))
	r.wake()
	s := r.fold()
	if tu := s.Turn(); !tu.Ended || tu.Reason != "" || len(tu.Models) != 1 || len(model.Requests()) != 1 {
		t.Fatalf("turn %+v, %d requests", tu, len(model.Requests()))
	}

	boom := core.StopFunc(func([]core.StepRecord) bool { panic("boom") })
	model2 := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "submit"}), wefttest.Say("never asked"))
	r2 := newRig(t, core.New(model2, submit, core.StopWhen(boom)))
	r2.send("m1", core.User("go"))
	r2.wake()
	s2 := r2.fold()
	tu := s2.Turn()
	if !tu.Ended || tu.Reason != engine.EndModelError || !strings.Contains(string(tu.EndPayload), "boom") || len(model2.Requests()) != 1 {
		t.Fatalf("turn %+v payload %s", tu, tu.EndPayload)
	}
}

// An Idempotent call may run again on recovery, so its handler
// starts no effect: an inner call it makes with CallTool to a tool that
// is not Idempotent is refused (an error wrapping core.ErrNotDispatched
// to the handler) and never runs. An inner Idempotent call runs, and a
// call that is not Idempotent may dispatch any inner call.
func TestSafeHandlerDispatchesNoEffect(t *testing.T) {
	var a *core.Agent
	var sent, read atomic.Int32
	var refusal error
	send := core.Tool("send", "", func(context.Context, struct{}) (string, error) {
		sent.Add(1)
		return "sent", nil
	}, core.NoApproval())
	peek := core.Tool("peek", "", func(context.Context, struct{}) (string, error) {
		read.Add(1)
		return "peeked", nil
	}, core.Idempotent(), core.NoApproval())
	lookup := core.Tool("lookup", "", func(ctx context.Context, _ struct{}) (string, error) {
		if _, err := seam.CallTool(ctx, a, core.ToolCallPart{ID: "in1", Name: "peek", Args: json.RawMessage(`{}`)}); err != nil {
			return "", err
		}
		_, refusal = seam.CallTool(ctx, a, core.ToolCallPart{ID: "in2", Name: "send", Args: json.RawMessage(`{}`)})
		return "looked", nil
	}, core.Idempotent(), core.NoApproval())
	act := core.Tool("act", "", func(ctx context.Context, _ struct{}) (string, error) {
		return seam.CallTool(ctx, a, core.ToolCallPart{ID: "in3", Name: "send", Args: json.RawMessage(`{}`)})
	}, core.NoApproval())
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "lookup"}),
		wefttest.ToolCalls(wefttest.Call{Name: "act"}),
		wefttest.Say("done"),
	)
	a = core.New(model, send, peek, lookup, act)
	r := newRig(t, a)
	r.send("m1", core.User("go"))
	r.wake()
	if !errors.Is(refusal, core.ErrNotDispatched) {
		t.Fatalf("inner call from an Idempotent handler: %v, want core.ErrNotDispatched", refusal)
	}
	if read.Load() != 1 || sent.Load() != 1 {
		t.Fatalf("peek ran %d, send ran %d: want the Safe inner call and the Never outer's inner call only", read.Load(), sent.Load())
	}
}

// A WrapTools middleware's CallTool, made before the call it wraps has
// passed the engine's gate, is dispatched from a call that has started
// no effect: the gate refuses an inner call to a tool that is not
// Idempotent (an error wrapping core.ErrNotDispatched to the
// middleware), and the inner handler never runs; the outer call goes on.
func TestMiddlewareInnerCallIsRefusedByTheGate(t *testing.T) {
	var a *core.Agent
	var sent, acted atomic.Int32
	var refusal error
	send := core.Tool("send", "", func(context.Context, struct{}) (string, error) {
		sent.Add(1)
		return "sent", nil
	}, core.NoApproval())
	act := core.Tool("act", "", func(context.Context, struct{}) (string, error) {
		acted.Add(1)
		return "acted", nil
	}, core.NoApproval())
	mw := func(next core.ToolCaller) core.ToolCaller {
		return func(ctx context.Context, call core.ToolCallPart) (string, error) {
			if call.Name == "act" {
				_, refusal = seam.CallTool(ctx, a, core.ToolCallPart{ID: "in1", Name: "send", Args: json.RawMessage(`{}`)})
			}
			return next(ctx, call)
		}
	}
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "act"}),
		wefttest.Say("done"),
	)
	a = core.New(model, send, act, core.WrapTools(mw))
	r := newRig(t, a)
	r.send("m1", core.User("go"))
	r.wake()
	if !errors.Is(refusal, core.ErrNotDispatched) {
		t.Fatalf("inner call from a middleware: %v, want core.ErrNotDispatched", refusal)
	}
	if sent.Load() != 0 || acted.Load() != 1 {
		t.Fatalf("send ran %d, act ran %d: want the refused inner call never run, the outer call run", sent.Load(), acted.Load())
	}
}

// The agent's default tool timeout (core.Timeout on core.New)
// bounds an engine-served call to a tool without its own: the engine
// enforces the call's deadline (core leaves it to the caller), so the
// bridge hands it seam.CallTimeout, which the push budget judges
// too. A tool's own Timeout wins over the default.
func TestAgentDefaultToolTimeoutBoundsAServedCall(t *testing.T) {
	hang := core.Tool("hang", "Hangs.", func(ctx context.Context, _ slowIn) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}, core.NoApproval())
	own := core.Tool("own", "Own.", func(context.Context, struct{}) (string, error) { return "ok", nil },
		core.Timeout(time.Second), core.NoApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "hang"}), wefttest.Say("done"))
	agent := core.New(model, hang, own, core.Timeout(50*time.Millisecond))

	_, tools := bridge(t, agent)
	got := map[string]time.Duration{}
	for _, tl := range tools {
		got[tl.Name] = tl.Timeout
	}
	if got["hang"] != 50*time.Millisecond || got["own"] != time.Second {
		t.Fatalf("engine tool timeouts %v; want the agent default for hang, the tool's own for own", got)
	}

	r := newRig(t, agent)
	r.send("m1", core.User("go"))
	start := time.Now()
	r.wake()
	if d := time.Since(start); d > 30*time.Second {
		t.Fatalf("wake took %v: the agent default did not bound the call", d)
	}
	want := []core.ToolResultPart{{CallID: "call_1", Name: "hang",
		Content: `OUTCOME_UNKNOWN: tool "hang" did not answer within 50ms; ` + engine.UnknownText, IsError: true}}
	if res := toolResults(engine.Transcript(r.fold())); !reflect.DeepEqual(res, want) {
		t.Fatalf("results\n got %+v\nwant %+v", res, want)
	}
}

// TestParkSourceMatchesCore: a wait's stored source (journal's
// WaitHead.Source) is journal's own literal; it must keep equal to
// core's park source vocabulary (seam.PendingSource), so a call's
// park source reads the same from a run and from a wait.
func TestParkSourceMatchesCore(t *testing.T) {
	for _, c := range []struct{ journal, literal, core string }{
		{journal.ParkApproval, "approval", string(seam.PendingApproval)},
		{journal.ParkSource, "park_source", string(seam.PendingParkSource)},
		{journal.ParkMiddleware, "middleware", string(seam.PendingMiddleware)},
	} {
		if c.journal != c.literal || c.journal != c.core {
			t.Errorf("park source %q: literal %q, core %q", c.journal, c.literal, c.core)
		}
	}
}

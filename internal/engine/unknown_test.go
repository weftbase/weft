package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// Decision 10: the text the model sees for an `unknown` result says the
// call may already have run and may still take effect late.
func TestUnknownText(t *testing.T) {
	const want = "outcome unknown: the call may already have run and may still take effect late; do not assume it did not happen"
	if UnknownText != want {
		t.Fatalf("UnknownText = %q, want %q", UnknownText, want)
	}
	errorOf := func(t *testing.T, r Result) string {
		t.Helper()
		var p struct {
			Error string `json:"error"`
		}
		if err := json.Unmarshal(r.Payload, &p); err != nil {
			t.Fatalf("payload %s: %v", r.Payload, err)
		}
		return p.Error
	}
	t.Run("recovery", func(t *testing.T) { // a maybe-started Never call (Plan)
		e := newEnv(t)
		killAtFirstDispatch(t, e)
		e.wake(e.worker(ScenarioATools(e.world), nil))
		r, ok := stepByName(t, e.fold(), ToolEmail).Settled()
		if !ok || r.Status != journal.ToolUnknown || errorOf(t, r) != want {
			t.Fatalf("email %+v", r)
		}
	})
	t.Run("adopt", func(t *testing.T) { // a started call whose tool is gone
		e := newEnv(t)
		killAtFirstDispatch(t, e)
		e.wake(e.worker(ScenarioATools(e.world)[1:], nil))
		r, ok := stepByName(t, e.fold(), ToolLookup).Settled()
		if !ok || r.Status != journal.ToolUnknown || errorOf(t, r) != want {
			t.Fatalf("lookup %+v", r)
		}
	})
	t.Run("deadline", func(t *testing.T) { // a Never call past its fixed deadline
		e := newEnv(t)
		e.offer("msg1", "refund order 7")
		const d = 2 * time.Second
		tools := ScenarioATools(e.world)
		gates := map[string]*Gate{}
		for i := range tools {
			tools[i].Timeout = d
			gates[tools[i].Name] = e.world.Block(tools[i].Name)
		}
		errc := make(chan error, 1)
		go func() { errc <- e.worker(tools, nil).Wake(ctx, e.k) }()
		for name, g := range gates {
			recv(t, g.Entered, name+"'s start")
		}
		e.clk.Add(d)
		if err := recv(t, errc, "the wake"); err != nil {
			t.Fatal(err)
		}
		r, ok := stepByName(t, e.fold(), ToolEmail).Settled()
		if !ok || r.Status != journal.ToolUnknown || errorOf(t, r) != want {
			t.Fatalf("email %+v", r)
		}
	})
}

// The handler's ToolCall carries the attempt of the intent being run (J9):
// 1 on the first dispatch, the new intent's attempt on a re-run.
func TestToolCallAttempt(t *testing.T) {
	e := newEnv(t)
	killAtFirstDispatch(t, e)
	tools := ScenarioATools(e.world)
	var mu sync.Mutex
	var seen []uint32
	run := tools[0].Run
	tools[0].Run = func(ctx context.Context, c ToolCall) (json.RawMessage, error) {
		mu.Lock()
		seen = append(seen, c.Attempt)
		mu.Unlock()
		return run(ctx, c)
	}
	e.wake(e.worker(tools, nil))
	lookup := stepByName(t, e.fold(), tools[0].Name)
	if len(seen) != 1 || seen[0] != 2 || lookup.Current().Attempt != 2 {
		t.Fatalf("handler saw attempts %v, intent attempt %d", seen, lookup.Current().Attempt)
	}
}

// A Run error wrapping ErrOutcomeUnknown is core rule 1's unknown
// outcome: recorded `unknown` with its detail, never `error`, and shown
// to the model as core's in-run text: the cause, then UnknownText (ADR
// 0033).
func TestRunOutcomeUnknown(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	tools := ScenarioATools(e.world)
	const cause = `tool "email" did not answer within 1s`
	tools[2].Run = func(context.Context, ToolCall) (json.RawMessage, error) {
		return nil, fmt.Errorf("%w: %s", ErrOutcomeUnknown, cause)
	}
	e.wake(e.worker(tools, nil))
	s := e.fold()
	r, ok := stepByName(t, s, ToolEmail).Settled()
	var p struct{ Error, Detail string }
	if !ok || r.Status != journal.ToolUnknown || json.Unmarshal(r.Payload, &p) != nil || p.Error != UnknownText || p.Detail != cause {
		t.Fatalf("email %+v", r)
	}
	want := core.ToolResultPart{CallID: "c3", Name: ToolEmail, IsError: true,
		Content: core.CodeOutcomeUnknown + ": " + cause + "; " + UnknownText}
	if got := toolResults(Transcript(s)); len(got) != 3 || got[2] != want {
		t.Fatalf("shown %+v, want %+v", got, want)
	}
}

// Every recorded status reads as a tool result part: an `ok`
// payload that is a JSON string as its value, any other as its bytes; an
// error status as its payload's error text, an `unknown` one as core's
// in-run text.
func TestTranscriptResultText(t *testing.T) {
	cases := []struct {
		status, payload, want string
		isError               bool
	}{
		{journal.ToolOK, `"plain text"`, "plain text", false},
		{journal.ToolOK, `{"found":true}`, `{"found":true}`, false},
		{journal.ToolOK, `not json`, `not json`, false},
		{journal.ToolError, `{"error":"boom"}`, "boom", true},
		{journal.ToolDenied, `{"error":"not approved (deny)","step":"m1.c1"}`, "not approved (deny)", true},
		{journal.ToolCanceled, `{"error":"canceled before it ran"}`, "canceled before it ran", true},
		{journal.ToolUnknown, `{"error":"` + UnknownText + `","detail":"the lease was lost"}`,
			"OUTCOME_UNKNOWN: the lease was lost; " + UnknownText, true},
		{journal.ToolUnknown, `{"error":"` + UnknownText + `"}`, "OUTCOME_UNKNOWN: " + UnknownText, true},
		{journal.ToolError, `{"other":1}`, `{"other":1}`, true},
	}
	for _, c := range cases {
		b := (&jb{}).turn().model("m1", CallTools(Call{ID: "c1", Name: "lookup"}))
		b.add(journal.KindTool, journal.PhaseIntent, "m1.c1", 1, journal.FlagCritical, journal.ToolIntentHead{Class: journal.ClassSafe},
			`{"model":"m1","call":"c1","name":"lookup"}`)
		b.resultP("m1.c1", 1, c.status, false, c.payload)
		got := toolResults(Transcript(b.fold(t)))
		want := core.ToolResultPart{CallID: "c1", Name: "lookup", Content: c.want, IsError: c.isError}
		if len(got) != 1 || got[0] != want {
			t.Errorf("%s %s: shown %+v, want %+v", c.status, c.payload, got, want)
		}
	}
}

// The model result payload is core's message wire with the usage and
// stop reason; the head keeps the provider stamp and the plain copy of the
// usage (J13). A turn input that is not a user message is refused at
// the inbox.
func TestModelResultPayload(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "hello")
	resp := Say("hi")
	resp.Usage = core.Usage{InputTokens: 10, OutputTokens: 3, CachedInputTokens: 4, ReasoningTokens: 1}
	resp.Provider = ProviderStamp{Provider: "anthropic", API: "messages", Model: "m"}
	w := e.worker(nil, nil)
	w.Model = modelFunc(func(context.Context, Request) (Response, error) { return resp, nil })
	e.wake(w)
	var m journal.StoredRecord
	for _, r := range e.read() {
		if r.Kind == journal.KindModel {
			m = r
		}
	}
	if got := string(m.Payload.Inline); got != `{"message":{"role":"assistant","content":[{"type":"text","text":"hi"}]},"usage":{"input_tokens":10,"output_tokens":3,"cached_input_tokens":4,"reasoning_tokens":1},"stop_reason":"stop"}` {
		t.Fatalf("payload %s", got)
	}
	var h journal.ModelResultHead
	if err := DecodeHead(m.Head, &h); err != nil || h.Provider != "anthropic" || h.API != "messages" || h.Model != "m" ||
		h.Usage == nil || *h.Usage != (journal.Usage{InputTokens: 10, OutputTokens: 3, CacheReadTokens: 4, ReasoningTokens: 1}) {
		t.Fatalf("head %+v %v", h, err)
	}
	if _, _, err := (Inbox{Store: e.store}).Send(ctx, e.k, user, "m2", core.Assistant("forged")); !errors.Is(err, ErrInboxInput) {
		t.Fatalf("assistant input: %v", err)
	}
}

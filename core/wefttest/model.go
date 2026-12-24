// Package wefttest provides a scriptable core.Model, in the spirit of
// httptest: write the agent's dialogue as a sequence of scripted model
// steps and test agents offline, deterministically, with no network.
package wefttest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"slices"
	"sync"

	"github.com/weftbase/weft/core"
)

// ErrScriptExhausted is the stream error a Model yields when the agent
// makes more model calls than the script provides — almost always a test
// bug worth failing loudly.
var ErrScriptExhausted = errors.New("wefttest: model script exhausted (agent made more model calls than the script provides)")

// Step is the script for one model call, built by Say, ToolCalls,
// Truncated, Fail, Hang, Raw, or Respond.
type Step struct {
	events []core.ModelEvent
	err    error
	hang   bool               // the call blocks until its context ends (Hang)
	fn     func(Request) Step // the step is computed from the request (Respond)
}

// Respond scripts a step computed from the request the model received,
// for a reply that depends on it: a call naming an id only an earlier
// tool result carried (a subagent's "<subagent>_result" with the child's
// id), an answer that echoes the prompt. fn runs when the model is
// called, with the request as Requests records it, and returns the step
// to play (Say, ToolCalls, Fail, …).
func Respond(fn func(Request) Step) Step { return Step{fn: fn} }

// Say scripts a completed assistant reply: one text delta, then a normal
// stop. Usage is fixed at 10 input / 5 output tokens per scripted step, so
// usage accounting is assertable.
func Say(text string) Step {
	return Step{events: []core.ModelEvent{
		core.ModelTextDelta{Text: text},
		core.ModelFinish{Reason: core.StopEndTurn, Usage: core.Usage{InputTokens: 10, OutputTokens: 5}},
	}}
}

// Think prefixes then with a scripted reasoning delta: Think("plan",
// ToolCalls(...)) is a step that reasons and then requests tools. The
// reasoning carries no signature; signed blocks are scripted with raw
// model events.
func Think(text string, then Step) Step {
	if fn := then.fn; fn != nil {
		return Respond(func(r Request) Step { return Think(text, fn(r)) })
	}
	then.events = append([]core.ModelEvent{core.ModelReasoningDelta{Text: text}}, then.events...)
	return then
}

// Call describes one scripted tool invocation.
type Call struct {
	Name string
	Args string // raw JSON; "{}" when empty
	ID   string // optional; "call_N" within the step when empty
}

// ToolCalls scripts a step that requests tool calls. Call IDs are assigned
// "call_1", "call_2", ... within the step unless set explicitly.
func ToolCalls(calls ...Call) Step {
	step := Step{}
	for i, c := range calls {
		args := c.Args
		if args == "" {
			args = "{}"
		}
		id := c.ID
		if id == "" {
			id = fmt.Sprintf("call_%d", i+1)
		}
		step.events = append(step.events, core.ModelToolCall{ID: id, Name: c.Name, Args: json.RawMessage(args)})
	}
	step.events = append(step.events, core.ModelFinish{
		Reason: core.StopToolCalls,
		Usage:  core.Usage{InputTokens: 10, OutputTokens: 5},
	})
	return step
}

// Truncated scripts a step that hit the output-token limit: the text so
// far, then a max_tokens finish. The run records it on
// RunResult.StopReason (and the StepRecord) rather than failing;
// truncated tool-call arguments decode as error results the model
// recovers from.
func Truncated(text string) Step {
	return Step{events: []core.ModelEvent{
		core.ModelTextDelta{Text: text},
		core.ModelFinish{Reason: core.StopMaxTokens, Usage: core.Usage{InputTokens: 10, OutputTokens: 5}},
	}}
}

// Fail scripts a model failure: the stream errors immediately with err.
func Fail(err error) Step { return Step{err: err} }

// Hang scripts a model call that never answers: the stream yields
// nothing until its context ends, then yields the context's error. It is
// the step a test of a model timeout (thread.ModelTimeout, a Timeout on
// the call's context) needs: the deadline, not the model, ends the call.
func Hang() Step { return Step{hang: true} }

// Args marshals v as the JSON arguments of a scripted Call:
//
//	wefttest.Call{Name: "lookup", Args: wefttest.Args(lookupIn{Order: 42})}
//
// A value that cannot be marshalled is a test-construction bug and
// panics at the call site naming the type.
func Args(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("wefttest.Args(%T): %v", v, err))
	}
	return string(b)
}

// Raw scripts a step that plays exactly the events given, appending
// nothing — the way to script a signed reasoning block, a
// ModelToolCallDelta progress sequence, or a stream that violates the
// Model contract (no ModelFinish, two of them, an event after the
// finish) so a test can pin how the loop reports ErrModelContract.
// Raw still honours ctx like every scripted step: it is malformed by
// content, never by ignoring cancellation.
func Raw(events ...core.ModelEvent) Step {
	return Step{events: append([]core.ModelEvent(nil), events...)}
}

// SayThenFail scripts a mid-stream failure: one text delta, then the
// stream errors with err. The loop discards the partial step and
// reports err; mw.Retry sees a failure after output.
func SayThenFail(text string, err error) Step {
	return Step{events: []core.ModelEvent{core.ModelTextDelta{Text: text}}, err: err}
}

// WithUsage returns the step with its ModelFinish.Usage replaced by u.
// A step without a finish (Fail, a Raw stream without one) is returned
// unchanged.
func (s Step) WithUsage(u core.Usage) Step {
	if fn := s.fn; fn != nil {
		return Respond(func(r Request) Step { return fn(r).WithUsage(u) })
	}
	out := Step{err: s.err, hang: s.hang, events: append([]core.ModelEvent(nil), s.events...)}
	for i, ev := range out.events {
		if f, ok := ev.(core.ModelFinish); ok {
			f.Usage = u
			out.events[i] = f
		}
	}
	return out
}

// Model is a scripted core.Model. It plays one Step per Stream call, in
// order, and records every ModelRequest it received for assertions.
type Model struct {
	mu       sync.Mutex
	steps    []Step
	pos      int
	requests []core.ModelRequest
}

// Script returns a Model that plays the steps in order, one per model
// call.
func Script(steps ...Step) *Model { return &Model{steps: steps} }

// Info identifies the scripted model, so RunStart.Model and manifests
// carry a non-zero value in tests.
func (*Model) Info() core.ModelInfo {
	return core.ModelInfo{Provider: "wefttest", Name: "script"}
}

// Stream implements core.Model.
func (m *Model) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	// The request is recorded even when the script is exhausted: it is
	// a real request the agent made, and attempt-counting tests under
	// Retry/Fallback must not under-count silently (ErrScriptExhausted
	// on the run error says which entry it was).
	m.mu.Lock()
	var step Step
	exhausted := m.pos >= len(m.steps)
	if !exhausted {
		step = m.steps[m.pos]
		m.pos++
	}
	m.requests = append(m.requests, cloneRequest(req))
	m.mu.Unlock()
	// A computed step runs outside the lock: fn may read Requests.
	for step.fn != nil {
		step = step.fn(Request{ModelRequest: cloneRequest(req)})
	}

	return func(yield func(core.ModelEvent, error) bool) {
		// The Model contract, checked before anything scripted: when
		// ctx is done the stream yields ctx.Err() — the same rule the
		// adapters enforce, so middleware written against the
		// documented contract sees the same error from the double.
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}
		if exhausted {
			yield(nil, ErrScriptExhausted)
			return
		}
		for _, ev := range step.events {
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return
			}
			if !yield(ev, nil) {
				return
			}
		}
		if step.hang { // after its events: Think before Hang
			<-ctx.Done()
			yield(nil, ctx.Err())
			return
		}
		// A step's error follows its events (SayThenFail) or stands
		// alone (Fail, whose event list is empty).
		if step.err != nil {
			yield(nil, step.err)
		}
	}
}

// Requests returns every ModelRequest the agent sent, in order —
// including a call that exhausted the script (identify it by the
// ErrScriptExhausted run error) — so assert on system prompts,
// transcript shape, the tool catalog the model saw, and attempt counts
// under Retry/Fallback alike.
func (m *Model) Requests() []core.ModelRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]core.ModelRequest, len(m.requests))
	copy(out, m.requests)
	return out
}

// Request is one recorded ModelRequest with matchers for the assertions
// agent tests make most; every field of the request stays reachable
// through the embedded value.
type Request struct{ core.ModelRequest }

// HasTool reports whether the request advertised a tool named name.
func (r Request) HasTool(name string) bool {
	for _, td := range r.Tools {
		if td.Name == name {
			return true
		}
	}
	return false
}

// ToolNames returns the advertised tool names, sorted.
func (r Request) ToolNames() []string { return toolNames(r.Tools) }

// LastText returns the text of the last text part of the request's last
// message — the user's prompt on the first call, a user follow-up
// later — and "" when the last message has no text part (a tool message
// after a tool step).
func (r Request) LastText() string {
	if len(r.Messages) == 0 {
		return ""
	}
	var text string
	for _, p := range r.Messages[len(r.Messages)-1].Content {
		if t, ok := p.(core.TextPart); ok {
			text = t.Text
		}
	}
	return text
}

// LastRequest returns the most recent request the agent sent, or the
// zero Request when none was sent yet — whose matchers report false and
// empty, so a test that needs a request asserts len(Requests()) > 0
// first.
func (m *Model) LastRequest() Request {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.requests) == 0 {
		return Request{}
	}
	return Request{ModelRequest: m.requests[len(m.requests)-1]}
}

func cloneRequest(req core.ModelRequest) core.ModelRequest {
	req.Messages = append([]core.Message(nil), req.Messages...)
	req.Tools = append([]*core.ToolDef(nil), req.Tools...)
	return req
}

// toolNames lists a request's advertised tool names, sorted — the tool
// catalogue by name only, the form the replay key and the Request
// matcher share.
func toolNames(tools []*core.ToolDef) []string {
	out := make([]string, len(tools))
	for i, td := range tools {
		out[i] = td.Name
	}
	slices.Sort(out)
	return out
}

package google

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"strings"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/internal/adapterkit"
	"google.golang.org/genai"
)

// Stream implements core.Model over the SDK's streamGenerateContent.
// Gemini yields function calls whole; text and thought parts stream as
// they arrive. Calls are emitted before ModelFinish in arrival order;
// ids come from the API when populated and are synthesised (call_<i>)
// per step otherwise.
func (m *model) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(yield func(core.ModelEvent, error) bool) {
		// The kill switch guards self-built client egress; a client the
		// caller injected is a test double by construction (ADR 0013's
		// kill-switch clause).
		if !m.injected && !seam.ModelRequestsAllowed() {
			yield(nil, core.ErrModelRequestsDenied)
			return
		}
		if err := m.initClient(ctx); err != nil {
			yield(nil, fmt.Errorf("google: init client: %w", err))
			return
		}
		contents, cfg, err := m.contents(req)
		if err != nil {
			yield(nil, err)
			return
		}

		reader := newStreamReader(ctx, m.idle)
		defer reader.cancel()
		reader.start(func() iter.Seq2[*genai.GenerateContentResponse, error] {
			return m.client.Models.GenerateContentStream(reader.sctx, m.name, contents, cfg)
		})
		defer reader.wait()

		var (
			calls  []core.ModelToolCall
			usage  core.Usage
			finish genai.FinishReason
			// blocked is the prompt's block reason: Gemini answers a
			// blocked prompt with promptFeedback and no candidate.
			blocked genai.BlockedReason
		)
		for {
			resp, idleHit, ok := reader.next()
			if idleHit {
				yield(nil, fmt.Errorf("%w after %s", core.ErrStreamIdle, m.idle))
				return
			}
			if !ok {
				break
			}
			// Each event decodes into a fresh response value, so the
			// reader may advance while this one is processed.
			reader.release()
			if um := resp.UsageMetadata; um != nil {
				// Totals stay inclusive (thoughts folded into output,
				// tool-use prompt tokens into input: genai counts the
				// tokens billed for tool-use prompts outside
				// promptTokenCount, and dropping them undercounted
				// tool-heavy runs and skewed UsageLimit — review
				// 2026-09-24 §3); the splits report the cached prefix
				// and the thought tokens separately.
				// Gemini's implicit caching reports
				// cachedContentTokenCount with no request marker.
				usage = core.Usage{
					InputTokens:       int64(um.PromptTokenCount + um.ToolUsePromptTokenCount),
					OutputTokens:      int64(um.CandidatesTokenCount + um.ThoughtsTokenCount),
					CachedInputTokens: int64(um.CachedContentTokenCount),
					ReasoningTokens:   int64(um.ThoughtsTokenCount),
				}
			}
			if pf := resp.PromptFeedback; pf != nil && pf.BlockReason != "" {
				blocked = pf.BlockReason
			}
			for _, cand := range resp.Candidates {
				if cand.FinishReason != "" {
					finish = cand.FinishReason
				}
				if cand.Content == nil {
					continue
				}
				for _, part := range cand.Content.Parts {
					if part == nil {
						continue
					}
					// A thought signature may ride on any part. On a
					// functionCall it belongs to that call and returns to
					// the same part, so it rides the ModelToolCall; on a
					// thought or text part it is surfaced as a reasoning
					// delta after the part's text (the signature closes
					// the core's reasoning block, so text-then-signature
					// pairs them).
					switch {
					case part.FunctionCall != nil:
						args, err := json.Marshal(part.FunctionCall.Args)
						if err != nil {
							args = []byte("{}")
						}
						if string(args) == "null" {
							args = []byte("{}")
						}
						calls = append(calls, core.ModelToolCall{
							ID:        part.FunctionCall.ID,
							Name:      part.FunctionCall.Name,
							Args:      args,
							Signature: encodeSignature(part.ThoughtSignature),
							Provider:  provider,
						})
					case part.Thought:
						if part.Text != "" && !yield(core.ModelReasoningDelta{Text: part.Text}, nil) {
							return
						}
						if len(part.ThoughtSignature) > 0 &&
							!yield(core.ModelReasoningDelta{Signature: encodeSignature(part.ThoughtSignature), Provider: provider}, nil) {
							return
						}
					case part.Text != "":
						if !yield(core.ModelTextDelta{Text: part.Text}, nil) {
							return
						}
						if len(part.ThoughtSignature) > 0 &&
							!yield(core.ModelReasoningDelta{Signature: encodeSignature(part.ThoughtSignature), Provider: provider}, nil) {
							return
						}
					case len(part.ThoughtSignature) > 0:
						// A signature riding a non-thought part with empty
						// text: the text is nothing but the signature must
						// still stream back — Gemini validates its return
						// on the next request, so losing it fails the call.
						if !yield(core.ModelReasoningDelta{Signature: encodeSignature(part.ThoughtSignature), Provider: provider}, nil) {
							return
						}
					}
				}
			}
		}
		reader.wait()
		if err := reader.err(); err != nil {
			if reader.cut {
				err = fmt.Errorf("google: the stream was cut, or a page came in its place: %w: %w", io.ErrUnexpectedEOF, err)
			}
			yield(nil, adapterkit.TerminalErr(ctx, err))
			return
		}
		// A canceled caller must never see a fabricated finish: the
		// reader goroutine can exit its handshake on cancellation
		// without the SDK's iterator yielding an error, leaving
		// streamErr nil — so the contract's (nil, ctx.Err()) is
		// enforced here, not left to the iterator's error state alone.
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}
		// Gemini names a finish reason on the last chunk of every answer,
		// or a block reason for a prompt it refused. A stream with
		// neither was cut, however much of the answer had arrived
		// (truncation is never silent, rule 8), and an empty 200 body is
		// the same failure.
		if finish == "" && blocked == "" {
			yield(nil, fmt.Errorf("google: the stream ended before a finish reason: %w", io.ErrUnexpectedEOF))
			return
		}
		reason, raw, discard := mapFinish(finish, len(calls) > 0)
		if finish == "" {
			// A blocked prompt has no candidate and so no finish
			// reason: without this it reads as an empty, successful
			// answer. The vendor's word rides Raw, as a refusal's does
			// on the anthropic adapter.
			raw = "blocked:" + string(blocked)
		}
		if discard {
			// The message was abandoned part-way: a call in it belongs
			// to an answer the model never finished (ADR 0002's rule
			// for cut messages). The text stays; the finish's Raw says
			// why it ends here.
			calls = nil
		}
		// Synthesised ids (call_<i>) must not collide with a
		// server-populated id of the same shape in the same step: a
		// repeated id fails the run with ErrModelContract — the failure
		// the synthesis exists to prevent.
		used := make(map[string]bool, len(calls))
		for _, c := range calls {
			if c.ID != "" {
				used[c.ID] = true
			}
		}
		for i, c := range calls {
			if c.ID == "" {
				c.ID = adapterkit.NextCallID(used, i)
			}
			if !yield(c, nil) {
				return
			}
		}
		yield(core.ModelFinish{Reason: reason, Usage: usage, Raw: raw}, nil)
	}
}

// streamReader drives the SDK's response iterator on a goroutine with
// an idle timeout; the design is shared with the other adapters (each
// adapter module carries its own copy over its own SDK types —
// adapters import only the root module).
type streamReader struct {
	sctx      context.Context
	cancel    context.CancelFunc
	ready     chan *genai.GenerateContentResponse
	ack       chan struct{}
	done      chan struct{}
	streamErr error
	cut       bool // streamErr is a cut stream's (cutShort)
	idle      time.Duration
	timer     *time.Timer // of next, used again for every gap
}

func newStreamReader(ctx context.Context, idle time.Duration) *streamReader {
	sctx, cancel := context.WithCancel(ctx)
	return &streamReader{
		sctx:   sctx,
		cancel: cancel,
		ready:  make(chan *genai.GenerateContentResponse),
		ack:    make(chan struct{}),
		done:   make(chan struct{}),
		idle:   idle,
	}
}

// start launches the reader goroutine over the (lazy) stream.
func (r *streamReader) start(stream func() iter.Seq2[*genai.GenerateContentResponse, error]) {
	go func() {
		defer close(r.done)
		defer close(r.ready) // the closed channel is how next() sees the end
		finished, page, rest := false, false, false
		for resp, err := range stream() {
			if r.streamErr != nil {
				// What follows an event that breaks off. The SDK gives an
				// empty response for that event itself, and the error of a
				// connection that broke. Anything else: the event had
				// arrived whole, malformed.
				if err == nil && (resp == nil || len(resp.Candidates) == 0 && resp.UsageMetadata == nil && resp.PromptFeedback == nil) {
					continue
				}
				if text, ok := badChunk(err); page && ok && !isJSON(text) && !strings.HasSuffix(strings.TrimRight(strings.TrimSuffix(text, ":"), " \t\r\n"), "}") {
					// The rest of the page; a malformed event's ends with a brace.
					r.cut, rest = true, true
					continue
				}
				r.cut = err != nil && !sdkParseErr(err)
				if _, ok := errors.AsType[genai.APIError](err); ok && page && (rest || !brokenOff(r.streamErr)) {
					r.cut = false // the provider's word on it
				}
				return
			}
			if err != nil {
				r.streamErr = err // written before close(done): safe after wait
				// Behind a finish reason the answer is paid for: no page
				// makes it one to ask again.
				page = !finished && cutByPage(err)
				if r.cut = page || cutShort(err); page || r.cut && brokenOff(err) {
					continue
				}
				return
			}
			for _, cand := range resp.Candidates {
				finished = finished || cand != nil && cand.FinishReason != ""
			}
			finished = finished || resp.PromptFeedback != nil && resp.PromptFeedback.BlockReason != ""
			select {
			case r.ready <- resp:
			case <-r.sctx.Done():
				return
			}
			select {
			case <-r.ack:
			case <-r.sctx.Done():
				return
			}
		}
	}()
}

// The SDK's texts for a part of the stream it cannot read: an event whose
// data is no JSON, and anything that is no "data:" event. It has no error
// types for them; TestCutStreamIsRetryable pins the texts.
const (
	sdkBadData  = "iterateResponseStream: error unmarshalling data "
	sdkBadChunk = "iterateResponseStream: invalid stream chunk: "
)

func sdkParseErr(err error) bool {
	return strings.HasPrefix(err.Error(), sdkBadData) || strings.HasPrefix(err.Error(), sdkBadChunk)
}

// badChunk is the text of a part of the stream that is no "data:" event.
func badChunk(err error) (text string, ok bool) {
	if err == nil {
		return "", false
	}
	return strings.CutPrefix(err.Error(), sdkBadChunk)
}

// isJSON reports whether chunk is whole JSON; the SDK adds the colon to a
// chunk without one.
func isJSON(chunk string) bool { return json.Valid([]byte(strings.TrimSuffix(chunk, ":"))) }

// cutByPage reports whether err is about an event that a proxy's page cut
// before the answer had finished.
func cutByPage(err error) bool {
	data, ok := strings.CutPrefix(err.Error(), sdkBadData+"data:")
	syntax, isSyntax := errors.AsType[*json.SyntaxError](err)
	return ok && isSyntax && adapterkit.CutByPage([]byte(strings.TrimSuffix(data, ". error: "+syntax.Error())))
}

// brokenOff reports whether err is about JSON that ends too early.
func brokenOff(err error) bool {
	if chunk, ok := badChunk(err); ok {
		err = json.Unmarshal([]byte(chunk), new(any))
	}
	syntax, ok := errors.AsType[*json.SyntaxError](err)
	return ok && syntax.Error() == "unexpected end of JSON input"
}

// cutShort reports whether err, the SDK's, is about a stream cut inside
// an event or about a page (a proxy's) in its place: JSON that breaks off,
// or text that is neither JSON nor an event-stream line. Whole JSON that is
// malformed or not an answer, and an error of the provider, are neither.
func cutShort(err error) bool {
	chunk, ok := badChunk(err)
	if !ok || brokenOff(err) {
		return brokenOff(err)
	}
	if isJSON(chunk) {
		return false
	}
	switch field, _, _ := strings.Cut(chunk, ":"); field {
	case "", "event", "id", "retry":
		return false
	}
	return !strings.HasPrefix(chunk, "{") && !strings.HasPrefix(chunk, "[")
}

func (r *streamReader) next() (resp *genai.GenerateContentResponse, idleHit, ok bool) {
	var timeout <-chan time.Time
	if r.idle > 0 {
		if r.timer == nil {
			r.timer = time.NewTimer(r.idle)
		} else {
			r.timer.Reset(r.idle)
		}
		// Stopped while the consumer works: only the wait counts.
		defer r.timer.Stop()
		timeout = r.timer.C
	}
	select {
	case resp, open := <-r.ready:
		return resp, false, open
	case <-r.sctx.Done():
		return nil, false, false
	case <-timeout:
		// A chunk landing in the same instant as the deadline must not
		// be reported idle: prefer data that is already waiting (the
		// closed ready channel ends the stream here, correctly).
		select {
		case resp, open := <-r.ready:
			return resp, false, open
		default:
			r.cancel()
			return nil, true, false
		}
	}
}

func (r *streamReader) release() {
	select {
	case r.ack <- struct{}{}:
	case <-r.sctx.Done():
	}
}

// err returns the stream's terminal error. Only after wait().
func (r *streamReader) err() error { return r.streamErr }

// wait lets the reader goroutine finish before its error is read;
// cancelling first is the universal unpark.
func (r *streamReader) wait() {
	r.cancel()
	<-r.done
}

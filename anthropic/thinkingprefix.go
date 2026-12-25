package anthropic

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/option"
	"github.com/anthropics/anthropic-sdk-go/packages/ssestream"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/adapterkit"
)

// Newer Claude models tie a thinking block to everything before it: the
// system prompt, the tools and the earlier messages. When one of them
// changed since (a deploy's new prompt or tool, a trimmed or edited
// history), the API refuses the request with a 400, and would refuse
// every later one of the conversation
// (platform.claude.com/docs/en/build-with-claude/preserved-thinking).

// thinkingMemory is what a Model has learned from such refusals: it
// keeps an open conversation from being refused first on every call. It
// lives in memory only; a new process learns again.
type thinkingMemory struct {
	mu sync.Mutex
	// drops: the server took the setting that drops changed blocks.
	// noSetting: it refused it, or never got it.
	drops, noSetting bool
	// unusable holds, by the hash of its signature, the last block of
	// each request that only passed without its thinking.
	unusable map[[sha256.Size]byte]struct{}
	warned   bool
}

// maxUnusable bounds the memory. Past it the Model forgets, and each
// conversation costs one more refusal.
const maxUnusable = 4096

func (t *thinkingMemory) setting() (drops, noSetting bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.drops, t.noSetting
}

func (t *thinkingMemory) learnSetting(taken bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if taken {
		t.drops = true
	} else {
		t.noSetting = true
	}
}

// forget remembers that the request's thinking, up to its last block, is
// of no more use.
func (t *thinkingMemory) forget(req core.ModelRequest) {
	for _, msg := range slices.Backward(req.Messages) {
		for _, p := range slices.Backward(msg.Content) {
			if key, ok := signatureKey(p); ok {
				t.mu.Lock()
				defer t.mu.Unlock()
				if t.unusable == nil || len(t.unusable) >= maxUnusable {
					t.unusable = map[[sha256.Size]byte]struct{}{}
				}
				t.unusable[key] = struct{}{}
				return
			}
		}
	}
}

// usable is req without the thinking known to be of no use. What came
// after it was made without it, so the API takes the rest as unbroken.
func (t *thinkingMemory) usable(req core.ModelRequest) core.ModelRequest {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.unusable) == 0 {
		return req
	}
	for i, msg := range slices.Backward(req.Messages) {
		for _, p := range msg.Content {
			if key, ok := signatureKey(p); ok {
				if _, bad := t.unusable[key]; bad {
					return withoutThinking(req, i+1)
				}
			}
		}
	}
	return req
}

// signatureKey is the hash of the signature the part goes back with.
func signatureKey(p core.Part) ([sha256.Size]byte, bool) {
	r, ok := p.(core.ReasoningPart)
	if !ok {
		return [sha256.Size]byte{}, false
	}
	sig := ownSignature(r.Signature, r.Provider)
	return sha256.Sum256([]byte(sig)), sig != ""
}

// warn logs once per Model that thinking is lost: the run goes on, but
// the change that caused it is the program's.
func (m *model) warn(ctx context.Context) {
	m.thinking.mu.Lock()
	first := !m.thinking.warned
	m.thinking.warned = true
	m.thinking.mu.Unlock()
	if first {
		slog.WarnContext(ctx, "weft anthropic: Claude refused the thinking of earlier turns, and the run goes on without it. "+
			"The system prompt, the tools or an earlier message changed since. Logged once per Model.", "model", m.name)
	}
}

// open sends the request. When the API refuses its thinking blocks as
// changed, open sends it again: first with the setting that makes the
// API drop only the blocks it cannot use, and, where that setting cannot
// be sent, without any thinking. What the refusals teach is kept
// (thinkingMemory), so a conversation is refused once, not on each call.
func (m *model) open(ctx context.Context, req core.ModelRequest, params anthropic.MessageNewParams, tail *adapterkit.StreamTail) *ssestream.Stream[anthropic.MessageStreamEventUnion] {
	send := func(p anthropic.MessageNewParams, drop bool) *ssestream.Stream[anthropic.MessageStreamEventUnion] {
		more := []option.RequestOption{watch(tail)}
		if drop {
			more = append(more, dropThinking...)
		}
		return m.client.Messages.NewStreaming(ctx, p, m.requestOptions(more...)...)
	}
	if !hasThinking(params) || m.bindingChosen() {
		return send(params, false)
	}
	req = m.thinking.usable(req)
	params, err := m.params(req)
	if err != nil {
		return ssestream.NewStream[anthropic.MessageStreamEventUnion](nil, err)
	}
	if !hasThinking(params) {
		return send(params, false)
	}
	drops, noSetting := m.thinking.setting()
	canDrop := m.thinksAdaptively(params) && !noSetting
	drop := canDrop && drops
	s := send(params, drop)
	first := s.Err()
	if canDrop && !drop && refused(first, boundElsewhere) {
		_ = s.Close()
		drop = true
		s = send(params, drop)
		if s.Err() == nil {
			m.thinking.learnSetting(true)
			m.warn(ctx)
		}
	}
	// With the setting sent, "bound" means that it did not arrive.
	settingRefused := drop && (refused(s.Err(), boundElsewhere) || refused(s.Err(), "block_binding") || refused(s.Err(), dropBeta))
	if settingRefused {
		m.thinking.learnSetting(false)
	}
	if !settingRefused && !refused(s.Err(), boundElsewhere) && !refused(s.Err(), blocksModified) {
		return s
	}
	bare, err := m.params(withoutThinking(req, len(req.Messages)))
	if err != nil {
		return s
	}
	_ = s.Close()
	s = send(bare, false)
	if err := s.Err(); err != nil {
		_ = s.Close()
		// The first refusal is text only: whether to retry is the last
		// error's to say.
		return ssestream.NewStream[anthropic.MessageStreamEventUnion](nil, fmt.Errorf("%w (sent without earlier thinking, after: %v)", err, first))
	}
	m.thinking.forget(req)
	m.warn(ctx)
	return s
}

// The words of the API's refusals. It gives them no code of their own;
// its docs name the first as the text to match.
const (
	boundElsewhere = "bound to a different conversation"
	// A block of a message is missing: a redacted one, which weft does
	// not keep.
	blocksModified = "blocks in the latest assistant message cannot be modified"
)

const dropBeta = "thinking-binding-controls-2026-08-01"

// dropThinking asks the API to drop the thinking blocks that no longer
// match what comes before them. The beta joins the caller's own: as a
// value of its own for Bedrock's client, which moves the values into the
// body, one element each; then, for everyone else, in one header line,
// for Google Cloud reads only the first
// (platform.claude.com/docs/en/api/beta-headers).
var dropThinking = []option.RequestOption{
	option.WithHeaderAdd("anthropic-beta", dropBeta),
	option.WithMiddleware(func(r *http.Request, next option.MiddlewareNext) (*http.Response, error) {
		if betas := r.Header.Values("anthropic-beta"); len(betas) > 1 {
			r.Header.Set("anthropic-beta", strings.Join(betas, ","))
		}
		return next(r)
	}),
	option.WithJSONSet("thinking.type", "adaptive"),
	option.WithJSONSet("thinking.block_binding.prefix_mismatch_behavior", "drop_block"),
}

// refused reports a 400 whose text contains the words.
func refused(err error, words string) bool {
	var apiErr *anthropic.Error
	return errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusBadRequest && strings.Contains(apiErr.Error(), words)
}

// hasThinking reports whether the request sends a thinking block back.
func hasThinking(p anthropic.MessageNewParams) bool {
	return slices.ContainsFunc(p.Messages, func(msg anthropic.MessageParam) bool {
		return slices.ContainsFunc(msg.Content, func(b anthropic.ContentBlockParamUnion) bool { return b.OfThinking != nil })
	})
}

// withoutThinking is req with the reasoning left out of its first n
// messages.
func withoutThinking(req core.ModelRequest, n int) core.ModelRequest {
	msgs := slices.Clone(req.Messages)
	for i := range msgs[:n] {
		msgs[i].Content = slices.DeleteFunc(slices.Clone(msgs[i].Content), func(p core.Part) bool {
			_, ok := p.(core.ReasoningPart)
			return ok
		})
	}
	req.Messages = msgs
	return req
}

// thinksAdaptively reports whether the request thinks adaptively, or
// leaves it to the model's default, which on every model that checks
// its thinking blocks is the same. The drop setting is refused
// otherwise.
func (m *model) thinksAdaptively(p anthropic.MessageNewParams) bool {
	if t, ok := m.extraThinking()["type"]; ok {
		return t == "adaptive"
	}
	return p.Thinking.OfDisabled == nil && p.Thinking.OfEnabled == nil
}

// bindingChosen reports whether the caller chose, by ExtraBody, what a
// changed thinking block does.
func (m *model) bindingChosen() bool {
	_, ok := m.extraThinking()["block_binding"]
	return ok
}

func (m *model) extraThinking() map[string]any {
	t, _ := m.extraBody["thinking"].(map[string]any)
	return t
}

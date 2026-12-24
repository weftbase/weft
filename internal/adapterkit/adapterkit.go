// Package adapterkit holds the helpers every first-party adapter needs
// but no vendor SDK touches: schema rendering, the terminal-error
// rule (with the context-overflow mapping and the marker table mw's
// retry classifier reads), tool-call arguments, the ExtraBody merge,
// and the FilePart exactly-one guard. They
// lived as byte-identical copies in all three adapters until the
// 2026-09-18 review flagged the drift risk; they move here rather than
// into the root's public API — the design principles name
// internal/ as the tool that keeps the guaranteed surface small, and
// Go's path-based internal rule lets
// github.com/weftbase/weft/{openai,anthropic,google} and weft/mw import
// the package while third-party adapters cannot. Helpers that mention
// an SDK type (the stream readers) stay per-adapter by design
// (ADR 0013).
package adapterkit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/mw"
)

// SchemaMap renders a core.Schema as the plain JSON map the vendors'
// tool-parameter fields expect (openai-go's FunctionParameters,
// anthropic-sdk-go's InputSchema). Nil stays nil: a schema-less tool
// takes the provider's default shape. The rendering goes through
// json.Marshal, which honours Schema.MarshalJSON — so a schema parsed
// with core.ParseSchema reaches the provider as its verbatim foreign
// bytes (enum, oneOf and all), where the hand-built map this replaced
// degraded them to the struct's own vocabulary. One rendering change
// rode along: an unconstrained node (a recursion cut, an interface
// field) marshalled as {"type": ""} before and is {} now (ADR 0003's
// 2026-09-19 amendment).
func SchemaMap(s *core.Schema) map[string]any {
	if s == nil {
		return nil
	}
	b, err := json.Marshal(s)
	if err != nil {
		// Unreachable: every Schema field is a string, slice, or map,
		// and ParseSchema validated the raw bytes before storing them.
		return nil
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		return nil
	}
	return m
}

// TerminalErr reports a stream's terminal error the way the Model
// contract expects: ctx.Err() when the caller's context ended (the
// vendor SDKs wrap cancellation in their own error types, and the
// reader goroutine can exit its handshake with a nil SDK error); a
// context-window overflow wrapped in core.ErrContextOverflow when the
// provider's error names one (ADR 0020 §5 — the caller routes it to
// compaction, and mw.Retry never retries it); the error unchanged
// otherwise — so callers can errors.As the SDK's type.
func TerminalErr(ctx context.Context, err error) error {
	if cerr := ctx.Err(); cerr != nil {
		return cerr
	}
	if IsContextOverflow(err) {
		// Both links wrapped, so errors.Is finds the sentinel and
		// errors.As still reaches the provider's own error type.
		return fmt.Errorf("%w: %w", core.ErrContextOverflow, err)
	}
	return err
}

// IsContextOverflow reports whether the error chain's text names a
// context-window overflow. The marker table lives in mw (the core
// module), where Retry's classifier reads it; the adapters delegate so
// the table exists once.
func IsContextOverflow(err error) bool { return mw.IsContextOverflow(err) }

// NextCallID synthesises the id for a streamed tool call whose server
// omitted one: "call_<n>" with n starting at ordinal+1, skipping ids
// the step has already claimed and marking the chosen id in used.
// Skipping matters: a repeated id within one step fails the run with
// ErrModelContract — the exact failure the synthesis exists to
// prevent — when a server populates some ids of the step itself
// (llama.cpp-style) with the same call_<n> shape.
func NextCallID(used map[string]bool, ordinal int) string {
	for i := ordinal; ; i++ {
		id := fmt.Sprintf("call_%d", i+1)
		if !used[id] {
			used[id] = true
			return id
		}
	}
}

// FilePartSource validates that a FilePart sets exactly one of Data and
// URL — the shape every provider's file input takes. Both or neither is
// a caller bug, refused wrapping ErrUnsupported before any request.
func FilePartSource(p core.FilePart) error {
	if (len(p.Data) == 0) == (p.URL == "") {
		return fmt.Errorf("%w: a file part must set exactly one of Data or URL", core.ErrUnsupported)
	}
	return nil
}

// ObjectArgs is a tool call's arguments as every provider takes them
// back: args itself when it is a JSON object, else {}. A model can cut
// its arguments short or write bad JSON; the call's error result tells
// it so, and the request that carries that result must still be one the
// provider accepts.
func ObjectArgs(args json.RawMessage) json.RawMessage {
	if IsObject(args) {
		return args
	}
	return json.RawMessage("{}")
}

// IsObject reports whether b is one valid JSON object.
func IsObject(b []byte) bool {
	return json.Valid(b) && bytes.HasPrefix(bytes.TrimLeft(b, " \t\r\n"), []byte("{"))
}

// MergeBody deep-merges extra into a JSON request body and returns the
// re-encoded bytes: nested maps merge recursively, every other value —
// scalars, arrays, null — replaces. The caller's key wins on conflict
// at every level; this is the one semantic all three adapters'
// ExtraBody options share, matching genai's native recursiveMapMerge
// (ADR 0013's 2026-09-22 amendment). A value extra does not name keeps
// its own bytes: an integer above 2^53 is not rounded. A body that is
// not a JSON object fails, rather than being silently replaced.
func MergeBody(body []byte, extra map[string]any) ([]byte, error) {
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, fmt.Errorf("request body is not a JSON object: %w", err)
	}
	if payload == nil {
		return nil, errors.New("request body is not a JSON object: null")
	}
	for k, v := range extra {
		if m, ok := v.(map[string]any); ok && IsObject(payload[k]) {
			merged, err := MergeBody(payload[k], m)
			if err != nil {
				return nil, err
			}
			payload[k] = merged
			continue
		}
		b, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		payload[k] = b
	}
	return json.Marshal(payload)
}

// CloneJSON deep-copies a JSON-shaped value — the container shapes
// MergeBody recurses through (maps and slices), with everything else
// returned as is: scalars and structs are copied by their interface
// conversion already, and only the decoded-JSON shapes alias. The
// ExtraBody options snapshot the caller's map at construction with
// this, so a Model stays safe for concurrent runs while the caller
// keeps mutating what it passed (ADR 0013's Models-are-immutable
// stance).
func CloneJSON(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			out[k] = CloneJSON(val)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, val := range t {
			out[i] = CloneJSON(val)
		}
		return out
	default:
		return v
	}
}

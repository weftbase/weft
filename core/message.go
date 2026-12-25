package core

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// SchemaVersion is the version of the message wire format. The JSON
// encoding of Message and its parts is a compatibility contract: within a
// version, field names and shapes change only additively. Persistence and
// serving layers envelope messages with this number; the core itself never
// needs it.
const SchemaVersion = 1

// Role is the author of a Message.
//
// There is no system role: the system instruction is agent-level
// (Instructions) and travels on ModelRequest.System, so a transcript never
// carries it and adapters never have to merge it.
type Role string

const (
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
	// RoleTool carries the results of one step's tool calls back to the
	// model, one ToolResultPart per call.
	RoleTool Role = "tool"
)

// Message is one turn in a conversation: a role plus an ordered list of
// content parts. A step's tool results are collected on a single RoleTool
// message; provider adapters fan out or merge as their wire format
// requires.
//
// On the wire every part carries a "type" discriminator ("text",
// "tool_call", "tool_result", "reasoning", "file"), so a Message round-trips
// through encoding/json losslessly. A session stores the names "values",
// "defaults" and "system" beside "role" and "content" (package thread, a
// run's prompt): they are taken, so no field of Message may use them.
type Message struct {
	Role    Role   `json:"role"`
	Content []Part `json:"content"`
}

// User returns a user message with a single text part.
func User(text string) Message {
	return Message{Role: RoleUser, Content: []Part{TextPart{Text: text}}}
}

// UserParts returns a user message with the given parts, for prompts
// that mix text and files: UserParts(TextPart{"What is this?"},
// FilePart{MediaType: "image/png", URL: u}). The parts are copied; the
// caller's slice is not retained.
func UserParts(parts ...Part) Message {
	return Message{Role: RoleUser, Content: append([]Part(nil), parts...)}
}

// Assistant returns an assistant message with a single text part.
func Assistant(text string) Message {
	return Message{Role: RoleAssistant, Content: []Part{TextPart{Text: text}}}
}

// Text returns the concatenation of the message's text parts.
func (m Message) Text() string {
	var b []byte
	for _, p := range m.Content {
		if t, ok := p.(TextPart); ok {
			b = append(b, t.Text...)
		}
	}
	return string(b)
}

// UnmarshalJSON decodes a message, dispatching each content part on its
// "type" discriminator. An unknown part type is an error: the wire format
// is versioned, and silently dropping content would corrupt transcripts.
func (m *Message) UnmarshalJSON(b []byte) error {
	var wire struct {
		Role    Role              `json:"role"`
		Content []json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(b, &wire); err != nil {
		return err
	}
	m.Role = wire.Role
	m.Content = m.Content[:0]
	for i, raw := range wire.Content {
		p, err := unmarshalPart(raw)
		if err != nil {
			return fmt.Errorf("weft: message content[%d]: %w", i, err)
		}
		m.Content = append(m.Content, p)
	}
	return nil
}

// Part is one content part of a Message. The set of part types is
// closed: TextPart, ToolCallPart, ToolResultPart, ReasoningPart and
// FilePart.
type Part interface {
	isPart()
}

// Wire discriminators for Part types.
const (
	partText       = "text"
	partToolCall   = "tool_call"
	partToolResult = "tool_result"
	partReasoning  = "reasoning"
	partFile       = "file"
)

func unmarshalPart(raw json.RawMessage) (Part, error) {
	var head struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return nil, err
	}
	var (
		p   Part
		err error
	)
	switch head.Type {
	case partText:
		var v TextPart
		err, p = json.Unmarshal(raw, (*textPartWire)(&v)), v
	case partToolCall:
		var v ToolCallPart
		err, p = json.Unmarshal(raw, (*toolCallPartWire)(&v)), v
	case partToolResult:
		var v ToolResultPart
		err, p = json.Unmarshal(raw, (*toolResultPartWire)(&v)), v
	case partReasoning:
		var v ReasoningPart
		err, p = json.Unmarshal(raw, (*reasoningPartWire)(&v)), v
	case partFile:
		var v FilePart
		err, p = json.Unmarshal(raw, (*filePartWire)(&v)), v
	case "":
		return nil, fmt.Errorf("part has no %q field", "type")
	default:
		return nil, fmt.Errorf("unknown part type %q", head.Type)
	}
	if err != nil {
		return nil, err
	}
	return p, nil
}

// TextPart is a span of user or assistant text.
type TextPart struct {
	Text string `json:"text"`
}

// ToolCallPart is a tool invocation requested by the model. Args is the raw
// JSON the model produced; the loop unmarshals it into the tool's input
// type before invoking the handler, and answers bytes that are not JSON
// with an INVALID_INPUT result (MarshalJSON writes them as a string).
// Signature is the provider's opaque
// token attached to the call itself (Gemini's thought signatures ride
// functionCall parts and must return on the same part); empty for
// providers without one. Provider names who issued Signature, under
// the rule on ReasoningPart: the token returns to its issuer only.
type ToolCallPart struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Args      json.RawMessage `json:"args"`
	Signature string          `json:"signature,omitempty"`
	Provider  string          `json:"provider,omitempty"`
}

// ToolResultPart is the outcome of one tool call, returned to the model as
// data. Content is the JSON encoding of the tool's output, or the failure
// message when IsError is set. Tool failures never abort a run; the model
// sees them and can recover.
type ToolResultPart struct {
	CallID  string `json:"call_id"`
	Name    string `json:"name"`
	Content string `json:"content"`
	IsError bool   `json:"is_error"`
}

// ReasoningPart is one provider reasoning block surfaced by providers
// that expose it (Anthropic thinking blocks, Gemini thought parts). Weft
// preserves it in the transcript but does not act on it. Signature
// is the provider's opaque token for the block (Anthropic rejects
// thinking sent back without its signature); the adapter that issued it
// echoes it unchanged. A step yields one ReasoningPart per provider
// block — a delta carrying a signature closes the block (see
// ModelReasoningDelta) — placed before the TextPart of the same
// assistant message, in the order the model produced them.
//
// Provider names who issued Signature: the ModelInfo.Provider id of the
// adapter that produced it ("anthropic", "google"). A signature means
// something to its issuer only, so an adapter sends one back only when
// the tag is its own, and treats a part tagged with another provider as
// unsigned — after a mid-session model switch the other provider's
// token is dropped, never sent. Provider is empty on a part without a
// signature, and on a transcript recorded before the tag existed
// (weft 0.24 and earlier): an adapter sends such an untagged signature
// as it always did, so a session that stayed on one provider keeps its
// reasoning. An untagged signature from another provider cannot be
// told apart and is still sent; only a tagged one is safe across a
// switch.
type ReasoningPart struct {
	Text      string `json:"text"`
	Signature string `json:"signature,omitempty"`
	Provider  string `json:"provider,omitempty"`
}

// FilePart is a file the user supplies to the model: an image, a PDF,
// audio. Exactly one of Data (inline; base64 on the wire via []byte's
// default encoding) or URL is set. Adapters map it to the vendor's
// image/document block; an adapter that cannot carry this MediaType
// fails the model call with an error wrapping ErrUnsupported. The core
// never reads the bytes. The exactly-one rule is documented, not
// enforced here — the adapter is the layer that knows what it can send,
// and it returns ErrUnsupported for a part with both or neither set.
type FilePart struct {
	MediaType string `json:"media_type"`
	Data      []byte `json:"data,omitempty"`
	URL       string `json:"url,omitempty"`
}

func (TextPart) isPart()       {}
func (ToolCallPart) isPart()   {}
func (ToolResultPart) isPart() {}
func (ReasoningPart) isPart()  {}
func (FilePart) isPart()       {}

// marshalJSON is json.Marshal without HTML escaping: '<', '>' and '&'
// are written literally, as every weft module writes payload JSON
// (docs/journal-format.md §7). The message parts and events encode through
// it, and so do the records and hashes that need the literal bytes.
func marshalJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// The MarshalJSON methods below repeat deliberately, for the reason
// recorded once at the events' wire-alias declaration (events.go): a
// generic helper cannot preserve the flattened wire shape.
// The *Wire aliases have no methods, so encoding them uses the plain
// struct encoding — the MarshalJSON methods below add the discriminator
// without recursing into themselves.
type (
	textPartWire       TextPart
	toolCallPartWire   ToolCallPart
	toolResultPartWire ToolResultPart
	reasoningPartWire  ReasoningPart
	filePartWire       FilePart
)

// MarshalJSON encodes the part with its "type" discriminator.
func (p TextPart) MarshalJSON() ([]byte, error) {
	return marshalJSON(struct {
		Type string `json:"type"`
		textPartWire
	}{partText, textPartWire(p)})
}

// MarshalJSON encodes the part with its "type" discriminator. Args that
// are not JSON, as a reply cut short or a careless model leaves them,
// are written as a JSON string holding their bytes, so a transcript can
// always be stored; read back, they are that string, which is still no
// tool's input.
func (p ToolCallPart) MarshalJSON() ([]byte, error) {
	p.Args = encodableArgs(p.Args)
	return marshalJSON(struct {
		Type string `json:"type"`
		toolCallPartWire
	}{partToolCall, toolCallPartWire(p)})
}

// encodableArgs returns a call's arguments as encoding/json can embed
// them, which it does only with valid JSON: valid arguments untouched,
// empty ones null (the tool decoder reads it as {} too), and any other
// bytes quoted as a JSON string. Not an object either way, so a run fed
// the stored transcript answers the call with INVALID_INPUT as well.
func encodableArgs(args json.RawMessage) json.RawMessage {
	if json.Valid(args) {
		return args
	}
	if len(bytes.TrimSpace(args)) == 0 {
		return nil
	}
	quoted, err := json.Marshal(string(args))
	if err != nil {
		return nil // unreachable: a string always encodes
	}
	return quoted
}

// MarshalJSON encodes the part with its "type" discriminator.
func (p ToolResultPart) MarshalJSON() ([]byte, error) {
	return marshalJSON(struct {
		Type string `json:"type"`
		toolResultPartWire
	}{partToolResult, toolResultPartWire(p)})
}

// MarshalJSON encodes the part with its "type" discriminator.
func (p ReasoningPart) MarshalJSON() ([]byte, error) {
	return marshalJSON(struct {
		Type string `json:"type"`
		reasoningPartWire
	}{partReasoning, reasoningPartWire(p)})
}

// MarshalJSON encodes the part with its "type" discriminator.
func (p FilePart) MarshalJSON() ([]byte, error) {
	return marshalJSON(struct {
		Type string `json:"type"`
		filePartWire
	}{partFile, filePartWire(p)})
}

// messageWire is a Message with its parts as partWire gives them.
type messageWire struct {
	Role    Role  `json:"role"`
	Content []any `json:"content"`
}

// messagesWire is msgs in a form that encodes to the same JSON in one pass,
// without a MarshalJSON per part (see eventWire).
func messagesWire(msgs []Message) []messageWire {
	if msgs == nil {
		return nil
	}
	out := make([]messageWire, len(msgs))
	for i, m := range msgs {
		out[i].Role = m.Role
		if m.Content == nil {
			continue
		}
		out[i].Content = make([]any, len(m.Content))
		for j, p := range m.Content {
			out[i].Content[j] = partWire(p)
		}
	}
	return out
}

// partWire is what p's MarshalJSON encodes; p itself for a part it has no
// case for.
func partWire(p Part) any {
	switch p := p.(type) {
	case TextPart:
		return struct {
			Type string `json:"type"`
			textPartWire
		}{partText, textPartWire(p)}
	case ToolCallPart:
		p.Args = encodableArgs(p.Args)
		return struct {
			Type string `json:"type"`
			toolCallPartWire
		}{partToolCall, toolCallPartWire(p)}
	case ToolResultPart:
		return struct {
			Type string `json:"type"`
			toolResultPartWire
		}{partToolResult, toolResultPartWire(p)}
	case ReasoningPart:
		return struct {
			Type string `json:"type"`
			reasoningPartWire
		}{partReasoning, reasoningPartWire(p)}
	case FilePart:
		return struct {
			Type string `json:"type"`
			filePartWire
		}{partFile, filePartWire(p)}
	default:
		return p
	}
}

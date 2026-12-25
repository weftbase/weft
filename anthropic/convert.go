package anthropic

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/packages/param"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/adapterkit"
)

// foldParams sends the request's sampling parameters (core.Params, at
// the agent or the run): a knob the request leaves unset is not sent,
// except max_tokens, which the API requires — a request without a
// positive MaxTokens gets the adapter's default, 4096 (a request
// MaxTokens of 0 keeps it rather than sending a value the API would
// reject; documented on core.RequestParams).
func foldParams(p *anthropic.MessageNewParams, rp core.RequestParams) {
	if rp.Temperature != nil {
		p.Temperature = anthropic.Float(*rp.Temperature)
	}
	if rp.TopP != nil {
		p.TopP = anthropic.Float(*rp.TopP)
	}
	p.MaxTokens = defaultMaxTokens
	if rp.MaxTokens != nil && *rp.MaxTokens > 0 {
		p.MaxTokens = int64(*rp.MaxTokens)
	}
	if len(rp.Stop) > 0 {
		p.StopSequences = rp.Stop
	}
}

// params builds the Messages request for one step. The ModelRequest is
// read-only: conversion builds fresh SDK values and never mutates
// req.Messages or req.Tools.
func (m *model) params(req core.ModelRequest) (anthropic.MessageNewParams, error) {
	p := anthropic.MessageNewParams{
		Model:    anthropic.Model(m.name),
		Messages: make([]anthropic.MessageParam, 0, len(req.Messages)),
	}
	// Sampling knobs: the request's RequestParams (max_tokens, which the
	// API requires, defaults to 4096). Seed has no Messages-API form and
	// is dropped — seed is a determinism hint, not a contract (doc.go).
	foldParams(&p, req.Params)
	if req.System != "" {
		p.System = []anthropic.TextBlockParam{{Text: req.System}}
	}
	// Thinking (core.Thinking, at the agent or the run): Off explicitly
	// disables (relevant for models that think by default), a Budget
	// pins the depth, and a bare level defers the depth to the model —
	// adaptive. Unset sends nothing: the vendor default for the model
	// applies. Off wins over a contradictory Budget.
	switch {
	case req.Thinking.Level == core.ThinkOff:
		p.Thinking = anthropic.ThinkingConfigParamUnion{
			OfDisabled: &anthropic.ThinkingConfigDisabledParam{},
		}
	case req.Thinking.Budget > 0:
		p.Thinking = anthropic.ThinkingConfigParamOfEnabled(req.Thinking.Budget)
	case req.Thinking.Level != core.ThinkUnset:
		p.Thinking = anthropic.ThinkingConfigParamUnion{
			OfAdaptive: &anthropic.ThinkingConfigAdaptiveParam{},
		}
	}
	// Tool choice: the sequential hint and a forced choice share one
	// tool_choice entry — disable_parallel_tool_use rides whichever
	// member is chosen, one field on the wire, both hints kept (ADR
	// 0013's 2026-09-22 amendment). The API rejects tool_choice when
	// tools is empty, so it is sent only alongside a catalog — the
	// loop's validation already fails a forced choice without one.
	if len(req.Tools) > 0 {
		switch req.ToolChoice.Mode {
		case core.ToolChoiceAny:
			any := &anthropic.ToolChoiceAnyParam{}
			if req.SequentialTools {
				any.DisableParallelToolUse = anthropic.Bool(true)
			}
			p.ToolChoice = anthropic.ToolChoiceUnionParam{OfAny: any}
		case core.ToolChoiceNamed:
			tool := &anthropic.ToolChoiceToolParam{Name: req.ToolChoice.Name}
			if req.SequentialTools {
				tool.DisableParallelToolUse = anthropic.Bool(true)
			}
			p.ToolChoice = anthropic.ToolChoiceUnionParam{OfTool: tool}
		case core.ToolChoiceNone:
			p.ToolChoice = anthropic.ToolChoiceUnionParam{OfNone: &anthropic.ToolChoiceNoneParam{}}
		default:
			if req.SequentialTools {
				p.ToolChoice = anthropic.ToolChoiceUnionParam{
					OfAuto: &anthropic.ToolChoiceAutoParam{
						DisableParallelToolUse: anthropic.Bool(true),
					},
				}
			}
		}
	}
	for _, msg := range req.Messages {
		switch msg.Role {
		case core.RoleUser:
			blocks, err := userBlocks(msg)
			if err != nil {
				return p, err
			}
			if len(blocks) > 0 {
				p.Messages = append(p.Messages, anthropic.NewUserMessage(blocks...))
			}
		case core.RoleAssistant:
			// An assistant message with no sendable blocks (only
			// unsigned reasoning, say) is skipped: the API rejects
			// empty content arrays.
			if blocks := assistantBlocks(msg); len(blocks) > 0 {
				p.Messages = append(p.Messages, anthropic.NewAssistantMessage(blocks...))
			}
		case core.RoleTool:
			// weft's batched tool message is already Anthropic's shape:
			// one user message, N tool_result blocks, in part order.
			blocks := make([]anthropic.ContentBlockParamUnion, 0, len(msg.Content))
			for _, part := range msg.Content {
				tr, ok := part.(core.ToolResultPart)
				if !ok {
					continue
				}
				// The API rejects empty text inside a tool_result
				// ("text content blocks must be non-empty"); an empty
				// tool output is data, not a failure, so it travels as
				// a visible placeholder.
				content := tr.Content
				if content == "" {
					content = "(empty tool output)"
				}
				blocks = append(blocks, anthropic.NewToolResultBlock(tr.CallID, content, tr.IsError))
			}
			if len(blocks) > 0 {
				p.Messages = append(p.Messages, anthropic.NewUserMessage(blocks...))
			}
		}
	}
	for _, tool := range m.tools.Convert(req.Tools, convertTool) {
		// tool is this request's own copy: the cache mark goes on it.
		p.Tools = append(p.Tools, anthropic.ToolUnionParam{OfTool: &tool})
	}
	// Prompt-cache markers: the three stable prefix edges,
	// applied last so the final positions are final.
	if m.promptCache {
		markCache(&p)
	}
	return p, nil
}

// markCache sets cache_control on the request's three stable prefix
// edges: the system text block, the final tool definition, and the
// final content block of the final message — each only when it exists
// (no system → two markers; no tools → two; both absent → one). Three
// of Anthropic's four-breakpoint budget; the fourth stays unspent for
// a compaction summary block (ADR 0013's 2026-09-22 amendment).
func markCache(p *anthropic.MessageNewParams) {
	// Type is set explicitly: the field is omitzero on the wire, and a
	// zero struct would be dropped instead of defaulting.
	mark := anthropic.CacheControlEphemeralParam{Type: "ephemeral"}
	if n := len(p.System); n > 0 {
		p.System[n-1].CacheControl = mark
	}
	if n := len(p.Tools); n > 0 {
		if t := p.Tools[n-1].OfTool; t != nil {
			t.CacheControl = mark
		}
	}
	if n := len(p.Messages); n > 0 {
		msg := &p.Messages[n-1]
		if b := len(msg.Content); b > 0 {
			markBlock(&msg.Content[b-1], mark)
		}
	}
}

// markBlock marks whichever union member the block holds. weft's
// conversion produces text, image, document, thinking, tool_use, and
// tool_result blocks; a thinking block has no cache_control field on
// the wire (the SDK type carries none), so a trailing thinking block
// goes unmarked, and the vendor's server-tool result members cannot
// appear here at all.
func markBlock(u *anthropic.ContentBlockParamUnion, mark anthropic.CacheControlEphemeralParam) {
	switch {
	case u.OfText != nil:
		u.OfText.CacheControl = mark
	case u.OfImage != nil:
		u.OfImage.CacheControl = mark
	case u.OfDocument != nil:
		u.OfDocument.CacheControl = mark
	case u.OfToolUse != nil:
		u.OfToolUse.CacheControl = mark
	case u.OfToolResult != nil:
		u.OfToolResult.CacheControl = mark
	}
}

// userBlocks converts a user message: text parts to text blocks, image
// and PDF file parts to image/document blocks (inline bytes base64, or
// a URL). Anything else, or a FilePart with both or neither of Data and
// URL, is refused wrapping ErrUnsupported.
func userBlocks(msg core.Message) ([]anthropic.ContentBlockParamUnion, error) {
	blocks := make([]anthropic.ContentBlockParamUnion, 0, len(msg.Content))
	for _, part := range msg.Content {
		switch p := part.(type) {
		case core.TextPart:
			if p.Text == "" {
				continue // an empty text block is API-rejected; it carries nothing
			}
			blocks = append(blocks, anthropic.NewTextBlock(p.Text))
		case core.FilePart:
			if err := adapterkit.FilePartSource(p); err != nil {
				return nil, err
			}
			switch p.MediaType {
			case "image/png", "image/jpeg", "image/gif", "image/webp":
				if p.URL != "" {
					blocks = append(blocks, anthropic.NewImageBlock(anthropic.URLImageSourceParam{URL: p.URL}))
					continue
				}
				blocks = append(blocks, anthropic.NewImageBlockBase64(p.MediaType, base64.StdEncoding.EncodeToString(p.Data)))
			case "application/pdf":
				if p.URL != "" {
					blocks = append(blocks, anthropic.NewDocumentBlock(anthropic.URLPDFSourceParam{URL: p.URL}))
					continue
				}
				blocks = append(blocks, anthropic.NewDocumentBlock(anthropic.Base64PDFSourceParam{
					Data:      base64.StdEncoding.EncodeToString(p.Data),
					MediaType: "application/pdf",
				}))
			default:
				return nil, fmt.Errorf("%w: anthropic accepts image and PDF files, got %q", core.ErrUnsupported, p.MediaType)
			}
		}
	}
	// A user message must carry at least one non-empty block; the API
	// rejects empty content arrays. A message whose every part was
	// empty text (core.User("")) keeps a visible placeholder rather
	// than silently vanishing from the transcript — openai's rule too;
	// google drops the message instead (see each adapter's userParts).
	if len(blocks) == 0 {
		blocks = append(blocks, anthropic.NewTextBlock("(empty message)"))
	}
	return blocks, nil
}

// ownSignature returns sig when this adapter may send it back: when
// issuer is this adapter's provider id, or empty. An opaque signature
// means something to its issuer only (core.ReasoningPart), so one
// tagged with another provider reads as no signature at all. The empty
// tag is the legacy rule: a transcript recorded before the tag existed
// has untagged signatures, and they are sent as they always were, so a
// session that stayed on Anthropic keeps its thinking blocks.
func ownSignature(sig, issuer string) string {
	if issuer != "" && issuer != provider {
		return ""
	}
	return sig
}

// assistantBlocks converts an assistant message in Anthropic's required
// block order: thinking first, then text, then tool_use. A ReasoningPart
// goes back as a thinking block only with a signature Anthropic issued
// (ownSignature): one without a signature, or tagged with another
// provider — a transcript that came from another model — is dropped
// rather than failing the call; Anthropic rejects thinking blocks that
// are unsigned or carry a signature it did not issue. A ToolCallPart's
// signature is never sent: tool_use has no field for one.
func assistantBlocks(msg core.Message) []anthropic.ContentBlockParamUnion {
	blocks := make([]anthropic.ContentBlockParamUnion, 0, len(msg.Content))
	for _, part := range msg.Content {
		if r, ok := part.(core.ReasoningPart); ok {
			if sig := ownSignature(r.Signature, r.Provider); sig != "" {
				blocks = append(blocks, anthropic.NewThinkingBlock(sig, r.Text))
			}
			continue
		}
	}
	for _, part := range msg.Content {
		switch p := part.(type) {
		case core.TextPart:
			if p.Text == "" {
				continue // an empty text block is API-rejected; it carries nothing
			}
			blocks = append(blocks, anthropic.NewTextBlock(p.Text))
		case core.ToolCallPart:
			// The API requires an object: nil args (a hand-built call),
			// arguments the model cut short or wrote as bad JSON all
			// go back as {}. The call's error result says what was
			// wrong with them.
			blocks = append(blocks, anthropic.NewToolUseBlock(p.ID, adapterkit.ObjectArgs(p.Args), p.Name))
		}
	}
	return blocks
}

// convertTool converts a ToolDef to the SDK's tool type. Requests share
// what it points at (adapterkit.ToolCache).
func convertTool(t *core.ToolDef) anthropic.ToolParam {
	// The API requires input_schema, on a tool that takes nothing too. The
	// SDK leaves a zero schema out, so its type is always set.
	tool := anthropic.ToolParam{Name: t.Name, InputSchema: anthropic.ToolInputSchemaParam{Type: "object"}}
	if t.Description != "" {
		tool.Description = anthropic.String(t.Description)
	}
	if t.InputSchema != nil {
		m := adapterkit.SchemaMap(t.InputSchema)
		schema := tool.InputSchema
		if props := m["properties"]; props != nil {
			schema.Properties = props
		}
		if req := t.InputSchema.Required; len(req) > 0 {
			schema.Required = slices.Clone(req)
		}
		// The SDK param has fields for properties, required and type
		// only; every other top-level keyword — additionalProperties
		// (typed map values), and a foreign schema's $defs, $schema,
		// oneOf, … (core.ParseSchema) — rides ExtraFields onto the
		// wire, so the model sees the schema whole and a $ref inside
		// properties never dangles.
		for k, v := range m {
			switch k {
			case "properties", "required", "type":
				continue
			}
			if schema.ExtraFields == nil {
				schema.ExtraFields = map[string]any{}
			}
			schema.ExtraFields[k] = v
		}
		tool.InputSchema = inOrder(schema)
	}
	return tool
}

// inOrder is schema with its bytes fixed. The SDK writes ExtraFields in the
// order of a map, another one on every request, and a request that is not
// the last one's byte for byte ends the provider's prompt caching.
func inOrder(schema anthropic.ToolInputSchemaParam) anthropic.ToolInputSchemaParam {
	if len(schema.ExtraFields) < 2 {
		return schema
	}
	fields := schema.ExtraFields
	bare := schema
	bare.ExtraFields = nil
	b, err := bare.MarshalJSON()
	if err != nil || len(b) < 2 {
		return schema // unreachable: it was decoded from JSON
	}
	end := len(b) - 1 // the closing brace; "type" is always there before it
	b = b[:end:end]
	for _, k := range slices.Sorted(maps.Keys(fields)) {
		if strings.ContainsAny(k, "<>&") {
			return schema // Override would write them as \u003c, the SDK does not
		}
		// The SDK's own bytes of each, taken from a schema with it alone.
		one := bare
		one.ExtraFields = map[string]any{k: fields[k]}
		with, err := one.MarshalJSON()
		if err != nil || len(with) <= end {
			return schema
		}
		b = append(b, with[end:len(with)-1]...)
	}
	return param.Override[anthropic.ToolInputSchemaParam](json.RawMessage(append(b, '}')))
}

// mapStopReason converts the wire stop_reason. raw is the vendor's
// word (ModelFinish.Raw) whenever the mapping is approximate, with the
// refusal category appended when the API names one. discard says that
// the message was abandoned, not finished: its tool calls must not run
// (Stream leaves them out).
func mapStopReason(reason, category string) (stop core.StopReason, raw string, discard bool) {
	switch reason {
	case "end_turn":
		return core.StopEndTurn, "", false
	case "tool_use":
		return core.StopToolCalls, "", false
	case "max_tokens":
		return core.StopMaxTokens, "", false
	case "model_context_window_exceeded", "server_timeout":
		// Cut short like max_tokens, by the model's window or (only
		// for a request that asks for resumable messages) the clock:
		// the loop runs no call of a cut message.
		return core.StopMaxTokens, reason, false
	case "refusal":
		// A safety classifier ended the message where it stood.
		if category != "" {
			return core.StopEndTurn, "refusal:" + category, true
		}
		return core.StopEndTurn, reason, true
	case "schema_enforcement_failed":
		// The API's rule: discard the message, run none of its calls.
		return core.StopEndTurn, reason, true
	default:
		// stop_sequence and pause_turn (a server tool's loop; weft adds
		// no server tool), and anything newer: end the turn and keep the
		// vendor's word on Raw (empty stays empty).
		return core.StopEndTurn, reason, false
	}
}

// ThinkingWire names how a thinking level leaves this adapter — the
// request record's thinking.wire (docs/record-contract.md §4),
// read by the loop through the optional method convention (ADR 0013):
// the thinking member params sends — "thinking.disabled" (ThinkOff),
// "thinking.budget_tokens" (a Budget), "thinking.adaptive" (a bare
// level), "none" for the unset level. A field name, never a value.
func (m *model) ThinkingWire(t core.ThinkingConfig) string {
	switch {
	case t.Level == core.ThinkOff:
		return "thinking.disabled"
	case t.Budget > 0:
		return "thinking.budget_tokens"
	case t.Level != core.ThinkUnset:
		return "thinking.adaptive"
	}
	return "none"
}

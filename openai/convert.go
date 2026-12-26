package openai

import (
	"cmp"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/openai/openai-go"
	"github.com/openai/openai-go/shared"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/adapterkit"
)

// params builds the Chat Completions request for one step. The
// ModelRequest is read-only: conversion builds fresh SDK values and
// never mutates req.Messages or req.Tools.
func (m *model) params(req core.ModelRequest) (openai.ChatCompletionNewParams, error) {
	p := openai.ChatCompletionNewParams{
		Model:    m.name,
		Messages: make([]openai.ChatCompletionMessageParamUnion, 0, len(req.Messages)+1),
		// The final chunk carries the whole request's usage.
		StreamOptions: openai.ChatCompletionStreamOptionsParam{
			IncludeUsage: openai.Bool(true),
		},
	}
	if req.System != "" {
		p.Messages = append(p.Messages, openai.ChatCompletionMessageParamUnion{
			OfSystem: &openai.ChatCompletionSystemMessageParam{
				Content: openai.ChatCompletionSystemMessageParamContentUnion{OfString: openai.String(req.System)},
			},
		})
	}
	for _, msg := range req.Messages {
		switch msg.Role {
		case core.RoleUser:
			parts, err := userParts(msg)
			if err != nil {
				return p, err
			}
			p.Messages = append(p.Messages, openai.ChatCompletionMessageParamUnion{
				OfUser: &openai.ChatCompletionUserMessageParam{
					Content: openai.ChatCompletionUserMessageParamContentUnion{
						OfArrayOfContentParts: parts,
					},
				},
			})
		case core.RoleAssistant:
			// An assistant message with nothing sendable (only dropped
			// reasoning, say) is skipped: Chat Completions rejects a
			// message with neither content nor tool_calls — the
			// empty-content rules of ADR 0013's 2026-09-14 amendment.
			if am, ok := assistantMessage(msg, m.reasoningBack); ok {
				p.Messages = append(p.Messages, am)
			}
		case core.RoleTool:
			// weft batches one step's results on a single tool message;
			// OpenAI wants one tool message per result, in part order.
			for _, part := range msg.Content {
				tr, ok := part.(core.ToolResultPart)
				if !ok {
					continue
				}
				p.Messages = append(p.Messages, openai.ChatCompletionMessageParamUnion{
					OfTool: &openai.ChatCompletionToolMessageParam{
						Content: openai.ChatCompletionToolMessageParamContentUnion{
							OfString: openai.String(tr.Content),
						},
						ToolCallID: tr.CallID,
					},
				})
			}
		}
	}
	p.Tools = m.tools.Convert(req.Tools, convertTool)
	// Sampling knobs: the request's RequestParams (core.Params, at the
	// agent or the run); an unset knob is not sent.
	foldParams(&p, req.Params, m.maxTokensOld)
	// The API rejects parallel-tool-call hints without a tools list on
	// several OpenAI-compatible servers, so the hint is sent only
	// alongside a catalog — an agent without tools has nothing to
	// serialize anyway (the anthropic adapter's guard, ported).
	if req.SequentialTools && len(req.Tools) > 0 {
		p.ParallelToolCalls = openai.Bool(false)
	}
	// Tool-choice forcing: the zero config sends nothing.
	// "required" is Chat Completions' any-tool form; a named choice is
	// the function variant of the same union. Sent only alongside a
	// catalog: the API rejects tool_choice without tools, and the loop
	// already fails a forced choice with no tools — the guard covers
	// direct Model.Stream callers, as anthropic's does (review
	// 2026-09-24 §3).
	if len(req.Tools) > 0 {
		switch req.ToolChoice.Mode {
		case core.ToolChoiceAny:
			p.ToolChoice = openai.ChatCompletionToolChoiceOptionUnionParam{OfAuto: openai.String("required")}
		case core.ToolChoiceNamed:
			p.ToolChoice = openai.ChatCompletionToolChoiceOptionParamOfChatCompletionNamedToolChoice(
				openai.ChatCompletionNamedToolChoiceFunctionParam{Name: req.ToolChoice.Name})
		case core.ToolChoiceNone:
			p.ToolChoice = openai.ChatCompletionToolChoiceOptionUnionParam{OfAuto: openai.String("none")}
		}
	}
	// Effort dialect: reasoning_effort carries the level (the gateway
	// dialect injects its thinking object at the HTTP layer instead —
	// see thinking.go). ThinkOff and a Budget have no effort form and
	// are documented gaps, not silent guesses.
	if m.dialect == DialectEffort {
		if e := reasoningEffort(req.Thinking); e != "" {
			p.ReasoningEffort = e
		}
	}
	return p, nil
}

// foldParams sends the request's sampling parameters: a knob the
// request leaves unset is not sent (the provider's default applies); a
// set pointer to 0 is a value.
func foldParams(p *openai.ChatCompletionNewParams, rp core.RequestParams, maxTokensOld bool) {
	if rp.Temperature != nil {
		p.Temperature = openai.Float(*rp.Temperature)
	}
	if rp.TopP != nil {
		p.TopP = openai.Float(*rp.TopP)
	}
	if rp.MaxTokens != nil {
		if n := openai.Int(int64(*rp.MaxTokens)); maxTokensOld {
			p.MaxTokens = n
		} else {
			p.MaxCompletionTokens = n
		}
	}
	if len(rp.Stop) > 0 {
		p.Stop = openai.ChatCompletionNewParamsStopUnion{OfStringArray: rp.Stop}
	}
	if rp.Seed != nil {
		p.Seed = openai.Int(*rp.Seed)
	}
}

// userParts converts a user message's parts to OpenAI content parts.
// Images become image_url parts (inline bytes as a data URL); any other
// file, or a FilePart with both or neither of Data/URL, is refused
// wrapping ErrUnsupported — Chat Completions accepts images only. An
// empty text part carries nothing and is never emitted, and a message
// whose every part was empty keeps a visible placeholder: an empty
// content array is API-rejected. Anthropic keeps the same placeholder;
// google drops the message instead (its API accepts a turn with no
// parts as nothing at all) — each adapter's userParts states its rule.
func userParts(msg core.Message) ([]openai.ChatCompletionContentPartUnionParam, error) {
	parts := make([]openai.ChatCompletionContentPartUnionParam, 0, len(msg.Content))
	for _, part := range msg.Content {
		switch p := part.(type) {
		case core.TextPart:
			if p.Text == "" {
				continue
			}
			parts = append(parts, openai.ChatCompletionContentPartUnionParam{
				OfText: &openai.ChatCompletionContentPartTextParam{Text: p.Text},
			})
		case core.FilePart:
			if !strings.HasPrefix(p.MediaType, "image/") {
				return nil, fmt.Errorf("%w: chat completions accept image files, got %q", core.ErrUnsupported, p.MediaType)
			}
			if err := adapterkit.FilePartSource(p); err != nil {
				return nil, err
			}
			u := p.URL
			if u == "" {
				u = "data:" + p.MediaType + ";base64," + base64.StdEncoding.EncodeToString(p.Data)
			}
			parts = append(parts, openai.ChatCompletionContentPartUnionParam{
				OfImageURL: &openai.ChatCompletionContentPartImageParam{
					ImageURL: openai.ChatCompletionContentPartImageImageURLParam{URL: u},
				},
			})
		}
	}
	if len(parts) == 0 {
		parts = append(parts, openai.ChatCompletionContentPartUnionParam{
			OfText: &openai.ChatCompletionContentPartTextParam{Text: "(empty message)"},
		})
	}
	return parts, nil
}

// assistantMessage converts an assistant message: text parts join into
// the content string, tool calls become tool_calls entries, and
// reasoning goes back as reasoning_content where the server documents
// that input (sendsReasoningBack), and is dropped elsewhere. There every
// message carries the field, one space when the answer had none: DeepSeek
// and Kimi refuse a message without it, and LiteLLM treats "" as missing
// there. Reasoning another vendor signed is its own and stays out. ok is false when nothing sendable remains (no
// text, no calls): the caller skips the message rather than emitting
// `{"role":"assistant"}`, which the API rejects.
func assistantMessage(msg core.Message, reasoningBack bool) (openai.ChatCompletionMessageParamUnion, bool) {
	am := &openai.ChatCompletionAssistantMessageParam{}
	var sb, reasoning strings.Builder
	for _, part := range msg.Content {
		switch p := part.(type) {
		case core.TextPart:
			sb.WriteString(p.Text)
		case core.ReasoningPart:
			if p.Signature == "" {
				reasoning.WriteString(p.Text)
			}
		case core.ToolCallPart:
			// Arguments are a string on this wire, but servers decode
			// it as a JSON object (vLLM and llama.cpp do so to fill the
			// chat template) and refuse the request when they cannot:
			// nil args, arguments the model cut short or wrote as bad
			// JSON go back as {}, as on the other adapters. The call's
			// error result says what was wrong with them.
			am.ToolCalls = append(am.ToolCalls, openai.ChatCompletionMessageToolCallParam{
				ID: p.ID,
				Function: openai.ChatCompletionMessageToolCallFunctionParam{
					Name:      p.Name,
					Arguments: string(adapterkit.ObjectArgs(p.Args)),
				},
			})
		}
	}
	if sb.Len() > 0 {
		am.Content = openai.ChatCompletionAssistantMessageParamContentUnion{OfString: openai.String(sb.String())}
	}
	if sb.Len() == 0 && len(am.ToolCalls) == 0 {
		return openai.ChatCompletionMessageParamUnion{}, false
	}
	if reasoningBack {
		am.SetExtraFields(map[string]any{"reasoning_content": cmp.Or(reasoning.String(), " ")})
	}
	return openai.ChatCompletionMessageParamUnion{OfAssistant: am}, true
}

// convertTool converts a ToolDef to the SDK's tool type. Requests share
// what it returns (adapterkit.ToolCache).
func convertTool(t *core.ToolDef) openai.ChatCompletionToolParam {
	fn := shared.FunctionDefinitionParam{Name: t.Name}
	if t.Description != "" {
		fn.Description = openai.String(t.Description)
	}
	if t.InputSchema != nil {
		fn.Parameters = shared.FunctionParameters(adapterkit.SchemaMap(t.InputSchema))
	}
	return openai.ChatCompletionToolParam{Function: fn}
}

// ending says what a finish_reason means for the message it ends.
type ending int

const (
	endWhole     ending = iota // finished, or cut by the token limit: the loop decides
	endAbandoned               // stopped by a filter: its text stays, its calls must not run
	endBroken                  // the server failed: no answer at all
)

// mapFinish converts the wire finish_reason to weft's StopReason. raw
// is the vendor's word (ModelFinish.Raw) whenever the mapping is
// approximate, so callers can see "content_filter" and friends without
// a tap.
func mapFinish(reason string, hasCalls bool) (stop core.StopReason, raw string, end ending) {
	switch reason {
	case "stop":
		return core.StopEndTurn, "", endWhole
	case "tool_calls":
		return core.StopToolCalls, "", endWhole
	case "length":
		return core.StopMaxTokens, "", endWhole
	case "model_context_window_exceeded": // z.ai
		return core.StopMaxTokens, reason, endWhole
	case "content_filter", "sensitive": // sensitive is z.ai's word
		// A filter took content out of the message.
		return core.StopEndTurn, reason, endAbandoned
	case "network_error", // z.ai
		"insufficient_system_resource", "aborted", // DeepSeek
		"error": // OpenRouter
		return "", reason, endBroken
	case "":
		// Compatible servers may omit it; buffered calls are the truth.
		if hasCalls {
			return core.StopToolCalls, "", endWhole
		}
		return core.StopEndTurn, "", endWhole
	default:
		// function_call (deprecated) and a compatible server's own
		// words: the calls it sent still run.
		return core.StopEndTurn, reason, endWhole
	}
}

// toUsage maps the final chunk's usage, including the detail splits
// when the server sends them: prompt tokens read from and written to a
// cache, and reasoning completion tokens, are reporting subsets of the
// totals, never added to them. The detail objects are plain values — absent
// on compat-gateway chunks, their fields decode as zero.
func toUsage(u openai.CompletionUsage) core.Usage {
	return core.Usage{
		InputTokens:       u.PromptTokens,
		OutputTokens:      u.CompletionTokens,
		CachedInputTokens: u.PromptTokensDetails.CachedTokens,
		CacheWriteTokens:  cacheWrite(u),
		ReasoningTokens:   u.CompletionTokensDetails.ReasoningTokens,
	}
}

// cacheWrite is the prompt tokens the server wrote to its cache:
// prompt_tokens_details.cache_write_tokens (OpenAI, OpenRouter, Kimi),
// which the SDK has no field for. It is a part of prompt_tokens, so it is
// held to that range, and what is no whole number reads as none. OpenAI's
// count may overlap cached_tokens.
func cacheWrite(u openai.CompletionUsage) int64 {
	var n int64
	raw := u.PromptTokensDetails.JSON.ExtraFields["cache_write_tokens"].Raw()
	if raw == "" || json.Unmarshal([]byte(raw), &n) != nil {
		return 0
	}
	return max(0, min(n, u.PromptTokens))
}

package google

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/adapterkit"
	"google.golang.org/genai"
)

// contents converts the transcript and system instruction for one
// step. The ModelRequest is read-only: conversion builds fresh SDK
// values and never mutates req.Messages or req.Tools.
func (m *model) contents(req core.ModelRequest) ([]*genai.Content, *genai.GenerateContentConfig, error) {
	contents := make([]*genai.Content, 0, len(req.Messages))
	for _, msg := range req.Messages {
		switch msg.Role {
		case core.RoleUser:
			parts, err := userParts(msg)
			if err != nil {
				return nil, nil, err
			}
			// A Content with zero parts serializes as {"role":"user"}
			// — the API rejects it — so a message whose every part was
			// empty text is skipped (ADR 0013's 2026-09-14 empty-content
			// rules).
			if len(parts) > 0 {
				contents = append(contents, &genai.Content{Role: "user", Parts: parts})
			}
		case core.RoleAssistant:
			// Same rule for the model role: unsigned reasoning drops and
			// can leave nothing sendable.
			if parts := modelParts(msg); len(parts) > 0 {
				if checksSignatures(m.name) {
					markFirstCall(parts)
				}
				contents = append(contents, &genai.Content{Role: "model", Parts: parts})
			}
		case core.RoleTool:
			// One step's results travel on one user content with N
			// functionResponse parts, in part order — the shape Gemini
			// documents for parallel calls; the API matches responses to
			// calls by name and position.
			parts := make([]*genai.Part, 0, len(msg.Content))
			for _, part := range msg.Content {
				tr, ok := part.(core.ToolResultPart)
				if !ok {
					continue
				}
				resp := map[string]any{"output": tr.Content}
				if tr.IsError {
					// Gemini has no is_error flag; the key is the signal.
					resp = map[string]any{"error": tr.Content}
				}
				parts = append(parts, &genai.Part{
					FunctionResponse: &genai.FunctionResponse{
						ID:       tr.CallID,
						Name:     tr.Name,
						Response: resp,
					},
				})
			}
			if len(parts) > 0 {
				contents = append(contents, &genai.Content{Role: "user", Parts: parts})
			}
		}
	}
	cfg := &genai.GenerateContentConfig{}
	if req.System != "" {
		cfg.SystemInstruction = &genai.Content{Parts: []*genai.Part{{Text: req.System}}}
	}
	// Sampling knobs: the request's RequestParams (core.Params, at the
	// agent or the run). MaxOutputTokens and Seed are int32 on the
	// wire; out-of-range values fail the call wrapping ErrUnsupported
	// rather than wrapping around (foldParams).
	if err := foldParams(cfg, req.Params); err != nil {
		return nil, nil, err
	}
	// Run-level thinking: Off disables (a zero budget is
	// Gemini's off switch), a Budget pins depth, a bare level maps to
	// Gemini's thinkingLevel. An explicit level or budget asks for
	// thought summaries back, so reasoning streams; the default sends
	// nothing and keeps the model's own behavior.
	switch {
	case req.Thinking.Level == core.ThinkOff:
		zero := int32(0)
		cfg.ThinkingConfig = &genai.ThinkingConfig{ThinkingBudget: &zero}
	case req.Thinking.Budget > 0:
		// The budget is an int32 on the wire; see MaxTokens above.
		if req.Thinking.Budget > math.MaxInt32 {
			return nil, nil, fmt.Errorf("%w: Thinking Budget %d exceeds Gemini's int32 limit", core.ErrUnsupported, req.Thinking.Budget)
		}
		b := int32(req.Thinking.Budget)
		cfg.ThinkingConfig = &genai.ThinkingConfig{ThinkingBudget: &b, IncludeThoughts: true}
	case req.Thinking.Level != core.ThinkUnset:
		cfg.ThinkingConfig = &genai.ThinkingConfig{ThinkingLevel: geminiLevel(req.Thinking.Level), IncludeThoughts: true}
	}
	// Converted per request: conversion is microseconds against the
	// network round trip, and the pointer-keyed cache this replaced
	// never evicted — an unbounded leak under a per-step ToolSource
	// (ADR 0013, 2026-09-18).
	for _, t := range req.Tools {
		cfg.Tools = append(cfg.Tools, convertTool(t))
	}
	// Tool-choice forcing: ANY is the forcing mode, with
	// allowedFunctionNames narrowing it to the named tool; NONE forbids
	// calls while the declarations stay advertised. This is a different
	// knob from the sequential hint — that gap stays declared (ADR
	// 0013). The zero config sends nothing, and so does a choice with
	// no catalog: a toolConfig without tools is a provider 400, and the
	// loop already fails a forced choice with no tools — the guard
	// covers direct Model.Stream callers, as anthropic's does (review
	// 2026-09-24 §3).
	if len(req.Tools) > 0 {
		switch req.ToolChoice.Mode {
		case core.ToolChoiceAny:
			cfg.ToolConfig = &genai.ToolConfig{FunctionCallingConfig: &genai.FunctionCallingConfig{
				Mode: genai.FunctionCallingConfigModeAny,
			}}
		case core.ToolChoiceNamed:
			cfg.ToolConfig = &genai.ToolConfig{FunctionCallingConfig: &genai.FunctionCallingConfig{
				Mode:                 genai.FunctionCallingConfigModeAny,
				AllowedFunctionNames: []string{req.ToolChoice.Name},
			}}
		case core.ToolChoiceNone:
			cfg.ToolConfig = &genai.ToolConfig{FunctionCallingConfig: &genai.FunctionCallingConfig{
				Mode: genai.FunctionCallingConfigModeNone,
			}}
		}
	}
	// The escape hatch: ExtraBody and ExtraHeaders ride
	// per request on the SDK's own HTTPOptions — the SDK deep-merges
	// the extra map with caller-wins semantics (recursiveMapMerge),
	// the same rule the other adapters implement in middleware (ADR
	// 0013's 2026-09-22 amendment).
	if len(m.extraBody) > 0 || len(m.extraHeaders) > 0 {
		cfg.HTTPOptions = &genai.HTTPOptions{
			Headers:   m.extraHeaders,
			ExtraBody: m.extraBody,
		}
	}
	// SequentialTools has no Gemini switch (function-calling config
	// stays AUTO) — a documented gap; see ADR 0013.
	return contents, cfg, nil
}

// foldParams sends the request's sampling parameters: a knob the
// request leaves unset is not sent (the provider's default applies); a
// set pointer to 0 is a value, except MaxTokens, whose 0 sends nothing
// (Gemini reads a zero maxOutputTokens as unset). MaxOutputTokens and
// Seed are int32 on the wire: narrowing silently would wrap a large
// value into garbage, so out-of-range values fail naming the ceiling
// ("adapters document what they drop", ADR 0013).
func foldParams(cfg *genai.GenerateContentConfig, rp core.RequestParams) error {
	if rp.Temperature != nil {
		t := float32(*rp.Temperature)
		cfg.Temperature = &t
	}
	if rp.TopP != nil {
		t := float32(*rp.TopP)
		cfg.TopP = &t
	}
	if rp.MaxTokens != nil && *rp.MaxTokens > 0 {
		if int64(*rp.MaxTokens) > math.MaxInt32 {
			return fmt.Errorf("%w: MaxTokens %d exceeds Gemini's int32 limit", core.ErrUnsupported, *rp.MaxTokens)
		}
		cfg.MaxOutputTokens = int32(*rp.MaxTokens)
	}
	if len(rp.Stop) > 0 {
		cfg.StopSequences = rp.Stop
	}
	if rp.Seed != nil {
		if *rp.Seed > math.MaxInt32 || *rp.Seed < math.MinInt32 {
			return fmt.Errorf("%w: Seed %d exceeds Gemini's int32 limit", core.ErrUnsupported, *rp.Seed)
		}
		s := int32(*rp.Seed)
		cfg.Seed = &s
	}
	return nil
}

// geminiLevel maps the neutral scale onto Gemini's own; an unmapped
// level (Unset never reaches here, Off is handled by the budget switch)
// lands on medium.
func geminiLevel(l core.ThinkingLevel) genai.ThinkingLevel {
	switch l {
	case core.ThinkLow:
		return genai.ThinkingLevelLow
	case core.ThinkHigh:
		return genai.ThinkingLevelHigh
	default:
		return genai.ThinkingLevelMedium
	}
}

// userParts converts a user message: text to text parts, file parts to
// inline data (Gemini carries images, audio, and video natively) or a
// file URI. A FilePart with both or neither of Data and URL is refused
// wrapping ErrUnsupported. Empty text parts are skipped: the SDK omits
// empty text, so the part would serialize as a bare {} on the wire —
// and a message left with no parts is dropped by the caller (contents),
// where openai and anthropic keep a visible "(empty message)"
// placeholder because their APIs reject an empty content array. The
// divergence is deliberate and pinned on each side.
func userParts(msg core.Message) ([]*genai.Part, error) {
	parts := make([]*genai.Part, 0, len(msg.Content))
	for _, part := range msg.Content {
		switch p := part.(type) {
		case core.TextPart:
			if p.Text == "" {
				continue
			}
			parts = append(parts, &genai.Part{Text: p.Text})
		case core.FilePart:
			if err := adapterkit.FilePartSource(p); err != nil {
				return nil, err
			}
			if p.URL != "" {
				parts = append(parts, &genai.Part{
					FileData: &genai.FileData{FileURI: p.URL, MIMEType: p.MediaType},
				})
				continue
			}
			parts = append(parts, &genai.Part{
				InlineData: &genai.Blob{MIMEType: p.MediaType, Data: p.Data},
			})
		}
	}
	return parts, nil
}

// modelParts converts an assistant message: text, reasoning, and whole
// function calls (args arrive as raw JSON; the API takes a map).
//
// Thought signatures go back where Gemini issued them — on the same
// function call part when the turn calls tools (the API validates they
// return there), on a thought part otherwise. Each call carries its own
// recorded signature; a transcript from before per-call signatures
// (which kept the step's single signature on the ReasoningPart) falls
// back to returning that one on the first call. Only a signature Gemini
// issued goes back (ownSignature): reasoning that is unsigned, or whose
// signature is tagged with another provider — a transcript from another
// model — is dropped rather than failing the call, and a call tagged
// with another provider is sent without a signature. Signatures are
// stored base64 (see Stream); an untagged value that does not decode is
// sent as-is.
func modelParts(msg core.Message) []*genai.Part {
	var (
		parts     []*genai.Part
		hasCalls  bool
		callSigs  bool   // any call recorded its own signature
		legacy    []byte // the pre-per-call step signature, if any
		legacySet bool
	)
	for _, part := range msg.Content {
		switch p := part.(type) {
		case core.ReasoningPart:
			if sig := ownSignature(p.Signature, p.Provider); sig != "" && !legacySet {
				legacy, legacySet = decodeSignature(sig), true
			}
		case core.ToolCallPart:
			hasCalls = true
			if ownSignature(p.Signature, p.Provider) != "" {
				callSigs = true
			}
		}
	}
	for _, part := range msg.Content {
		switch p := part.(type) {
		case core.TextPart:
			if p.Text == "" {
				continue // the SDK omits empty text; a bare {} part is rejected
			}
			parts = append(parts, &genai.Part{Text: p.Text})
		case core.ReasoningPart:
			sig := ownSignature(p.Signature, p.Provider)
			if sig == "" || hasCalls {
				continue
			}
			parts = append(parts, &genai.Part{
				Text:             p.Text,
				Thought:          true,
				ThoughtSignature: decodeSignature(sig),
			})
		case core.ToolCallPart:
			args := map[string]any{}
			_ = json.Unmarshal(adapterkit.ObjectArgs(p.Args), &args)
			fc := &genai.Part{
				FunctionCall: &genai.FunctionCall{ID: p.ID, Name: p.Name, Args: args},
			}
			sig := ownSignature(p.Signature, p.Provider)
			switch {
			case sig != "":
				fc.ThoughtSignature = decodeSignature(sig)
			case legacySet && !callSigs:
				fc.ThoughtSignature = legacy
				legacySet = false // the first call returns the step's signature
			}
			parts = append(parts, fc)
		}
	}
	return parts
}

// checksSignatures reports whether the model refuses a step whose first
// function call has no thought signature: Gemini 3 and later. An alias
// without a version (gemini-flash-latest) is one of them: Google points it
// at its newest release.
func checksSignatures(name string) bool {
	_, version, ok := strings.Cut(name, "gemini-")
	if ok && strings.HasSuffix(version, "-latest") && (version[0] < '0' || version[0] > '9') {
		return true
	}
	major, _, _ := strings.Cut(version, "-")
	major, _, _ = strings.Cut(major, ".")
	n, err := strconv.Atoi(major)
	return ok && err == nil && n >= 3
}

// markFirstCall gives a step's first call the word Google documents for a
// call Gemini did not make (another model's, after a switch or a
// Fallback), when no call of the step has a signature
// (docs.cloud.google.com, thought signatures, read 2026-12-23).
func markFirstCall(parts []*genai.Part) {
	var first *genai.Part
	for _, p := range parts {
		if p.FunctionCall == nil {
			continue
		}
		if len(p.ThoughtSignature) > 0 {
			return
		}
		if first == nil {
			first = p
		}
	}
	if first != nil {
		first.ThoughtSignature = []byte("skip_thought_signature_validator")
	}
}

// ownSignature returns sig when this adapter may send it back: when
// issuer is this adapter's provider id, or empty. An opaque signature
// means something to its issuer only (core.ReasoningPart,
// core.ToolCallPart), so one tagged with another provider reads as no
// signature at all. The empty tag is the legacy rule: a transcript
// recorded before the tag existed has untagged signatures, and they
// are sent as they always were, so a session that stayed on Gemini
// keeps its thought signatures.
func ownSignature(sig, issuer string) string {
	if issuer != "" && issuer != provider {
		return ""
	}
	return sig
}

// encodeSignature renders the API's opaque signature bytes as the
// string ReasoningPart.Signature carries: base64, so a recorded
// transcript survives encoding/json (raw bytes need not be UTF-8).
func encodeSignature(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

// decodeSignature inverts encodeSignature; a value that is not base64
// (hand-written, or an untagged one from before signatures named their
// issuer) is sent as its raw bytes. Callers pass it only what
// ownSignature let through.
func decodeSignature(s string) []byte {
	if b, err := base64.StdEncoding.DecodeString(s); err == nil {
		return b
	}
	return []byte(s)
}

// convertTool converts a ToolDef to the SDK's tool declaration.
func convertTool(t *core.ToolDef) *genai.Tool {
	return &genai.Tool{
		FunctionDeclarations: []*genai.FunctionDeclaration{{
			Name:        t.Name,
			Description: t.Description,
			Parameters:  genaiSchema(t.InputSchema),
		}},
	}
}

// genaiSchema converts a core.Schema to the SDK's by JSON round trip:
// json.Marshal (which emits a foreign schema parsed with
// core.ParseSchema verbatim) then json.Unmarshal into genai.Schema, so
// every field the vendor type has is carried and every field it lacks
// — additionalProperties, oneOf, pattern, … — is dropped by the
// decoder: the same rule the hand-built mapping this replaced applied
// to AdditionalProperties alone, now per field. A Gemini limit, not a
// weft one. genai.Type is an uppercase enum, so the decoded tree is
// normalised through upperType; a decode error (a foreign schema with
// a value where a string belongs) falls back to a recursive mapping of
// the structured fields. Unconstrained nodes (type "") are unchanged:
// the API takes the empty type as "any", as before.
func genaiSchema(s *core.Schema) *genai.Schema {
	if s == nil {
		return nil
	}
	b, err := json.Marshal(s)
	if err != nil {
		// Unreachable: see adapterkit.SchemaMap.
		return &genai.Schema{}
	}
	var out genai.Schema
	if err := json.Unmarshal(b, &out); err != nil {
		return structuredGenaiSchema(s)
	}
	normalizeGenaiTypes(&out)
	return &out
}

// structuredGenaiSchema maps the structured fields alone — the fallback
// when the JSON round trip cannot decode a foreign schema into
// genai.Schema (a value where a number or boolean belongs). It maps
// every field the two types share, recursively, so a document the
// decoder rejects still contributes its whole shape, not just the top
// level; keywords genai.Schema has no field for are dropped either way.
func structuredGenaiSchema(s *core.Schema) *genai.Schema {
	if s == nil {
		return nil
	}
	out := &genai.Schema{
		Type:        genai.Type(upperType(s.Type)),
		Format:      s.Format,
		Description: s.Description,
		Required:    slices.Clone(s.Required),
	}
	if s.Items != nil {
		out.Items = structuredGenaiSchema(s.Items)
	}
	for name, p := range s.Properties {
		if out.Properties == nil {
			out.Properties = map[string]*genai.Schema{}
		}
		out.Properties[name] = structuredGenaiSchema(p)
	}
	return out
}

// normalizeGenaiTypes uppercases the type names of a decoded schema
// tree in place: JSON Schema says "string", the genai enum says
// "STRING", and every nested node needs the same fix.
func normalizeGenaiTypes(s *genai.Schema) {
	s.Type = genai.Type(upperType(string(s.Type)))
	for _, p := range s.Properties {
		normalizeGenaiTypes(p)
	}
	for _, a := range s.AnyOf {
		normalizeGenaiTypes(a)
	}
	if s.Items != nil {
		normalizeGenaiTypes(s.Items)
	}
}

func upperType(t string) string {
	up := map[string]string{
		"string": "STRING", "number": "NUMBER", "integer": "INTEGER",
		"boolean": "BOOLEAN", "array": "ARRAY", "object": "OBJECT",
	}
	if v, ok := up[t]; ok {
		return v
	}
	return t
}

// mapFinish converts the candidate's finish reason; a candidate with
// function calls is a tool step regardless (Gemini reports STOP). raw is
// the vendor's word (ModelFinish.Raw) whenever the mapping is
// approximate. discard says that the message was abandoned, not
// finished: its function calls must not run (Stream leaves them out).
func mapFinish(reason genai.FinishReason, hasCalls bool) (stop core.StopReason, raw string, discard bool) {
	switch reason {
	case genai.FinishReasonStop:
		if hasCalls {
			return core.StopToolCalls, "", false
		}
		return core.StopEndTurn, "", false
	case genai.FinishReasonMaxTokens:
		return core.StopMaxTokens, "", false
	case genai.FinishReasonUnspecified:
		// The server gave no reason: nothing says the message was cut.
		return core.StopEndTurn, string(reason), false
	default:
		// STOP is Gemini's one normal end. Every other reason says the
		// message was stopped: by a filter (SAFETY, RECITATION,
		// LANGUAGE, BLOCKLIST, PROHIBITED_CONTENT, SPII, IMAGE_…,
		// NO_IMAGE), over a call the API found invalid
		// (MALFORMED_FUNCTION_CALL, UNEXPECTED_TOOL_CALL,
		// TOO_MANY_TOOL_CALLS), or for OTHER.
		return core.StopEndTurn, string(reason), true
	}
}

// ThinkingWire names how a thinking level leaves this adapter — the
// request record's thinking.wire (docs/record-contract.md §4),
// read by the loop through the optional method convention (ADR 0013):
// the thinkingConfig field the request sets — "thinking_budget"
// (ThinkOff's zero, or a Budget), "thinking_level" (a bare level),
// "none" for the unset level. A field name, never a value.
func (m *model) ThinkingWire(t core.ThinkingConfig) string {
	switch {
	case t.Level == core.ThinkOff, t.Budget > 0:
		return "thinking_budget"
	case t.Level != core.ThinkUnset:
		return "thinking_level"
	}
	return "none"
}

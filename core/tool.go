package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
)

// ToolDef is a named, schema-described tool the model can call. Build one
// with the generic Tool constructor (or RawTool) and give it to New; the
// agent's runs call it under its options and the agent's.
//
// Its methods: With returns a copy with more options (the per-tool
// override for a tool someone else built), and Invoke calls the bare
// handler (no rule, policy or middleware: for tests and for code that
// owns the decision). Their docs are on the core type: go doc
// github.com/weftbase/weft/core.ToolDef.With (and .Invoke).
//
// A ToolDef is mutable until it is registered with New and frozen
// thereafter: New keeps a deep copy, so mutating the value that was
// passed in — or a copy returned by Agent.Tools — never reaches the
// agent or a running run.
type ToolDef struct {
	Name         string  `json:"name"`
	Description  string  `json:"description,omitempty"`
	InputSchema  *Schema `json:"input_schema,omitempty"`
	OutputSchema *Schema `json:"output_schema,omitempty"`

	// sourceFile and sourceLine locate the Tool(...) call that defined
	// this tool, for the manifest. Unexported: they are metadata, not
	// configuration.
	sourceFile string
	sourceLine int
	// sourceFunc is the runtime name of the function that called Tool:
	// its import path names the file (sourceRel, the import-path form).
	sourceFunc string

	// subagent names the child agent when this tool came from Subagent,
	// for the manifest's delegation edge, and subagentHash pins it: the
	// child's own manifest hash (Agent.treeHash), which pins its own
	// children in turn. Both empty for ordinary tools.
	subagent     string
	subagentHash string
	// child is the agent Subagent delegates to (SubagentOf), shared by
	// clones. Nil for ordinary tools.
	child *Agent
	// origin is the tools record's source chip (ADR 0028 §5): set by
	// Origin, by Subagent ("subagent", whatever its child's name), "" =
	// local.
	origin string
	// detail is the origin's identity (OriginDetail): an immutable
	// copy, shared by clones. Nil when none was given.
	detail *sourceDetail

	// Per-tool policy, set by ToolOptions. Zero values defer to the
	// agent; capSet distinguishes "no per-tool cap" from
	// MaxResultBytes(0), which removes the cap for this tool, and
	// timeoutSet does the same for Timeout(0).
	timeout    time.Duration
	timeoutSet bool
	resultCap  int
	capSet     bool
	strict     bool
	sequential bool // barrier: runs alone in its step
	approval   bool // an approval rule: a call runs only once approved
	approvals  int  // RequireApprovers: the quorum, 1 for one approver
	always     bool // AllowAlways: a person may answer for later calls too
	unasked    bool // NoApproval: calls run without asking
	// own marks a tool weft builds itself (Output's, core/seam's
	// OwnTool): the author of the agent has no approval choice to make.
	own bool
	// rule is ApprovalRule's function; nil with approval set is the
	// rule that always asks a person (RequireApproval,
	// RequireApprovers). ruleSet names the rule option applied
	// ("ApprovalRule", "RequireApproval"), so a second one in the same
	// constructor call panics naming both.
	rule    func(ctx context.Context, call ToolCallPart) Verdict
	ruleSet string
	// ruleTimeout is ApprovalRuleTimeout's bound; 0 defers to the
	// agent's, then DefaultApprovalRuleTimeout.
	ruleTimeout time.Duration
	replay      replayClass
	reconcile   ReconcileFunc
	snippet     string // PromptSnippet: composed into the system prompt
	mw          []ToolMiddleware
	// hmw is the handler's own middleware (WrapHandler): it runs
	// where the handler runs, past the approval boundary and the
	// dispatch gate.
	hmw []ToolMiddleware

	// invoke decodes args (rejecting undeclared fields when strict),
	// runs the handler, and renders the result text. RawTool handlers
	// ignore strict: they receive the raw bytes.
	invoke func(ctx context.Context, args json.RawMessage, strict bool) (string, error)
	// check decodes args as invoke does and runs nothing: whether the
	// tool would take them. Nil for a RawTool, whose handler validates
	// its own bytes.
	check func(args json.RawMessage, strict bool) error
}

// ToolOption configures one tool at definition time. The options that
// make sense at both levels — MaxResultBytes, Timeout, StrictInput — are
// PolicyOptions: on the agent they set the default for every tool, on a
// tool they override that default for the tool alone.
type ToolOption interface {
	applyTool(*ToolDef)
}

type toolOptionsOption []ToolOption

func (o toolOptionsOption) applyTool(t *ToolDef) {
	for _, opt := range o {
		if opt != nil {
			opt.applyTool(t)
		}
	}
}

// ToolOptions composes several tool options into one, applied in
// order — the Tool-defining counterpart of Options, so a package of
// policy (Timeout, MaxResultBytes, StrictInput, a WrapTools chain)
// can be named and reused:
//
//	productPolicy := core.ToolOptions(core.Timeout(5*time.Second), core.StrictInput())
//	core.Tool("lookup", "…", fn, productPolicy)
//
// Nil entries are ignored.
func ToolOptions(opts ...ToolOption) ToolOption { return toolOptionsOption(opts) }

// PolicyOption is accepted by both New and Tool. On an agent it is the
// default policy for every tool call; on a tool it overrides the
// agent's default for that tool. The manifest records both levels.
type PolicyOption interface {
	Option
	ToolOption
}

// CallPolicy is the sealed set of tool options that judge or bound one
// call, whoever made it: Timeout, ApprovalRuleTimeout, RequireApproval,
// RequireApprovers, ApprovalRule, AllowAlways and NoApproval. Each is also a ToolOption. A
// policy for a call that is not a tool's own takes this type (weft/thread's
// ToolPolicy, which sets the policy of a subagent's call), so an option
// that shapes a tool (Sequential, MaxResultBytes, StrictInput, …) does
// not compile there.
type CallPolicy interface {
	ToolOption
	callPolicy()
}

// TimeoutOption is a PolicyOption that is also a CallPolicy: Timeout
// and ApprovalRuleTimeout, accepted by New, by Tool, and wherever a
// CallPolicy is.
type TimeoutOption interface {
	PolicyOption
	CallPolicy
}

// Tool defines a tool from a plain function. In and Out are inferred from
// the handler and the input schema is reflected from In's struct tags, so
// the compiler checks the handler's shape and nothing is written twice:
//
//	type RefundInput struct {
//	    OrderID string `json:"order_id" jsonschema:"the order to refund"`
//	    Reason  string `json:"reason,omitempty"`
//	}
//
//	core.Tool("refund_order", "Refund a customer's order",
//	    func(ctx context.Context, in RefundInput) (Receipt, error) {
//	        return billing.Refund(ctx, in.OrderID, in.Reason)
//	    },
//	    core.RequireApproval(), core.Timeout(10*time.Second))
//
// Every tool says if it needs approval: RequireApproval, ApprovalRule,
// RequireApprovers, or NoApproval for one whose calls run without asking.
// Tool itself takes a tool that does not say (With can add the choice);
// New panics on it, and a run that gets one later fails with
// ErrNoApprovalChoice.
//
// What the model sees as the result is the text of a string Out, and the
// JSON encoding of any other Out. A result JSON cannot encode (a NaN) is
// a lost answer, since the handler ran: OUTCOME_UNKNOWN unless the tool is
// Idempotent. Inside the handler, CallFromContext
// reports which call is running. Trailing options set per-tool policy
// and metadata — every ToolOption: the PolicyOptions (Timeout,
// MaxResultBytes, StrictInput), Sequential, RequireApproval,
// RequireApprovers, ApprovalRule, NoApproval, PromptSnippet, Idempotent,
// IdempotentByKey, NotIdempotent, Reconcile, WrapHandler, Origin, and ToolOptions to
// compose them. ToolDef.With derives a copy with more options.
//
// The handler shape mirrors the official Go MCP SDK's AddTool[In, Out], so
// a weft tool can be exposed over MCP without an adapter layer.
//
// Name and description go to the provider as given, unchecked here, and a
// provider refuses the whole request for a name it does not take: keep to
// letters, digits, "_" and "-", at most 64. Without a description the
// model has only the name to go by.
//
// Tool panics if name is empty, fn is nil, or In is not a struct (or a
// pointer to one): providers and MCP require an object at the top level
// of a tool schema, and a scalar there would fail every real call.
func Tool[In, Out any](name, description string, fn func(ctx context.Context, in In) (Out, error), opts ...ToolOption) *ToolDef {
	if name == "" {
		panic("weft: Tool called with an empty name")
	}
	if fn == nil {
		panic(fmt.Sprintf("weft: Tool %q called with a nil handler", name))
	}
	inType := reflect.TypeOf(new(In)).Elem()
	if k := inType.Kind(); k != reflect.Struct && (k != reflect.Pointer || inType.Elem().Kind() != reflect.Struct) {
		panic(fmt.Sprintf("weft: Tool %q: input must be a struct or a pointer to one, got %s", name, k))
	}
	// The defining call site, for the manifest (ADR 0012): the caller
	// of Tool, past the framework facade's wrapper.
	file, line, caller := callerSource()
	// A string Out is sent verbatim (below), so it has no output
	// schema; everything else carries its reflected schema, which also
	// serves MCP exposition later (§7.3).
	var outSchema *Schema
	if outType := reflect.TypeOf(new(Out)).Elem(); outType != reflect.TypeOf("") {
		outSchema = outputSchema(outType)
	}
	t := &ToolDef{
		Name:         name,
		Description:  description,
		InputSchema:  inputSchema(inType),
		OutputSchema: outSchema,
		sourceFile:   file,
		sourceLine:   line,
		sourceFunc:   caller,
		invoke: func(ctx context.Context, args json.RawMessage, strict bool) (string, error) {
			in, err := decodeInput[In](name, args, strict)
			if err != nil {
				return "", err
			}
			out, err := fn(ctx, in)
			if err != nil {
				return "", err
			}
			if s, ok := any(out).(string); ok {
				return s, nil
			}
			b, err := json.Marshal(out)
			if err != nil {
				return "", &encodeError{err}
			}
			return string(b), nil
		},
		check: func(args json.RawMessage, strict bool) error {
			_, err := decodeInput[In](name, args, strict)
			return err
		},
	}
	for _, o := range opts {
		if o != nil {
			o.applyTool(t)
		}
	}
	t.checkApproval()
	return t
}

// encodeError is a result the handler gave with no error and JSON cannot
// hold (a NaN, a channel): the handler ran, so the call lost its answer
// (ErrOutcomeUnknown) and did not fail.
type encodeError struct{ err error }

func (e *encodeError) Error() string { return "its result could not be encoded: " + e.err.Error() }
func (e *encodeError) Unwrap() []error {
	return []error{ErrOutcomeUnknown, e.err}
}

// decodeInput unmarshals the model's arguments into In. Empty or null
// arguments decode as the empty object, so a tool with no required
// fields accepts a bare call. The arguments must be exactly one JSON
// value: trailing data after it — a second object, stray bytes — is a
// failure, not something to decode and ignore. Failures wrap
// ErrInvalidToolInput and name the offending field in the schema's own
// vocabulary, so the model can map the error back to the schema it was
// shown.
func decodeInput[In any](name string, args json.RawMessage, strict bool) (In, error) {
	var in In
	if len(bytes.TrimSpace(args)) == 0 || string(bytes.TrimSpace(args)) == "null" {
		args = json.RawMessage("{}")
	}
	if !strict {
		// Good arguments, the common case, take one pass. The copy is for
		// an UnmarshalJSON of In's, which must not get the transcript's
		// bytes.
		err := json.Unmarshal(bytes.Clone(args), &in)
		if err == nil {
			return in, nil
		}
		if json.Valid(args) {
			// Never read twice: an UnmarshalJSON may do something once.
			return in, invalidInput(name, describeDecodeError(err, inputSchema(reflect.TypeFor[In]())), decodeErrorKind(err, false))
		}
		// Not JSON, so nothing of it was read: below, for its error.
		in = *new(In)
	}
	dec := json.NewDecoder(bytes.NewReader(args))
	if strict {
		dec.DisallowUnknownFields()
	}
	if err := dec.Decode(&in); err != nil {
		// The advertised schema is the vocabulary the error speaks in;
		// deriving it here, on the failure path only, keeps the hot
		// path free of reflection (inputSchema is what Tool used at
		// construction, so the two cannot disagree).
		return in, invalidInput(name, describeDecodeError(err, inputSchema(reflect.TypeFor[In]())), decodeErrorKind(err, strict))
	}
	var extra json.RawMessage
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return in, invalidInput(name, "trailing data after the JSON arguments", inputErrorSyntax)
	}
	return in, nil
}

// The weft.tool.input_error values (record contract §3): which rule
// an INVALID_INPUT result broke. The error.type stays the ToolError's
// code, INVALID_INPUT; this attribute says why, so a reader tells a
// StrictInput refusal from a schema mismatch without reading the
// result text.
const (
	inputErrorSyntax = "syntax" // not one JSON value: malformed, truncated, a key written twice, or trailing data
	inputErrorSchema = "schema" // a value of the wrong type or shape for the schema, or a declared key in another case
	inputErrorStrict = "strict" // an argument field the schema does not declare, under StrictInput
)

// decodeErrorKind classifies a decode failure for weft.tool.input_error:
// the rules describeDecodeError words, by the same tests.
func decodeErrorKind(err error, strict bool) string {
	var syntaxErr *json.SyntaxError
	switch {
	case errors.As(err, &syntaxErr), errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, io.EOF):
		return inputErrorSyntax
	case strict && strings.HasPrefix(err.Error(), "json: unknown field "):
		return inputErrorStrict
	}
	return inputErrorSchema
}

// inputError is an INVALID_INPUT result's cause, typed so the observer
// reads which rule failed (weft.tool.input_error) without matching
// text. It reads and matches as ErrInvalidToolInput — Error is the
// sentinel's text and Unwrap returns it — so errors.Is, middleware and
// audit logs see what they saw before the kind existed.
type inputError struct{ kind string }

func (e *inputError) Error() string { return ErrInvalidToolInput.Error() }
func (e *inputError) Unwrap() error { return ErrInvalidToolInput }

// inputErrorKind names the weft.tool.input_error of a tool error, ""
// when it is not an INVALID_INPUT failure the loop decoded.
func inputErrorKind(err error) string {
	if ie, ok := errors.AsType[*inputError](err); ok {
		return ie.kind
	}
	return ""
}

// Codes the loop renders its own tool failures with — model-visible
// contract (ADR 0002, "tool errors have codes"), exported so external
// policy middleware can produce the same wire strings without
// duplicating them, the same class of constant as SchemaVersion.
const (
	// CodeInvalidInput marks tool arguments that do not decode into
	// the tool's input struct; the message names the field in the
	// schema's own vocabulary.
	CodeInvalidInput = "INVALID_INPUT"
	// CodeNoSuchTool marks a call naming a tool the agent does not
	// have.
	CodeNoSuchTool = "NO_SUCH_TOOL"
	// CodeDenied marks a call a resume denied (DenyToolCall), an
	// approval rule refused (AutoDeny) or a policy middleware refused
	// (a *ToolError with this code): to the model, a refused call is a
	// refused call, whoever refused it (ADR 0007).
	CodeDenied = "DENIED"
)

// invalidInput is the ErrInvalidToolInput failure as the model sees it:
// a coded ToolError whose cause is the sentinel, so errors.Is still
// matches and the result reads `INVALID_INPUT: tool "x": field "days":
// expected integer, got string`.
// kind is the rule it broke, carried on the cause (inputError) for the
// observer's weft.tool.input_error.
func invalidInput(name, detail, kind string) error {
	return &ToolError{Code: CodeInvalidInput, Message: fmt.Sprintf("tool %q: %s", name, detail), Err: &inputError{kind: kind}}
}

// NoSuchTool is the failure of a call naming a tool the agent does not
// have, as the loop answers it: a *ToolError coded CodeNoSuchTool,
// wrapping ErrNoSuchTool, whose text — `NO_SUCH_TOOL: no tool named
// "x"` — is the result the model reads (rule 5's pinned bytes). A caller
// that dispatches calls itself (seam.ReturnCalls) answers an unknown one with
// it, so the model reads the same text either way.
func NoSuchTool(name string) error {
	return &ToolError{Code: CodeNoSuchTool, Message: fmt.Sprintf("no tool named %q", name), Err: ErrNoSuchTool}
}

// describeDecodeError renders an encoding/json failure in schema terms:
// the JSON field name, the expected schema type, and what arrived. The
// expected type is read from the schema the tool advertises (schema is
// the tool's input schema; nil is tolerated), walked along the error's
// field path, so the message can never name a type the model was not
// shown — a `,string` integer says "expected string", the quoted wire
// form, not the Go kind behind it. The Go-type mapping is the fallback
// for a path the walk cannot resolve.
func describeDecodeError(err error, schema *Schema) string {
	var typeErr *json.UnmarshalTypeError
	if errors.As(err, &typeErr) {
		want, ok := advertisedType(schema, typeErr.Field)
		if !ok {
			want = schemaTypeName(typeErr.Type)
		}
		if typeErr.Field == "" {
			return fmt.Sprintf("expected %s at the top level, got %s", want, typeErr.Value)
		}
		return fmt.Sprintf("field %q: expected %s, got %s", typeErr.Field, want, typeErr.Value)
	}
	var syntaxErr *json.SyntaxError
	if errors.As(err, &syntaxErr) {
		return fmt.Sprintf("invalid JSON at offset %d: %s", syntaxErr.Offset, syntaxErr.Error())
	}
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		return "invalid JSON: unexpected end of input"
	}
	// Current toolchains report a ",string" mismatch as an
	// UnmarshalTypeError (handled above, through the schema walk);
	// older ones render a plain error with no field name and the Go
	// type inside the quotes. Say the schema's word either way.
	if strings.HasPrefix(err.Error(), "json: invalid use of ,string struct tag") {
		return `expected string: a ",string" field's value must arrive inside quotes`
	}
	// encoding/json reports an undeclared field as a plain error:
	// `json: unknown field "name"`.
	if rest, ok := strings.CutPrefix(err.Error(), "json: unknown field "); ok {
		if field, uerr := strconv.Unquote(rest); uerr == nil {
			return fmt.Sprintf("unknown field %q: not in the schema", field)
		}
		return fmt.Sprintf("unknown field %s: not in the schema", rest)
	}
	return err.Error()
}

// advertisedType walks the advertised schema along an
// UnmarshalTypeError's field path and reports the leaf's advertised
// type. The path is dotted JSON names; depending on the toolchain it
// may also carry array indices and map keys ("items.0.qty",
// "meta.k.when"), so a segment that is not a property of an array or
// map schema is taken as that index or key and the walk descends into
// Items or AdditionalProperties. Some toolchains omit map keys from
// the path entirely ("meta.when" for an error under meta["k"]); there
// the segment is first tried as a property of the map's value schema
// before being taken as a key. ok is false when the schema is nil,
// the path does not resolve, or the leaf has no type (an unconstrained
// value).
func advertisedType(s *Schema, field string) (string, bool) {
	if s == nil {
		return "", false
	}
	if field != "" {
		for _, seg := range strings.Split(field, ".") {
			switch {
			case s.Properties[seg] != nil:
				s = s.Properties[seg]
			case s.Items != nil:
				s = s.Items // seg is an array index
			case s.AdditionalProperties != nil:
				// seg is a map key, or the key was omitted from the
				// path and seg names a property of the value schema.
				if p := s.AdditionalProperties.Properties[seg]; p != nil {
					s = p
				} else {
					s = s.AdditionalProperties
				}
			default:
				return "", false
			}
		}
	}
	if s.Type == "" {
		return "", false
	}
	return s.Type, true
}

// schemaTypeName names the JSON Schema type the tool's schema advertises
// for a Go type — derived through the same mapping schemaFor uses, so a
// decode error can never name a type the advertised schema lacks ([]byte
// says "string", time.Time says "string"). It is the fallback when
// advertisedType cannot resolve the error's path.
func schemaTypeName(t reflect.Type) string {
	if t == nil {
		return "value"
	}
	s := schemaFor(t)
	if s.Type == "" {
		return "value"
	}
	return s.Type
}

// RawTool defines a tool from an explicit schema instead of reflection —
// for tools defined outside Go source: plugin manifests, MCP remotes,
// gateways. fn receives the model's raw JSON arguments verbatim: no
// unmarshalling — validation belongs to fn, and StrictInput has no
// effect. Only arguments with look-alike keys or data after them are
// refused, for every tool: a key written twice in one object, or one that
// differs only by case from a property schema declares, is an
// ErrInvalidToolInput result naming the key. (A level schema describes
// only by a keyword Schema has no field for, such as $ref, declares no
// property here.) Other arguments that are not JSON reach fn too: in
// a run as the model wrote them, in a session as a JSON string of that
// text (a journal holds JSON only). A nil schema becomes the empty object
// schema, so the tool accepts any object input. Panics match Tool: empty
// name, nil fn. The manifest records no source line (the definition is
// not in Go source). Trailing options set per-tool policy as for Tool,
// the approval choice every tool needs included.
func RawTool(name, description string, schema *Schema, fn func(ctx context.Context, args json.RawMessage) (string, error), opts ...ToolOption) *ToolDef {
	if name == "" {
		panic("weft: RawTool called with an empty name")
	}
	if fn == nil {
		panic(fmt.Sprintf("weft: RawTool %q called with a nil handler", name))
	}
	if schema == nil {
		schema = &Schema{Type: "object"}
	}
	t := &ToolDef{
		Name:        name,
		Description: description,
		InputSchema: schema,
		invoke: func(ctx context.Context, args json.RawMessage, _ bool) (string, error) {
			return fn(ctx, args)
		},
	}
	for _, o := range opts {
		if o != nil {
			o.applyTool(t)
		}
	}
	t.checkApproval()
	return t
}

// Invoke is the raw handler call: no approval rule, no policy, no
// middleware, no timeout. The tool's approval rule (RequireApproval,
// ApprovalRule) is not asked, its WrapHandler and the agent's WrapTools
// do not run, its Timeout does not bound the call, MaxResultBytes does
// not cut the result, and a panic in the handler is not contained. It
// is for tests and for code that owns the decision; a call an agent
// should judge goes through a run (Generate, Stream). core/seam's
// InvokeAs is the same raw call with a served Call on its context.
//
// Invoke unmarshals args into the handler's input type (applying the
// tool's own StrictInput setting), calls the handler, and returns the
// result text the model would see (a string output verbatim, anything
// else JSON-encoded). A decode failure returns an error wrapping
// ErrInvalidToolInput.
func (t *ToolDef) Invoke(ctx context.Context, args json.RawMessage) (string, error) {
	if err := checkArgs(t, args); err != nil {
		return "", err
	}
	return t.invoke(ctx, args, t.strict)
}

// With returns a copy of the tool with opts applied after the options
// it was built with; t itself is unchanged, and so is every agent it
// was given to. Any ToolOption is legal, and the last option wins as in
// the constructor: a Timeout, a class (Idempotent, IdempotentByKey, NotIdempotent) or
// an Origin replaces the tool's, WrapTools and WrapHandler add
// middleware inside the tool's own, and an approval rule (ApprovalRule,
// RequireApproval) replaces the tool's rule, keeping its
// RequireApprovers quorum. NoApproval takes the tool's approval away, rule
// and quorum, and an approval option takes its NoApproval away. An approval rule, or a RequireApprovers above
// one, also takes away the tool's AllowAlways, unless the same With gives
// it again. Two approval rules in one With call panic,
// as in one constructor call. A copy of a Subagent tool is checked as
// Subagent checks its options (it panics when made IdempotentByKey, or
// Idempotent over a child that is not). It is the per-tool override for
// tools someone else built (weft/mcp's imported tools, say):
//
//	gated := lookup.With(weft.RequireApproval()) // lookup is unchanged
//
// With is safe for concurrent use: it reads t and writes only the copy.
// Nil options are ignored; With panics on a nil t.
func (t *ToolDef) With(opts ...ToolOption) *ToolDef {
	if t == nil {
		panic("weft: With called on a nil *ToolDef")
	}
	c := t.clone()
	// A rule given here replaces the tool's (the last option wins);
	// two in this call still panic, as two in one constructor call do.
	c.ruleSet = ""
	always := c.always
	c.always = false
	c.approval, c.unasked = false, false // what this call chooses
	for _, o := range opts {
		if o != nil {
			o.applyTool(c)
		}
	}
	switch {
	case c.unasked && !c.approval:
		c.rule, c.approvals = nil, 0
	case !c.approval:
		c.approval, c.unasked = t.approval, t.unasked
	}
	// A new rule or a quorum was chosen without the tool's AllowAlways.
	c.always = c.always || always && c.ruleSet == "" && c.approvals <= 1 && c.approval
	c.checkApproval()
	if c.child != nil {
		checkSubagentClass(c)
	}
	return c
}

// clone returns a deep copy of the definition: the struct, its
// middleware slice, and the schema trees. The invoke closure is shared,
// which is safe — it is a value that captures only the handler and the
// tool's name.
func (t *ToolDef) clone() *ToolDef {
	c := *t
	c.InputSchema = cloneSchema(t.InputSchema)
	c.OutputSchema = cloneSchema(t.OutputSchema)
	c.mw = slices.Clone(t.mw)
	c.hmw = slices.Clone(t.hmw)
	return &c
}

// cloneSchema deep-copies a schema tree: the node, its Required list,
// its Items and AdditionalProperties subtrees, its Properties map, and
// the parsed bytes of a foreign schema (ParseSchema), so the copy still
// marshals verbatim.
func cloneSchema(s *Schema) *Schema {
	if s == nil {
		return nil
	}
	c := *s
	c.raw = bytes.Clone(s.raw)
	c.Required = slices.Clone(s.Required)
	c.Items = cloneSchema(s.Items)
	c.AdditionalProperties = cloneSchema(s.AdditionalProperties)
	if s.Properties != nil {
		c.Properties = make(map[string]*Schema, len(s.Properties))
		for k, v := range s.Properties {
			c.Properties[k] = cloneSchema(v)
		}
	}
	return &c
}

// apply registers the tool as a New option. Duplicate names and a nil
// tool panic at construction time — fail loud, fail early; a nil used
// to be skipped silently while the runtime snapshot path fails the run
// with ErrNilTool for the same mistake (review 2026-09-24 §3). The
// agent stores a deep copy, freezing the definition: later mutations of
// the caller's value cannot reach it. That the tool says if it needs
// approval New checks once it has every tool, so it names them all.
func (t *ToolDef) apply(a *Agent) {
	if t == nil {
		panic("weft: nil *ToolDef passed to New")
	}
	if _, dup := a.tools[t.Name]; dup {
		panic(fmt.Sprintf("weft: duplicate tool name %q", t.Name))
	}
	def := t.clone()
	a.tools[def.Name] = def
	a.toolList = append(a.toolList, def)
}

type toolsOption []*ToolDef

func (o toolsOption) apply(a *Agent) {
	for _, t := range o {
		t.apply(a)
	}
}

// Tools passes a slice of tools to New as one option, in order, as if
// each were passed on its own (weft/mcp's Tools returns such a slice):
//
//	agt := weft.New(model, lookup, weft.Tools(mcpTools...))
//
// It checks what New checks of a tool: a nil tool, a name another
// tool of the agent already has, or a tool that does not say if it needs
// approval (NoApproval, RequireApproval, …) panics at New. Tools() adds nothing.
func Tools(tools ...*ToolDef) Option { return toolsOption(tools) }

// Timeout bounds one tool call. On the agent it is the default for
// every tool without its own; Timeout(0) there is the default, no
// bound. On a tool it is that tool's deadline, and Timeout(0) on a tool
// removes the agent's default for that tool alone (the timeout analogue
// of MaxResultBytes(0)). A negative d panics. The handler's ctx carries the deadline; when it expires
// the loop records an error result the model sees and moves on,
// abandoning the handler's goroutine — handlers must honour ctx to
// release their resources. The result reads "tool X timed out after
// 10s" for an Idempotent tool or a handler that never started; any other
// tool's handler may still complete, so its call reads "OUTCOME_UNKNOWN:
// tool "X" did not answer within 10s; …" (ADR 0032). An abandoned
// handler dispatches no new calls: its CallTool (core/seam) fails with
// ErrNotDispatched from then on. Without any
// Timeout only the run's ctx bounds a call; in a weft/thread session such
// a call has 5 minutes.
func Timeout(d time.Duration) TimeoutOption {
	if d < 0 {
		refuseValue("Timeout(%v): a deadline cannot be negative; 0 means none", d)
	}
	return timeoutOption{d}
}

type timeoutOption struct{ d time.Duration }

func (timeoutOption) callPolicy() {}

func (o timeoutOption) apply(a *Agent) { a.toolTimeout = o.d }

func (o timeoutOption) applyTool(t *ToolDef) { t.timeout, t.timeoutSet = o.d, true }

// StrictInput rejects tool arguments that carry fields the input struct
// does not declare, as an ErrInvalidToolInput result naming the field.
// (A key written twice, and one that differs only by case from a declared
// one, are refused of every tool, with or without it.)
// The default is lenient — undeclared fields are ignored, the
// encoding/json default — because models routinely add stray keys and
// a rejection costs a round trip, not accuracy. Use it where an
// ignored field would be a silent misinterpretation of the call. On the
// agent it applies to every tool; on a tool to that tool alone. RawTool
// handlers are unaffected: they receive the raw arguments.
func StrictInput() PolicyOption { return strictOption{} }

type strictOption struct{}

func (strictOption) apply(a *Agent)       { a.strict = true }
func (strictOption) applyTool(t *ToolDef) { t.strict = true }

// ToolCaller is one link of the tool-call chain: it takes a call and
// returns the result text the model will see, or an error. The
// innermost caller decodes the arguments and runs the handler; every
// ToolMiddleware wraps one.
type ToolCaller func(ctx context.Context, call ToolCallPart) (string, error)

// ToolMiddleware wraps a ToolCaller, the chi shape: it may act before
// next (deny, decorate ctx, log), after it (map errors, audit), or
// instead of it. Panic containment stays outside the chain — a panic in
// middleware is still a tool error result, never a run error.
type ToolMiddleware func(next ToolCaller) ToolCaller

type wrapToolsOption []ToolMiddleware

func (o wrapToolsOption) apply(a *Agent) {
	for _, m := range o {
		if m != nil {
			a.toolMW = append(a.toolMW, m)
		}
	}
}

func (o wrapToolsOption) applyTool(t *ToolDef) {
	for _, m := range o {
		if m != nil {
			t.mw = append(t.mw, m)
		}
	}
}

// WrapTools installs tool middleware. On the agent it wraps every tool
// call the agent dispatches (ToolDef.Invoke excepted); on a tool it wraps
// that tool alone, inside the agent's chain: agent middleware → tool
// middleware → decode → handler. The first middleware listed is the
// outermost, so WrapTools(a, b) runs a(b(call)), and successive
// WrapTools options append inward. Middleware sees CallFromContext and
// may decorate ctx for the handler (see ExampleWrapTools_context); it
// returns the result text or an error — a *ToolError to give the
// model a code. Every error a middleware returns is the call's result:
// one wrapping ErrApprovalRequired too (a call waits for a person only
// through the tool's approval rule, ApprovalRule or RequireApproval,
// or the run's park rule). The reference set is in package mw: Audit,
// MapErrors. Refusing a call is the tool's ApprovalRule answering
// AutoDeny, not a middleware. Nil entries are ignored.
func WrapTools(mw ...ToolMiddleware) PolicyOption { return wrapToolsOption(mw) }

type wrapHandlerOption []ToolMiddleware

func (o wrapHandlerOption) applyTool(t *ToolDef) {
	for _, m := range o {
		if m != nil {
			t.hmw = append(t.hmw, m)
		}
	}
}

// WrapHandler installs middleware on the tool's handler side of the
// chain: agent middleware → tool middleware (WrapTools) → the approval
// boundary (RequireApproval, the run's park rule) → the dispatch gate
// (a durable engine's, core/seam's ServeCallGated) → handler middleware
// → decode → handler. A handler middleware is reached only by a call
// that is allowed to start, and it is the handler as far as the run is
// concerned: what it does counts as the call's effect — its panic is
// the handler's, and a call of a tool that is not Idempotent cut off
// in it has an unknown outcome. It may answer the call instead of next
// (to delegate the call elsewhere, say). The first listed is the
// outermost; successive WrapHandler
// options append inward. The manifest lists them after the tool's
// WrapTools middleware. Invoke runs the handler alone, without them.
// Nil entries are ignored.
func WrapHandler(mw ...ToolMiddleware) ToolOption { return wrapHandlerOption(mw) }

type snippetOption struct{ text string }

func (o snippetOption) applyTool(t *ToolDef) { t.snippet = o.text }

// PromptSnippet attaches system-prompt lines to a tool. The loop appends
// the snippets of the tools it advertises to the agent's Instructions
// for every model call — one paragraph per tool, in registration order,
// separated by blank lines — so usage rules live with the tool instead
// of in a central prompt that drifts as the set grows. Empty snippets
// add nothing. The manifest records the snippet.
func PromptSnippet(text string) ToolOption { return snippetOption{text} }

type ruleOption struct {
	fn func(ctx context.Context, call ToolCallPart) Verdict
}

func (ruleOption) callPolicy() {}

// name is the option's name, as a panic over two rules reads it.
func (o ruleOption) name() string {
	if o.fn == nil {
		return "RequireApproval"
	}
	return "ApprovalRule"
}

func (o ruleOption) applyTool(t *ToolDef) {
	if t.ruleSet != "" {
		panic(fmt.Sprintf("weft: tool %q has two approval rules (%s, %s): a tool has one", t.Name, t.ruleSet, o.name()))
	}
	t.ruleSet, t.approval, t.rule = o.name(), true, o.fn
	t.approvals = max(t.approvals, 1)
}

// DefaultApprovalRuleTimeout is how long an approval rule
// (ApprovalRule) may take to answer when neither its tool nor its agent
// sets ApprovalRuleTimeout.
const DefaultApprovalRuleTimeout = 10 * time.Second

// ApprovalRuleTimeout bounds how long an approval rule (ApprovalRule)
// may take to answer one call. On a tool it is that tool's rule's bound;
// on the agent it is the bound of every rule whose tool sets none. 0
// leaves the bound to the agent, then to DefaultApprovalRuleTimeout; a
// negative d panics. The rule's ctx ends at the bound (a rule must honour
// it: one that never returns leaves its goroutine behind), and a rule still
// deciding then counts as AskApprover: the call waits for a person (in
// a durable session the rule's timeout is recorded beside the wait). A
// durable session's push budget (weft/thread WakeBudget) reserves the
// bound for every call whose rule it asks.
func ApprovalRuleTimeout(d time.Duration) TimeoutOption {
	if d < 0 {
		panic(fmt.Sprintf("weft: ApprovalRuleTimeout(%v): a bound is not negative", d))
	}
	return ruleTimeoutOption{d}
}

type ruleTimeoutOption struct{ d time.Duration }

func (ruleTimeoutOption) callPolicy() {}

func (o ruleTimeoutOption) apply(a *Agent)       { a.ruleTimeout = o.d }
func (o ruleTimeoutOption) applyTool(t *ToolDef) { t.ruleTimeout = o.d }

// ruleBound is how long def's approval rule may take: the tool's
// ApprovalRuleTimeout, else the agent's, else
// DefaultApprovalRuleTimeout.
func (a *Agent) ruleBound(def *ToolDef) time.Duration {
	switch {
	case def != nil && def.ruleTimeout > 0:
		return def.ruleTimeout
	case a.ruleTimeout > 0:
		return a.ruleTimeout
	}
	return DefaultApprovalRuleTimeout
}

// ApprovalRule gives the tool its approval rule: fn judges each call
// the model makes of it, before anything of the call runs, and answers
// with a Verdict. AutoApprove runs the call with Call.Approved set;
// AutoDeny refuses it, and the model reads the refusal as it reads a
// person's DenyToolCall ("DENIED: <reason>"); AskApprover leaves it to
// a person: the call waits (ToolApprovalRequested, then
// RunResult.ToolApprovals), as under RequireApproval. Only AskApprover
// asks a person, so only it emits ToolApprovalRequested.
//
//	weft.Tool("refund", "Refund an order", doRefund,
//		weft.ApprovalRule(func(ctx context.Context, call weft.ToolCallPart) weft.Verdict {
//			var in struct{ Amount float64 }
//			if err := json.Unmarshal(call.Args, &in); err != nil {
//				return weft.AskApprover()
//			}
//			if in.Amount < 20 {
//				return weft.AutoApprove()
//			}
//			return weft.AskApprover()
//		}))
//
// fn reads the model's call as written: its ID, Name and Args, before
// the arguments are decoded, so arguments the tool would refuse reach
// it too. Only a call with look-alike keys never does (a key written
// twice in one object, or one that differs only by case from a declared
// one): it is refused before the rule, so a rule that decodes into a map
// reads what the handler reads. It is asked once per call, where the call would run, and its
// verdict is final for that call: a resume does not ask again, and a
// person's decision is never put back to it (an edited call is not
// re-judged; hard limits belong in the handler). The calls of one step
// are judged at once, each on its own goroutine, so fn must be safe for
// concurrent use, and no verdict knows of the others: five calls of 200
// each pass a rule that allows 500, 1000 in all. A limit over several
// calls belongs in the handler, or in the system it calls, where the
// amount is reserved. fn should honour ctx: it ends at the rule's bound
// (ApprovalRuleTimeout, DefaultApprovalRuleTimeout when none is set) or
// when the run ends. A rule that panics, or that has not answered by the
// time ctx ends, counts as AskApprover: the call waits for a person (the
// panic is logged at Warn) and a late answer is dropped. A rule that
// ignores ctx and never returns is not stopped: its goroutine stays
// behind after the bound, for the life of the process. In a durable
// session (weft/thread) a rule's verdict is recorded with the call, as
// the audit's "rule" channel, and a rule that panicked or timed out
// leaves the call to a person even where a session allow grant would
// match it.
//
// ctx carries what a tool handler's context carries about its run: the
// run's metadata (MetadataFromContext: WithMetadata's and the run's
// Metadata options; in a durable session, the session's and the turn's
// identity and the Storage's metadata), and in weft/thread the session
// (thread.SessionFromContext). A rule deciding "may this user refund"
// reads the user there. It carries no Call: the call is fn's argument,
// and it has no approval or idempotency key yet.
//
// A rule also judges the calls served outside a model step (weft/mcp's
// AddAgent, an engine's core/seam dispatch) but never a ToolDef.Invoke,
// the raw handler call: AutoApprove runs the call (with Call.Approved
// set), AutoDeny returns the refusal as the call's error,
// AskApprover returns an error wrapping ErrApprovalRequired.
//
// A tool has one approval rule: ApprovalRule and RequireApproval, or
// two ApprovalRule options, in one constructor call panic. A different
// rule per agent is a constructor parameter. ApprovalRule panics on a
// nil fn.
func ApprovalRule(fn func(ctx context.Context, call ToolCallPart) Verdict) CallPolicy {
	if fn == nil {
		panic("weft: ApprovalRule called with a nil rule")
	}
	return ruleOption{fn}
}

// RequireApproval is the approval rule that always asks a person: the
// call never runs without a Decision. When the model calls it the call
// emits ToolApprovalRequested instead of ToolStart, the loop executes
// the step's other tools, then ends the run successfully with the call
// on RunResult.ToolApprovals (and RunFinish.ToolApprovals) and no
// result in the transcript. Resume with one Decision per waiting call:
//
//	res, _ := agt.Generate(ctx, core.Prompt("Refund order 42"))
//	var ds []core.Decision
//	for _, a := range res.ToolApprovals { /* ask someone */
//		ds = append(ds, core.ApproveToolCall(a.Call.ID))
//	}
//	res, _ = agt.Generate(ctx, res.Resume(ds...))
//
// Approved calls run through the ordinary chain with Call.Approved set;
// denied ones become error results the model sees. This is a policy and
// UX seam, not a security boundary: the boundary is the sandbox a tool
// runs in. It is the tool's one approval rule (ApprovalRule names the
// other kind). A tool that runs without asking says NoApproval.
func RequireApproval() CallPolicy { return ruleOption{} }

type quorumOption struct{ n int }

func (quorumOption) callPolicy() {}

func (o quorumOption) applyTool(t *ToolDef) { t.approval, t.approvals = true, o.n }

// MaxApprovals is the largest quorum RequireApprovers takes. A durable
// session names every approval a call counted in the call's intent, a
// record whose head is capped, so the quorum is bounded.
const MaxApprovals = 64

// RequireApprovers sets how many distinct approvers a call of the tool
// needs once its rule asks a person: n approvals, 1 ≤ n ≤ MaxApprovals;
// any other n panics (no n means "no approval": a tool that should run
// unasked takes NoApproval). On a tool with no ApprovalRule it
// is also the rule that always asks, so RequireApprovers(1) is
// RequireApproval. It is not an approval rule of its own, so it
// combines with either; of two RequireApprovers the last one wins.
// The quorum travels with the tool's definition and is counted by a
// durable session (weft/thread), which records it on each request: above
// one only signed approvals count (one key, one approver), an
// ApprovalRule's AutoApprove is kept as evidence and does not count, and
// one deny decides at once. A run without a session keeps nothing
// between its stop and its resume, so it cannot count approvers: a run
// that offers a tool with n above one fails before its first model call
// with ErrQuorumNeedsSession.
func RequireApprovers(n int) CallPolicy {
	if n < 1 || n > MaxApprovals {
		panic(fmt.Sprintf("weft: RequireApprovers(%d): the number of approvers is 1 to MaxApprovals (%d)", n, MaxApprovals))
	}
	return quorumOption{n}
}

type alwaysOption struct{}

func (alwaysOption) callPolicy() {}

func (alwaysOption) applyTool(t *ToolDef) { t.always = true }

// AllowAlways permits standing approvals of the tool: a person may answer
// a waiting call with "always" (weft/thread's ApproveAlways), or give an
// allow grant (Session.Grant), and later calls that match run without
// asking. Without it every call the tool's rule leaves to a person asks a
// person: "always" is refused and an allow grant decides nothing, one
// given before the option was removed included. So leave it out of a tool
// that pays, sends or deletes. A grant that denies works on every tool.
//
//	weft.Tool("run_tests", "Run the tests", runTests, weft.RequireApproval(), weft.AllowAlways())
//
// It goes with RequireApproval or ApprovalRule, in any order: a rule is
// still asked first, and its AutoDeny holds. On a tool that never asks for
// approval, or that needs more than one approver (RequireApprovers), it
// panics when the tool is built. A run without a session has no standing
// approvals, so there it changes nothing.
func AllowAlways() CallPolicy { return alwaysOption{} }

type noApprovalOption struct{}

func (noApprovalOption) callPolicy() {}

func (noApprovalOption) applyTool(t *ToolDef) { t.unasked = true }

// NoApproval says that calls of the tool run without asking anybody. Every
// tool of an agent makes this choice in its code, so that nobody forgets
// it on a tool that pays: NoApproval, or one of RequireApproval (a person
// approves each call), ApprovalRule (a function decides or asks a person)
// and RequireApprovers. weft has no default for it.
//
//	weft.Tool("lookup_order", "Look up an order", lookup, weft.NoApproval())
//
// A tool that makes no choice never runs: New panics and names every such
// tool, and a ToolSource or a PrepareStep function that brings one fails
// the run with ErrNoApprovalChoice. It goes with none of the three
// approval options, nor with AllowAlways: the tool panics when it is
// built. In ToolDef.With it replaces them. Session deny grants
// (weft/thread) still refuse calls of the tool.
func NoApproval() CallPolicy { return noApprovalOption{} }

// checkChoice is an error wrapping ErrNoApprovalChoice that names each of
// tools that does not say if it needs approval; nil when all do. A nil
// tool is not its business.
func checkChoice(tools []*ToolDef) error {
	var names []string
	for _, t := range tools {
		if t != nil && !t.approval && !t.unasked && !t.own {
			names = append(names, strconv.Quote(t.Name))
		}
	}
	if len(names) == 0 {
		return nil
	}
	return fmt.Errorf("%w; missing on %s: add weft.RequireApproval() (a person approves each call), weft.ApprovalRule(fn) (your function decides or asks a person), weft.RequireApprovers(n) (n people approve each call) or weft.NoApproval() (calls run without asking)",
		ErrNoApprovalChoice, strings.Join(names, ", "))
}

// checkApproval panics when t's approval options do not go together:
// NoApproval beside one that asks, or AllowAlways with no use for it.
func (t *ToolDef) checkApproval() {
	if t.unasked && t.approval {
		other := t.ruleSet
		if other == "" {
			other = "RequireApprovers"
		}
		panic(fmt.Sprintf("weft: tool %q has NoApproval and %s: choose one, they contradict each other", t.Name, other))
	}
	switch {
	case !t.always:
	case !t.approval:
		panic(fmt.Sprintf("weft: tool %q has AllowAlways but never asks for approval: add RequireApproval or ApprovalRule, or remove AllowAlways", t.Name))
	case t.approvals > 1:
		panic(fmt.Sprintf("weft: tool %q has AllowAlways and needs %d approvers: one person cannot answer for later calls; remove AllowAlways or RequireApprovers", t.Name, t.approvals))
	}
}

// originName is the tool's Origin, "" for a nil definition.
func (t *ToolDef) originName() string {
	if t == nil {
		return ""
	}
	return t.origin
}

type originOption struct{ name string }

func (o originOption) applyTool(t *ToolDef) { t.origin = o.name }

// Origin names where a tool came from, for the observability record
// only: it is the tools record's source (ADR 0028 §5) and the
// execute_tool span's weft.tool.origin, and changes nothing the model
// sees or the loop does. A tool is "local" by default; Subagent sets
// "subagent" and weft/mcp's Tools sets "mcp:<server>" ("mcp" when the
// server is not named). Any other string is recorded verbatim; the
// last Origin wins. In a durable session (weft/thread) an approval and a
// grant are bound to the tool's name and input schema, not to its origin:
// a tool that takes over the name with the same schema runs on them.
func Origin(name string) ToolOption { return originOption{name} }

// sourceDetail is a tool's origin in parts (core/seam's SourceDetail
// and OriginDetail), for the observability record only (record contract
// §4): the tools record's source_detail beside its source, and the
// tools of the same source its importer left out. Field for field the
// shape core/seam's OriginDetail hook passes (seamhook.go).
type sourceDetail = struct {
	Server     string
	Transport  string
	Prefix     string
	RemoteName string
	Skipped    []skippedImport
}

// skippedImport is one tool an importer left out, and why (core/seam's
// SkippedImport): the tools record's skipped[] entry.
type skippedImport = struct {
	Name   string
	Reason string
}

// skippedImportsOption is core/seam's SkippedImports: tools an importer
// left out of a source the agent offers no tool of.
type skippedImportsOption struct {
	source  string
	skipped []skippedImport
}

func (o skippedImportsOption) apply(a *Agent) {
	src := o.source
	if src == "" {
		src = toolSourceLocal // a tool's skips name its Origin the same way
	}
	for _, k := range o.skipped {
		a.skipped = append(a.skipped, skippedEntry{Name: k.Name, Reason: k.Reason, Source: src})
	}
}

// originDetailOption is core/seam's OriginDetail: the tool's origin in
// parts; the last one wins.
type originDetailOption struct{ d *sourceDetail }

func (o originDetailOption) applyTool(t *ToolDef) { t.detail = o.d }

// replayClass is a tool's side-effect class as it is stored and
// recorded (a durable session's tool intent, the tools record's replay,
// the manifest's replay_policy): what a re-run may do with a call of
// the tool. The options Idempotent, IdempotentByKey and NotIdempotent
// set it; a tool with none is replayNever. The three strings are stored
// values: they never change.
type replayClass string

const (
	// replayNever: the call has side effects, or nobody has said
	// otherwise. A re-run answers it from the record or parks; a
	// durable session never runs it again when in doubt.
	replayNever replayClass = "never"
	// replaySafe: Idempotent.
	replaySafe replayClass = "safe"
	// replayKeyed: IdempotentByKey.
	replayKeyed replayClass = "keyed"
)

type replayOption struct{ c replayClass }

func (o replayOption) applyTool(t *ToolDef) { t.replay = o.c }

// Idempotent vouches that a call of the tool may run again with no
// effect beyond the first: a read, or a write that sets what it sets.
// A durable session (weft/thread) runs such a call again when a crash
// or a shutdown cut it off, a timed-out call reads "tool X timed out"
// instead of an unknown outcome, and a re-run of a recorded
// conversation (a playground experiment) may execute it for real.
//
// A tool with neither Idempotent nor IdempotentByKey is never run
// again when in doubt: its interrupted call is answered from the
// record, reconciled (Reconcile) or left of unknown outcome for a
// person. Of the class options on one tool the last one wins, so
// NotIdempotent takes a class back that came from shared defaults
// (ToolOptions, weft/mcp's Policy) or an earlier With. The manifest
// records the class (replay_policy "safe").
func Idempotent() ToolOption { return replayOption{replaySafe} }

// IdempotentByKey vouches that the tool has side effects and applies
// each Call.IdempotencyKey once: the handler passes the key to an API
// that deduplicates (a payment provider's Idempotency-Key, a unique
// request id), so a call run again under the same key takes effect
// once. Delivery is at least once, deduped by key. A durable session
// (weft/thread) runs such a call again under its stored key when a
// crash or a shutdown cut it off; a re-run of a recorded conversation
// treats it as a tool with no class, because a new run has new keys.
// It holds for a session's own calls: inside a Subagent the child
// run's keys are run-scoped and the Subagent tool's own class decides
// (ADR 0031). Both IdempotentByKey and Idempotent on one tool: the last
// one wins. The manifest records the class (replay_policy "keyed").
func IdempotentByKey() ToolOption { return replayOption{replayKeyed} }

// NotIdempotent states the default class: a call of the tool may have
// side effects and is never run again when in doubt (a call a crash cut
// off is reconciled or recorded of unknown outcome, and the model reads
// OUTCOME_UNKNOWN). A tool needs it only to take back an Idempotent or
// IdempotentByKey that reached it from shared defaults (ToolOptions,
// weft/mcp's Policy) or an earlier With: the last class option wins.
//
//	charge := imported.With(weft.NotIdempotent()) // the import vouched Idempotent
//
// The stored class is "never", as for a tool with no class option, and
// the manifest renders no replay_policy line for it.
func NotIdempotent() ToolOption { return replayOption{replayNever} }

// replayPolicy is the tool's side-effect class (core/seam's ToolFacts).
// A tool with no class answers replayNever.
func (t *ToolDef) replayPolicy() replayClass {
	if t.replay == replaySafe || t.replay == replayKeyed {
		return t.replay
	}
	return replayNever
}

// ReconcileFunc asks the system of record whether a call with this
// idempotency key took effect: found with its result when it did,
// not found when it did not, an error when the system cannot tell.
type ReconcileFunc func(ctx context.Context, key string) (found bool, result string, err error)

type reconcileOption struct{ fn ReconcileFunc }

func (o reconcileOption) applyTool(t *ToolDef) { t.reconcile = o.fn }

// Reconcile gives the tool a way to settle a call whose outcome is
// unknown by asking the system that knows (ADR 0032): fn looks the call
// up by its Call.IdempotencyKey. The core loop never asks it. weft/thread
// asks it on recovery, for a call a crash or a shutdown cut off that may
// have started and is not run again, before it records the call
// unknown. Found: the result is recorded at once as the call's, and the
// tool does not run. Not found: acted on only once the old attempt can
// no longer land (its start plus the tool's Timeout plus the lease TTL
// is past on the store's clock); an answer asked before that moment
// settles nothing, and fn is asked again then. Past it, the call runs
// again under the same key as a new attempt, while the automatic
// re-runs last (3 per call, counted with every other automatic re-run).
// An attempt recorded with no lease TTL (no ttl_ms) has no such moment:
// its "not found" ends the call unknown. An error, a panic, no answer
// within the tool's Timeout, or spent re-runs leave the call unknown.
// fn may be called concurrently (for different keys) and must be safe
// for it. A handler that may still be running is never reconciled: the
// system of record could answer "not found" for an effect about to
// land. An IdempotentByKey call is run again instead;
// an Idempotent one never needs it. weft holds no store: fn is the
// tool's. A nil fn removes it.
func Reconcile(fn ReconcileFunc) ToolOption { return reconcileOption{fn} }

// Call identifies the tool invocation a handler is serving. Retrieve it
// with CallFromContext — for audit logs, per-call idempotency keys, or
// progress reporting that must name its call.
type Call struct {
	RunID  string // the run this call belongs to
	Step   int    // zero-based index of the step that requested it
	CallID string // the provider's call identifier
	Name   string // the tool name
	// Approved is set when the call runs under an approval: a person's
	// decision (ApproveToolCall, EditToolCall), the tool's ApprovalRule
	// answering AutoApprove, or a durable session's grant.
	Approved bool
	// IdempotencyKey identifies this call for the side effects it
	// causes: pass it to an API that deduplicates (a payment
	// provider's Idempotency-Key, a database's unique request id) so a
	// call executed twice under the same key takes effect once. The
	// loop sets it on every call it executes: a run-scoped key — 32
	// lowercase hex digits, the first 128 bits of the SHA-256 of the
	// run id, the step's index in decimal and the call id,
	// NUL-separated, with the word "resume" in place of the index for a
	// call a resume runs — stable within one run only, and never shared
	// by two calls of it, also when the provider repeats a call id in a
	// later step. A resume is another run, with keys of its own. (Up to
	// weft 0.27.0 the key was built from the run id and the call id
	// alone.) A durable session (weft/thread) mints
	// each call's key and stores it in its journal before the call
	// runs, so its keys hold across a crash, a restart and a resume. A Subagent's child run
	// has keys of its own, scoped to the child run: a child re-run
	// after a crash asks its model again and issues new calls with new
	// keys. A call a
	// handler dispatches with CallTool (core/seam) carries a key derived from
	// its outer call's key and its position among that handler's
	// CallTool calls (the first 128 bits of the SHA-256 of the outer key
	// and the 1-based position, NUL-separated, in hex): the same on a
	// retry of the outer call that dispatches in the same order. One a
	// WrapTools middleware of a loop call dispatches, before the call's
	// handler starts, carries the same derivation with the field "wrap" between the
	// outer key and its position among that middleware's CallTool
	// calls, so it never equals a handler's. Under an outer call whose
	// key is empty, both are empty too: never derived from "" (that
	// would be one key shared by every keyless call). Empty outside the loop,
	// except under core/seam's ServeCallAs and InvokeAs: the key its
	// caller passes (a served request's own).
	IdempotencyKey string
	// Outer is the id of the call whose handler dispatched this one
	// with CallTool (core/seam); empty for a call the loop dispatched. A
	// ServeCallGated gate sees inner calls too, and tells them apart by
	// it.
	Outer string
	// Attempt is the fence value of a call a durable caller runs again
	// under a new attempt (the journal engine's intent attempt: 1 on the
	// first dispatch, one higher on each re-run): it rises, and a lower
	// one is stale. A stale worker paused past its lease may still call
	// the tool after the call was re-run or recorded of unknown outcome,
	// so a handler whose receiving service can keep state passes it with
	// IdempotencyKey, and the receiver keeps the highest attempt seen
	// per key and rejects a call whose attempt is lower than one seen:
	// the stale call then has no effect. Zero outside such a caller (the
	// loop sets none; seam.ServeCallAs passes the caller's).
	Attempt uint32
	// resumed: a resume runs the call, before its run's first step. Step
	// is then 0, as a first step's own calls have it, so place tells the
	// two apart. Never read from Approved: a rule approves a step's call
	// too.
	resumed bool
}

// place is where in its run the call runs: its step's index, or
// "resume" for a call a resume settles. With the call id, which is
// unique within one step only, it names the call within the run: the
// call's key and a Subagent's child run id are both built from it.
func (c Call) place() string {
	if c.resumed {
		return "resume"
	}
	return strconv.Itoa(c.Step)
}

type callKey struct{}

// CallFromContext returns the Call a tool handler is serving. ok is false
// when ctx did not come from the agent loop (a direct Invoke, for example)
// or from seam.ServeCallAs or seam.InvokeAs.
func CallFromContext(ctx context.Context) (c Call, ok bool) {
	c, ok = ctx.Value(callKey{}).(Call)
	return c, ok
}

func withCall(ctx context.Context, c Call) context.Context {
	return context.WithValue(ctx, callKey{}, c)
}

// callerSource returns the file and line of the nearest frame above the
// function that called it, skipping the framework facade
// (github.com/weftbase/weft): its one-line wrappers forward here, and a
// manifest that named facade.go for every tool would say nothing.
func callerSource() (file string, line int, function string) {
	var pcs [16]uintptr
	n := runtime.Callers(3, pcs[:]) // Callers, callerSource, its caller
	frames := runtime.CallersFrames(pcs[:n])
	for {
		f, more := frames.Next()
		if !strings.HasPrefix(f.Function, "github.com/weftbase/weft.") {
			return f.File, f.Line, f.Function
		}
		if !more {
			return "", 0, ""
		}
	}
}

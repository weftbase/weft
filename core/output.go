package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"
)

// outputToolName is the tool Output registers. The model calls it with
// the final answer; the run ends once a valid call is recorded.
const outputToolName = "submit_output"

// outputToolDescription is model-visible contract text, pinned by tests.
const outputToolDescription = "Submit your final answer. Call this exactly once, when you are done: the run ends with it."

// ErrNoOutput is returned by GenerateAs and OutputOf when the run ended
// without a valid submit_output call — the model answered in text, hit
// the step budget, or never produced arguments that decode into Out —
// and when the agent's Output is of another type, or it has none.
var ErrNoOutput = errors.New("weft: run ended without a structured output")

// Output constrains the run's final answer to Out. It registers a tool
// named submit_output whose input schema is reflected from Out, exactly
// as Tool reflects a handler's input, and stops the run once the model
// has called it with arguments that decode. Invalid arguments come back
// to the model as an ErrInvalidToolInput result naming the field, so
// repair is the ordinary tool-error loop — nothing special happens.
// Read the value with GenerateAs, or OutputOf after Stream:
//
//	type Verdict struct {
//	    Approved bool   `json:"approved"`
//	    Reason   string `json:"reason" jsonschema:"one sentence"`
//	}
//
//	agt := core.New(model, core.Output[Verdict](), lookup)
//	v, res, err := core.GenerateAs[Verdict](ctx, agt, core.Prompt("Review order 42."))
//
// Tool mode works on every provider; adapters with a native JSON-schema
// mode may use it later behind the same API. Output panics if Out is
// not a struct (or a pointer to one), for the reason Tool does.
func Output[Out any]() Option {
	// Idempotent: submitting the answer has no effect beyond the
	// transcript, so a layer's failure after it is a plain, repairable
	// failure — never OUTCOME_UNKNOWN — and
	// mw.RepairJSON may close its truncated arguments.
	tool := Tool(outputToolName, outputToolDescription,
		func(_ context.Context, _ Out) (string, error) { return "recorded", nil },
		Idempotent())
	tool.own = true
	// Tool recorded this frame as the source; the manifest should name
	// Output's caller, where the schema type is chosen.
	if file, line, fn := callerSource(); file != "" {
		tool.sourceFile, tool.sourceLine, tool.sourceFunc = file, line, fn
	}
	return outputOption{tool: tool, typ: elemType(reflect.TypeFor[Out]())}
}

type outputOption struct {
	tool *ToolDef
	typ  reflect.Type
}

func (o outputOption) apply(a *Agent) {
	o.tool.apply(a)
	a.stops = append(a.stops, outputSubmitted{})
	a.hasOutput = true
	a.outputType, a.output = outputTypeName(o.typ), o.typ
}

// elemType is t with its pointers removed: Output[*T] submits what
// Output[T] does.
func elemType(t reflect.Type) reflect.Type {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t
}

// checkOutputType refuses to read Out from what an Output of another
// type submitted: the JSON would often decode, into a zero value.
func checkOutputType[Out any](submitted reflect.Type) error {
	if want := elemType(reflect.TypeFor[Out]()); submitted != want {
		return fmt.Errorf("%w: it is asked for as %v, and the agent's Output is %v", ErrNoOutput, want, submitted)
	}
	return nil
}

// maxOutputTypeName bounds weft.output.type and the manifest's
// output_type: a Go type's package-qualified name, cut past it.
const maxOutputTypeName = 128

// outputTypeName is Output's type as the record names it:
// the package-qualified name ("main.Invoice"), a pointer's element's,
// "struct" for an anonymous struct — a name, never a value, at most
// maxOutputTypeName bytes, cut at a rune boundary.
func outputTypeName(t reflect.Type) string {
	t = elemType(t)
	if t.Name() == "" {
		return t.Kind().String()
	}
	s := t.String()
	if len(s) > maxOutputTypeName {
		// Cut at a rune boundary: a generic's type arguments may name
		// non-ASCII identifiers, and the attribute stays valid UTF-8.
		n := maxOutputTypeName
		for n > 0 && !utf8.RuneStart(s[n]) {
			n--
		}
		s = s[:n]
	}
	return s
}

// outputSubmitted stops the run once a step has recorded a non-error
// submit_output result — an invalid submission keeps the loop going so
// the model can repair it.
type outputSubmitted struct{}

func (outputSubmitted) Stop(steps []StepRecord) bool {
	if len(steps) == 0 {
		return false
	}
	last := steps[len(steps)-1]
	for _, r := range last.Results {
		if r.Name == outputToolName && !r.IsError {
			return true
		}
	}
	return false
}

func (outputSubmitted) String() string { return "output_submitted" }

// GenerateAs runs the agent and returns its structured output, decoded
// from the last valid submit_output call. The agent must have been built
// with Output[Out]: with no Output, or one of another type, GenerateAs
// returns ErrNoOutput and a nil result before anything runs. A run that
// ends without a valid submission returns ErrNoOutput alongside the result, so the transcript is still
// inspectable. Run errors are *RunError as for Generate.
func GenerateAs[Out any](ctx context.Context, a *Agent, opts ...RunOption) (Out, *RunResult, error) {
	var zero Out
	if a.output == nil {
		return zero, nil, fmt.Errorf("%w: the agent has no Output option", ErrNoOutput)
	}
	if err := checkOutputType[Out](a.output); err != nil {
		return zero, nil, err
	}
	res, err := a.Generate(ctx, opts...)
	if err != nil {
		return zero, nil, err
	}
	out, err := OutputOf[Out](res)
	return out, res, err
}

// lastSubmitted returns the newest submit_output call with a non-error
// result, searching steps and calls newest first — the one submission
// OutputOf decodes and a Subagent delegation returns verbatim. ok is
// false when the run never submitted.
func lastSubmitted(res *RunResult) (ToolCallPart, bool) {
	if res == nil {
		return ToolCallPart{}, false
	}
	for i := len(res.Steps) - 1; i >= 0; i-- {
		step := res.Steps[i]
		for j := len(step.ToolCalls) - 1; j >= 0; j-- {
			call := step.ToolCalls[j]
			if call.Name != outputToolName {
				continue
			}
			k := slices.IndexFunc(step.Results, func(r ToolResultPart) bool { return r.CallID == call.ID })
			if k >= 0 && !step.Results[k].IsError {
				return call, true
			}
		}
	}
	return ToolCallPart{}, false
}

// OutputOf decodes the structured output recorded in a finished run —
// the last submit_output call with a non-error result — for callers
// that streamed the run and hold its RunResult. It returns ErrNoOutput
// when no such call exists, and when the agent's Output is of another
// type. A result that went through JSON, or that a weft/thread turn
// made, does not know the agent's type: Out is then the caller's to get
// right, as for OutputFromTranscript.
func OutputOf[Out any](res *RunResult) (Out, error) {
	var zero Out
	call, ok := lastSubmitted(res)
	if !ok {
		return zero, ErrNoOutput
	}
	if res.output != nil {
		if err := checkOutputType[Out](res.output); err != nil {
			return zero, err
		}
	}
	// Lenient decode, deliberately: these bytes already passed
	// the run's decode when the handler recorded them, so
	// strictness here would only reject a forged RunResult —
	// outside the threat model (a caller who can forge a result
	// can forge the output too).
	out, err := decodeInput[Out](outputToolName, call.Args, false)
	if err != nil {
		// The handler decoded these same bytes; a failure here
		// means Out differs from the type given to Output.
		return zero, fmt.Errorf("%w: %v", ErrNoOutput, err)
	}
	return out, nil
}

// OutputFromTranscript decodes the structured output in a transcript —
// the last submit_output call whose result is not an error, OutputOf's
// rule — for a caller that holds the transcript rather than the
// RunResult (a durable engine's session, whose turn ends on a valid
// submission). It returns ErrNoOutput when no such call exists.
func OutputFromTranscript[Out any](msgs []Message) (Out, error) {
	var zero Out
	// A call's result is in the tool message that follows its assistant
	// message: call ids are unique within a step only (call_1 again in
	// the next), so a call is paired there and nowhere else.
	for i := len(msgs) - 2; i >= 0; i-- {
		if msgs[i].Role != RoleAssistant || msgs[i+1].Role != RoleTool {
			continue
		}
		for j := len(msgs[i].Content) - 1; j >= 0; j-- {
			call, ok := msgs[i].Content[j].(ToolCallPart)
			if !ok || call.Name != outputToolName || !answeredOK(msgs[i+1], call.ID) {
				continue
			}
			// Lenient, as OutputOf: a valid submission's bytes passed
			// the handler's decode when it was answered.
			out, err := decodeInput[Out](outputToolName, call.Args, false)
			if err != nil {
				return zero, fmt.Errorf("%w: %v", ErrNoOutput, err)
			}
			return out, nil
		}
	}
	return zero, ErrNoOutput
}

// answeredOK reports whether the tool message holds a result for the
// call id that is not an error.
func answeredOK(tool Message, id string) bool {
	return slices.ContainsFunc(tool.Content, func(p Part) bool {
		r, ok := p.(ToolResultPart)
		return ok && r.CallID == id && !r.IsError
	})
}

// OutputTool returns the name of the tool Output registered on the agent
// (submit_output), "" when the agent was built without Output: a caller
// that dispatches calls itself (seam.ReturnCalls) knows the call whose valid
// submission is the answer.
func (a *Agent) OutputTool() string {
	if !a.hasOutput {
		return ""
	}
	return outputToolName
}

// OutputDecoder turns a streaming run's submit_output argument deltas
// into a filling-in Out — the UI half of structured output: a consumer
// rendering a form as the model writes it. It is a decoder value, not
// an event-stream wrapper: feed it the events you already consume and
// render what comes back.
//
//	dec := core.NewOutputDecoder[Form]()
//	for ev, err := range run.Events() {
//	    if err != nil { return err }
//	    if p, ok := dec.Feed(ev); ok { render(p) }
//	}
//	form, err := dec.Result()
//
// The decoder keys on the submit_output stream identity ToolArgsDelta
// carries — the tool name and step boundaries — resets its buffer on
// StepStart and on a fresh submit_output ToolStart, and closes it on
// the matching ToolFinish. Nested events
// are ignored: a subagent's structured output is its own decoder's
// job. Decode is lenient and prefix-shaped: after each delta it
// attempts the longest closed prefix of the arguments so far (see
// partial_json.go) and reports it when it changed and decoded — fields
// not yet present stay zero, partials only grow (a later partial never
// holds fewer fields or array elements than an earlier one: a value
// cut mid-token, an open array's element still being written, is
// dropped back to where it began, never further; a string only grows
// by appending — a dangling escape, a rune cut mid-sequence or a high
// surrogate awaiting its pair is held back until it completes, never
// shown as a backslash or U+FFFD first), a garbage mid-stream
// prefix keeps the last good partial, and errors surface only at
// Result, which follows
// the OutputOf rule (the last submit_output call with a non-error
// result) and returns ErrNoOutput when none finished. Never
// model-visible: the decoder reads the stream and writes nothing back.
//
// Cost: a decode attempt rescans the buffered arguments (the close is
// linear in what has arrived), so the decoder spaces its attempts:
// every args delta is decoded while the submission is small (4 KiB),
// and past that a delta is decoded once the arguments have grown by an
// eighth since the last attempt. A submission's total decode work is
// then linear in its size, never its square; a large submission's
// partials arrive at that spacing (each still the longest closed
// prefix at its delta, still only growing), and the whole-call
// ToolStart that follows the deltas is always decoded, so the last
// partial is the complete submission. Result is exact either way.
type OutputDecoder[Out any] struct {
	buf      strings.Builder
	lastGood string
	partial  Out
	changed  bool // attempt's verdict, carried to Feed's return
	closed   bool // a ToolFinish closed the current buffer
	// calls are the current step's submissions, in call order (their
	// ToolStarts' order); candidate the arguments of the one Result
	// reads: the last accepted call of the last step that has one.
	calls     []submission
	candidate []byte
	// scanned counts the buffered bytes every decode attempt read:
	// the decoder's total work, which a test bounds (S3).
	scanned int
	// attemptedAt is the buffer's length at the last decode attempt
	// (due's spacing); 0 after a reset.
	attemptedAt int
}

// submission is one submit_output call of a step.
type submission struct {
	id       string
	args     []byte
	accepted bool // its result is no error
}

// outputDecodeEager is the buffered size up to which every args delta
// is decoded; past it, a delta is decoded once the buffer has grown by
// an eighth since the last attempt.
const outputDecodeEager = 4 << 10

// NewOutputDecoder returns a decoder ready to feed a run's events.
func NewOutputDecoder[Out any]() *OutputDecoder[Out] {
	return &OutputDecoder[Out]{}
}

// Feed consumes one run event. It ignores everything except this run's
// StepStart, the submit_output ToolStart (a whole-call arrival, and
// the marker of a fresh call), the submit_output ToolArgsDelta
// stream, and the submit_output ToolFinish; after an args delta it
// returns the best-effort partial Out and ok == true when the partial
// changed. A second submit_output call within the step starts the
// buffer over — Result follows the last call, the OutputOf rule;
// concatenating two distinct calls' arguments could only ever produce
// bytes that do not decode. Deltas are matched by their Name: an
// adapter must set it on every ModelToolCallDelta of a call, not only
// the first (the first-party adapters do); a delta with no name is
// skipped, and the partials stall until the whole call arrives.
func (d *OutputDecoder[Out]) Feed(ev Event) (partial Out, ok bool) {
	d.changed = false
	switch e := ev.(type) {
	case StepStart:
		d.buf.Reset()
		d.lastGood = ""
		d.calls = nil
		d.closed, d.attemptedAt = false, 0
	case ToolStart:
		if e.Name == outputToolName {
			// Calls arrive whole: the assembled args may be the first
			// content the buffer sees (Google) or identical to the
			// concatenated deltas. lastGood survives, so a re-decode of
			// the same prefix reports no change.
			d.buf.Reset()
			d.buf.Write(e.Args)
			d.calls = append(d.calls, submission{id: e.CallID, args: cloneRaw(e.Args)})
			d.closed, d.attemptedAt = false, 0
			d.attempt()
		}
	case ToolArgsDelta:
		if e.Name != outputToolName || d.closed {
			return d.partial, false
		}
		d.buf.WriteString(e.Args)
		if d.due() {
			d.attempt()
		}
	case ToolFinish:
		if e.Name != outputToolName || e.IsError {
			return d.partial, false
		}
		d.closed = true
		at := slices.IndexFunc(d.calls, func(c submission) bool { return c.id == e.CallID && !c.accepted })
		if at < 0 { // no ToolStart fed: the call is what the deltas wrote
			at = len(d.calls)
			d.calls = append(d.calls, submission{})
		}
		d.calls[at].accepted = true
		if len(d.calls[at].args) == 0 {
			d.calls[at].args = []byte(d.buf.String())
		}
		for _, c := range d.calls {
			if c.accepted {
				d.candidate = c.args
			}
		}
	}
	return d.partial, d.changed
}

// due reports whether an args delta's decode attempt is due: always
// while the buffer is small, then once it has grown by an eighth since
// the last attempt — geometric spacing, so the attempts' total reading
// is a constant multiple of the submission (each attempt rescans the
// whole buffer), never its square.
func (d *OutputDecoder[Out]) due() bool {
	n := d.buf.Len()
	return n <= outputDecodeEager || n-d.attemptedAt >= d.attemptedAt/8
}

// attempt decodes the buffer's closed prefix, keeping the last good
// partial on failure. ok is decided on bytes: the prefix must differ
// from the last one that decoded (Out need not be comparable).
func (d *OutputDecoder[Out]) attempt() {
	d.changed = false
	if d.buf.Len() == 0 {
		return
	}
	d.scanned += d.buf.Len()
	d.attemptedAt = d.buf.Len()
	prefix := closedPrefix(d.buf.String())
	if prefix == "" || prefix == d.lastGood {
		return
	}
	var out Out
	if err := json.Unmarshal([]byte(prefix), &out); err != nil {
		return
	}
	d.partial, d.lastGood, d.changed = out, prefix, true
}

// Result decodes the completed submission — the last submit_output
// call with a non-error result, the OutputOf rule — and returns
// ErrNoOutput when no valid call finished.
func (d *OutputDecoder[Out]) Result() (Out, error) {
	var zero Out
	if len(d.candidate) == 0 {
		return zero, ErrNoOutput
	}
	out, err := decodeInput[Out](outputToolName, d.candidate, false)
	if err != nil {
		return zero, fmt.Errorf("%w: %v", ErrNoOutput, err)
	}
	return out, nil
}

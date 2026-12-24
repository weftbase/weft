package core

import (
	"errors"
	"fmt"
)

// The error model in one rule: a tool error is data the model sees; a run
// error is a Go error the caller sees.
//
// Tool handlers return ordinary errors (or panic); the loop encodes both as
// ToolResultPart{IsError: true} and keeps going — sibling tool calls in the
// same step are never canceled by a failing tool. Model-stream failures,
// context cancellation, step-budget exhaustion, and a malformed
// tool-source snapshot (ErrDuplicateTool, ErrNilTool) surface to the
// caller, wrapped in RunError.

// Sentinel errors for named run failures. Branch on them with errors.Is;
// never match on error strings.
var (
	// ErrMaxSteps is returned when the model still requests tools after the
	// last allowed step. The partial transcript rides along on RunError.
	ErrMaxSteps = errors.New("weft: run exceeded the maximum number of steps")

	// ErrUsageLimit is returned when a run's usage exceeds its
	// UsageLimit and the loop would otherwise call the model again. A
	// step that ends the run may overshoot and still succeed: a budget
	// stops further spend, it does not discard finished work.
	ErrUsageLimit = errors.New("weft: run exceeded its usage limit")

	// ErrModelRetriesExceeded is returned when one tool has produced
	// more consecutive RETRY results than MaxModelRetries allows — a
	// model that cannot self-correct is a run failure, not an infinite
	// loop.
	ErrModelRetriesExceeded = errors.New("weft: a tool asked the model to retry too many times")

	// ErrLoopDetected is returned when repeats consecutive steps
	// requested the same set of tool calls (DetectLoops).
	ErrLoopDetected = errors.New("weft: the model repeated the same tool calls too many times")

	// ErrNoSuchTool is returned by seam.CallTool when the call names a
	// tool the agent does not have. Inside the loop the same condition is
	// folded into an error tool result — data for the model to
	// self-correct, not a run failure.
	ErrNoSuchTool = errors.New("weft: no tool with that name")

	// ErrInvalidToolInput is returned by ToolDef.Invoke when the
	// arguments do not decode into the tool's input type. Like
	// ErrNoSuchTool, the loop turns it into model-visible data.
	ErrInvalidToolInput = errors.New("weft: tool input is not valid for its schema")

	// ErrRunConsumed is returned by Run.Events when the event stream has
	// already been consumed; each Run yields exactly one sequence.
	ErrRunConsumed = errors.New("weft: run events already consumed")

	// ErrModelContract is wrapped around failures of a Model
	// implementation to honor the stream contract documented on Model:
	// events after ModelFinish, a stream ending without one, a tool call
	// with an empty ID or name, or a panicking stream. It signals an
	// adapter bug, not a model outage — providers' own errors surface
	// unwrapped.
	ErrModelContract = errors.New("weft: model violated the stream contract")

	// ErrUnsupported is wrapped by a Model that cannot honour part of a
	// request — a FilePart whose media type the provider does not accept,
	// a feature the vendor lacks. It is a run error (the model call
	// fails), so callers can errors.Is on it and fall back to another
	// model.
	ErrUnsupported = errors.New("weft: request uses a feature the model does not support")

	// ErrStreamIdle is the stream error an adapter yields when the gap
	// between two chunks exceeds its IdleTimeout. The ctx deadline is the
	// hard limit on a whole call; the idle timeout only catches a stalled
	// stream, so a slow but actively streaming response is never killed.
	// It is a run error like any provider error; callers errors.Is on it
	// provider-agnostically, without knowing which adapter timed out.
	ErrStreamIdle = errors.New("weft: model stream idle timeout")

	// ErrModelRequestsDenied is the stream error every first-party
	// adapter yields from Stream when seam.ModelRequestsAllowed is false — the
	// kill switch for test suites that must never reach the network.
	// wefttest models ignore the switch, so ordinary offline tests are
	// unaffected.
	ErrModelRequestsDenied = errors.New("weft: model requests denied by WEFT_MODEL_REQUESTS")

	// ErrApprovalRequired marks a tool call that must not run until a
	// person decides. A dispatch path with no run to park (an engine
	// serving calls through core/seam, weft/mcp's AddAgent) returns it for a call whose tool's approval
	// rule asks a person (AskApprover, RequireApproval) or that a park
	// rule names. In a run such a call waits on RunResult.ToolApprovals
	// instead; resume with RunResult.Resume. Returned by a tool
	// middleware, the dispatch gate or a handler it is an ordinary error:
	// the call fails and the model reads its text.
	ErrApprovalRequired = errors.New("weft: tool call requires approval")

	// ErrNotDispatched is the cause on the error result of a call whose
	// dispatch gate (core/seam's ServeCallGated) refused it, or that a
	// handler dispatched after the loop had settled its own call: the
	// handler never ran.
	ErrNotDispatched = errors.New("weft: tool call not dispatched")

	// ErrApprovalDenied is the cause on the error result the model sees
	// for a waiting call a resume denied (DenyToolCall). It is a tool
	// error — data — never a run error.
	ErrApprovalDenied = errors.New("weft: tool call denied")

	// ErrDuplicateTool is a run error raised when a step's tool
	// snapshot contains a name twice — the runtime analogue of New's
	// duplicate-name panic. Fix the tool source; the run fails rather
	// than silently dropping the second tool.
	ErrDuplicateTool = errors.New("weft: duplicate tool name from tool source")

	// ErrNilTool is a run error raised when a tool-source snapshot
	// contains a nil entry — a malformed snapshot, not a tool. The run
	// fails rather than advertising a dereference every adapter would
	// panic on.
	ErrNilTool = errors.New("weft: nil tool in tool source snapshot")

	// ErrNoApprovalChoice: a tool does not say if it needs approval
	// (NoApproval, RequireApproval, ApprovalRule, RequireApprovers); the
	// error names every such tool and the options. New panics with it. A
	// ToolSource snapshot or a PrepareStep function's tools with such a
	// tool fail the run before the model sees them, so it never runs.
	// Give the tool the option its author wants.
	ErrNoApprovalChoice = errors.New("weft: every tool must say if it needs approval")

	// ErrInvalidSteer is returned when a steering source (Steering)
	// delivers a message whose role is not RoleUser: the model's own
	// turns come from the model. The run fails at the drain point with
	// nothing from that drain appended; earlier steers stay on the
	// partial transcript riding on RunError (ADR 0019 §3).
	ErrInvalidSteer = errors.New("weft: steering delivered a message with a role other than user")

	// ErrContextOverflow is wrapped by every first-party adapter around
	// its provider's error for a request that exceeds the model's
	// context window (ADR 0020 §5). Overflow is a request-shape
	// problem: the same bytes cannot succeed, so mw.Retry never retries
	// it — weft/thread compacts the session and asks the model once
	// more instead. The provider's own error stays reachable underneath
	// for errors.As.
	ErrContextOverflow = errors.New("weft: request exceeds the model's context window")
)

// ErrRunPanicked is the cause of the *RunError a run fails with when
// user code the loop calls on its own goroutine panics and nothing
// nearer contains it: a PrepareStep function, a ToolSource read, a
// StopWhen condition, a SteerFunc, a Model's Info or Describe. Model, tool, observer and
// provider panics are contained where they happen (rules 1 and 7; the
// run goes on or fails with their own error) and never reach here.
//
// The run ends like any other failure: the run span ends with
// error.type run_panicked, OnRunEnd sees the error (when the span had
// started), RunError.Result carries the partial transcript, and the
// error is Generate's return value or Stream's final element alike —
// a panic on Stream's producer goroutine never crashes the process.
// A *PanicError underneath carries the panic value and stack.
var ErrRunPanicked = errors.New("weft: run panicked")

// PanicError is the contained panic under ErrRunPanicked: Value is what
// the user code panicked with, Stack the panicking goroutine's stack at
// the point it was recovered. Error reads "weft: run panicked: <value>";
// the stack is never in the text. errors.Is(err, ErrRunPanicked) holds.
type PanicError struct {
	Value any
	Stack []byte
}

func (e *PanicError) Error() string { return fmt.Sprintf("%v: %v", ErrRunPanicked, e.Value) }

// Unwrap returns ErrRunPanicked. The panic value is reported, never
// unwrapped, even when it is an error.
func (e *PanicError) Unwrap() error { return ErrRunPanicked }

// ErrInvalidRunOption marks a per-run configuration the agent refuses:
// an unknown tool name in seam.OnlyTools, or a MaxSteps/Parallelism raise
// (per run they may only lower). Returned wrapped in *RunError before
// any model call — a run that would misconfigure itself does not start
// (ADR 0024 D5).
var ErrInvalidRunOption = errors.New("weft: invalid run option")

// ErrUnsafeSubagent is what Subagent (and ToolDef.With on a Subagent
// tool) panics with, wrapped with the subagent and the tool, when its
// options mark it Idempotent and its child agent holds a tool that is
// not Idempotent, or takes its tools from a ToolSource, whose tools
// nobody can vouch for at construction. A Subagent is one effect at its
// parent: after a crash an idempotent one runs again from the start, and every
// call under it runs again with it. A nested Subagent counts by its own
// class, which this check already held to when it was built. Match the
// recovered value with errors.Is.
var ErrUnsafeSubagent = errors.New("weft: an Idempotent Subagent's child holds a tool that is not Idempotent")

// ToolError is a tool failure with a stable code the model can branch
// on. Code is SCREAMING_SNAKE by convention ("ORDER_NOT_FOUND"); Message
// is what the model reads; Err is the internal cause — available to
// tool middleware and audit logs through errors.As/Unwrap, and never
// shown to the model. A handler returning *ToolError produces the
// result "<CODE>: <Message>"; the loop renders its own failures with
// codes too: INVALID_INPUT (arguments that do not decode),
// NO_SUCH_TOOL, DENIED, RETRY (ModelRetry), OUTCOME_UNKNOWN and a
// Subagent's SUBAGENT_* codes (the Code constants). Codes are not
// validated. Plain errors keep rendering as
// err.Error(); install mw.MapErrors to code them centrally.
type ToolError struct {
	Code    string
	Message string
	Err     error
}

// Error renders the model-visible form: "CODE: Message". Err is not
// included.
func (e *ToolError) Error() string {
	if e.Message == "" {
		return e.Code
	}
	return e.Code + ": " + e.Message
}

// Unwrap returns the internal cause, for errors.Is/As in middleware and
// logs.
func (e *ToolError) Unwrap() error { return e.Err }

// Errorf builds a *ToolError with a formatted Message. A %w verb sets
// Err as fmt.Errorf would — with several %w verbs every cause stays
// reachable through errors.Is — so the cause is available to middleware
// while the model sees only the formatted text.
func Errorf(code, format string, args ...any) *ToolError {
	// fmt.Errorf renders %w as the wrapped error's text and records it
	// as the cause; the message the model sees is the rendered text.
	// Two or more %w verbs produce a joined error whose single-value
	// Unwrap is nil, so rejoin the causes to keep them reachable.
	wrapped := fmt.Errorf(format, args...)
	te := &ToolError{Code: code, Message: wrapped.Error()}
	if multi, ok := wrapped.(interface{ Unwrap() []error }); ok {
		te.Err = errors.Join(multi.Unwrap()...)
		return te
	}
	te.Err = errors.Unwrap(wrapped)
	return te
}

// RunError reports a step-scoped failure: the model stream failed, the
// context was canceled, or the step budget ran out. Err is the cause — use
// errors.Is/As on it. Result carries the transcript up to the failure, so
// partial work is never lost.
type RunError struct {
	Step   int
	Err    error
	Result *RunResult
}

func (e *RunError) Error() string {
	return fmt.Sprintf("weft: run failed at step %d: %v", e.Step, e.Err)
}

func (e *RunError) Unwrap() error { return e.Err }

// CodeRetry is the code ModelRetry renders with — the one code whose
// result is an instruction rather than a failure report: try the call
// again with the hint applied.
const CodeRetry = "RETRY"

// ModelRetry is a tool error asking the model to try the call again
// with the hint applied: it renders as "RETRY: <hint>" and the loop
// continues. Return it when the arguments are well-formed but wrong in
// a way the model can fix — an ambiguous date, an id that needs a
// prefix. The loop counts RETRY results per tool name per run and
// fails the run with ErrModelRetriesExceeded when a tool exceeds
// MaxModelRetries (default 3); a successful result for that tool
// resets its count. Middleware-produced retries count too — the loop
// sees the code through the chain, not who returned it.
func ModelRetry(hint string) error {
	return &ToolError{Code: CodeRetry, Message: hint}
}

// CodeOutcomeUnknown is the code a call's result starts with when its
// outcome is unknown (ADR 0032): a tool that is not Idempotent started
// and gave no answer of its own — its Timeout passed and the abandoned
// handler may still complete, or the run was canceled under it — or gave
// a result that cannot be encoded as JSON. The
// result never says the call failed, timed out or was interrupted as
// if that were known: after the clause that says why, it ends with the
// one sentence the journal engine's `unknown` results read too (ADR
// 0033), "outcome unknown: the call may already have run and may still
// take effect late; do not assume it did not happen".
const CodeOutcomeUnknown = "OUTCOME_UNKNOWN"

// ErrOutcomeUnknown is what a handler returns, wrapped, when it cannot
// tell whether its effect happened — a request sent and its answer lost
// (a dropped connection, a transport failure after the send). For a
// tool that is not Idempotent the loop treats the call as of unknown
// outcome (ADR 0032): the result reads "OUTCOME_UNKNOWN: …". weft/mcp
// wraps it in a tools/call transport failure.
var ErrOutcomeUnknown = errors.New("weft: the call's outcome is unknown")

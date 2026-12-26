package engine

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/internal/sentinel"
	"github.com/weftbase/weft/journal"
	"go.opentelemetry.io/otel/trace"
)

// Boundary kinds: the crash points the kill harness enumerates.
const (
	BClaimBefore   = "claim.before"
	BClaimAfter    = "claim.after"
	BInboxRead     = "inbox.read" // a row was read; its consuming append has not started
	BModelBefore   = "model.before"
	BModelAfter    = "model.after" // answered, result not appended
	BAppendBefore  = "append.before"
	BAppendAfter   = "append.after" // committed, reply not used
	BToolBefore    = "tool.before"  // before the handler starts
	BToolAfter     = "tool.after"   // the effect happened, result not appended
	BReleaseBefore = "release.before"
	BReleaseAfter  = "release.after"
	BRenewBefore   = "renew.before" // half the lease is gone; the renew is not sent
	BRenewAfter    = "renew.after"  // renewed; the wake goes on
)

// Boundary is one crash point the worker passes.
type Boundary struct {
	Kind string
	Step string // the step concerned, when there is one
}

// ErrKilled is returned when the hook stopped the worker at a boundary.
var ErrKilled = errors.New("killed at a boundary")

// Model answers the next step. req.Step is the model step id minted for
// this ask (a re-ask after a crash gets a new one).
//
// An error from Respond ends the turn with reason EndModelError and the
// error's text as the end record's payload, as a timeout or an answer
// over the caps does: the engine does not ask again. Retries (a rate
// limit, a transient server error) belong inside Respond. An error once
// ctx has ended (the host's context, or the lease lost) is not a model
// error: the wake ends without writing.
//
// A Model that knows which model it asks reports it with the optional
// method Info() core.ModelInfo (core.InfoOf's convention;
// corebridge.Model has it): Wake resolves the compaction window and
// reserve for it (CompactConfig.Resolve).
type Model interface {
	Respond(ctx context.Context, req Request) (Response, error)
}

// modelInfo is m's Info, or the zero ModelInfo when it has none.
func modelInfo(m Model) core.ModelInfo {
	if i, ok := m.(interface{ Info() core.ModelInfo }); ok {
		return i.Info()
	}
	return core.ModelInfo{}
}

// ToolCall is what a handler receives.
//
// Attempt is the attempt number of the intent being run (J9): 1 on the
// first dispatch, one higher on each re-run under a new intent. It is the
// fence value: fencing stops a stale worker's writes, never its
// calls, so a worker paused past its lease may still call the tool after
// recovery re-ran the call or recorded it `unknown`. A handler whose
// receiving service can check fencing tokens passes Attempt with Key; the
// receiver keeps the highest attempt it has seen per key and rejects a
// call with a lower one, so the stale call has no effect. This only helps
// Keyed tools whose receiver keeps that state.
type ToolCall struct {
	Step    string
	CallID  string // the model's id for the call, as recorded
	Attempt uint32 // the fence value a receiver may check
	Key     string // the stored key from the intent
	Args    json.RawMessage
	// Approved: the intent cites a decision (its authz), so the call runs
	// as one a person or a grant approved.
	Approved bool
	// Live, when set, receives what the handler reports while it runs
	// (core.ToolProgress, Worker.Live's Tool): live only, never recorded.
	// It never blocks.
	Live func(core.Event) `json:"-"`
	// Spent, when set, is told the usage of each child run the handler
	// started (core.Subagent) when that run returns: the call's result
	// records the sum (journal.ToolResultHead.Usage).
	Spent func(core.Usage) `json:"-"`
	// Index is the 0-based place of the call's model step in its turn, as
	// Request.Index.
	Index int `json:"-"`
	// Turn is the id of the turn that makes the call (set for Run).
	Turn string `json:"-"`
}

// Tool is a tool definition. Class and Schema are frozen into
// the intent when it is first written; Run is the handler.
type Tool struct {
	Name string
	// Description is the tool's description, shown to the model with its
	// name and schema: it enters agent_rev and each model step's tools
	// hash, so a deploy or a remote server that rewrites it is an
	// adopt like any other change of what the model is shown.
	Description string
	// Prompt is text the tool adds to the system text the model is sent
	// (core's PromptSnippet): it enters agent_rev; each model step's
	// system hash covers it as sent (Response.SystemHash).
	Prompt   string
	Class    string // journal.Class*; "" is never
	Schema   []byte
	Approval bool // a call waits for a decision before its intent (J3)
	// Quorum is how many approvals from distinct approvers a call needs
	// (core's RequireApprovers), written on each wait the call parks; 0
	// and 1 mean one. Above one only signed approvals count and a
	// session allow grant never decides; one deny decides at once. An
	// edit's new wait keeps its wait's quorum.
	Quorum uint32
	// Always permits standing approvals (core's AllowAlways): without it
	// an approval that asks Always is refused, and a session allow grant
	// decides no call. It is written on each wait the call parks.
	Always bool
	// Rule, when set, is the tool's approval rule (core's ApprovalRule),
	// the decision chain's step after the session deny grants: asked about
	// each first call of a model step no deny grant decided, as the step's
	// first records are written, under the turn's run context (runCtx:
	// the run metadata a tool call's context carries) bounded by
	// RuleTimeout, the lease renewed meanwhile as for a tool call. It
	// answers OutcomeApprove (the call runs), OutcomeDeny with the
	// model-visible reason (the call is refused) or "" (a person decides:
	// the call waits). Its verdict is recorded with Via ViaRule in the
	// append that writes the call's intent or wait, so it is asked again
	// only when the wake ended before that append. A rule that panics or
	// has not answered by its bound answers nothing: the call waits for a
	// person, also where a session allow grant matches it (fail closed).
	// Calls of one step are asked at once: it must be safe for concurrent
	// use. Set on an Approval tool only.
	Rule func(ctx context.Context, call core.ToolCallPart) (outcome, reason string)
	// RuleTimeout bounds Rule's answer to one call (core's
	// ApprovalRuleTimeout); 0: core.DefaultApprovalRuleTimeout. A push
	// budget reserves it before the batch of every call Rule is asked
	// about (PushBudget.Rules).
	RuleTimeout time.Duration
	// Park, when set, is a dynamic approval rule (an agent's ParkSource,
	// a debugger's breakpoint): read once per model step for the tool, as
	// the step's first records are written; a non-empty answer (a
	// journal.Park* source) makes a first call wait for a decision as an
	// Approval call does, the wait's Source that answer. It is behaviour,
	// not the agent: it enters neither agent_rev nor the narrow check.
	Park func(ctx context.Context) string
	// Answer marks the tool whose call is the turn's answer (core's
	// Output submission): once the model step's calls are settled, an
	// `ok` result of a call to it ends the turn, as a text answer does;
	// the model is not asked again. An `error` result does not: the
	// model is asked again and may repair it.
	Answer bool
	// Timeout is how long a call's handler may run; 0:
	// DefaultToolTimeout. Its intent freezes, as ttl_ms, the call's fixed
	// deadline: this timeout plus the time the calls
	// dispatched ahead of it (Parallelism, Sequential) may take, counted
	// on the worker's clock from the send of its intent's append. A
	// handler runs until the earlier of that deadline and its start plus
	// this timeout; past it the handler's context is canceled, its
	// answer is no longer awaited, and the call is recorded by its frozen
	// class: Safe `error`, any other `unknown`. Under push (Worker.Budget)
	// a batch starts only if its dispatch, each call taking its timeout,
	// fits the time left, and a tool with none is refused.
	Timeout time.Duration
	// Sequential makes a call to the tool a barrier (core.Sequential, for
	// tools with shared state): it starts only once every running call of
	// its step has finished, runs alone, and the calls after it start once
	// it has finished. It orders dispatch, not what the model sees: it
	// enters no agent_rev.
	Sequential bool
	// Run runs one call: its output is an `ok` result; an error is an
	// `error` result reading its text — one asking the model to retry
	// (a core.ToolError with code core.CodeRetry: core.ModelRetry) is
	// marked so (Result.Retry, Worker.MaxModelRetries) — except the
	// errors wrapping ErrOutcomeUnknown.
	Run func(ctx context.Context, c ToolCall) (json.RawMessage, error)
	// Reconcile, when set, asks the system of record whether a call took
	// effect: found with its result when it did, not
	// found when it did not, an error when the system cannot tell. It
	// gets the call as Run would, Key and Attempt included. Recovery asks
	// it only for a maybe-started call that would otherwise end `unknown`
	// (a Never call), under the call's
	// Timeout; a found answer is recorded as the call's `ok` result and
	// Run never runs. Not found runs the call again, a new attempt under
	// the same key, counted against MaxAutoRetries, but only once the old
	// attempt can no longer land: its intent's At plus its frozen
	// deadline (ttl_ms) plus the lease TTL is past on the store clock when the ask
	// starts. Before that the call stays maybe-started and the wake sets
	// its wake for that moment, when recovery asks again; an effect still
	// in flight could answer "not found". An error, no answer in time, or
	// a "not found" with the retries spent leaves the call `unknown`.
	Reconcile func(ctx context.Context, c ToolCall) (found bool, result json.RawMessage, err error)
	// Check, when set, reports whether the tool takes args, a person's
	// edited arguments, as Run would decode them, running nothing: an
	// edit it refuses is recorded as evidence and its wait stays open
	// (decide). Nil: the tool takes any JSON object. It is behaviour,
	// not the agent: it enters no agent_rev.
	Check func(args json.RawMessage) error
	// Refuse, when set, is asked about each first call's arguments before
	// anything else judges it (a grant, Rule, a person): an error is the
	// call's result, and nobody is asked (core's look-alike keys). Unlike
	// Check it decodes nothing with the tool's own code. It enters no
	// agent_rev.
	Refuse func(args json.RawMessage) error
	// Unreadable, when set, is Check for a call a deny grant matches whose
	// arguments are a JSON string: one the tool cannot decode reads its
	// error, not the grant's refusal (capCalls).
	Unreadable func(args json.RawMessage) error
	// Child runs each call as a child session (J12, child.go): a `child`
	// intent, then a session of its own whose input is the call's
	// arguments as text (or what ChildInput makes of them), frozen in the intent, and whose answer is the call's result. Run, Reconcile
	// and Class are not used; Timeout, when set and below
	// DefaultChildTimeout, is how long the parent waits for the child's
	// answer before the step ends `unknown`. A child session's worker
	// holds none (depth 1): the host leaves them out (thread shows a
	// child session's model none of its definition's subagents).
	Child bool
	// Async, with Child, records the call's result once its child session
	// exists: the receipt line naming the child (ADR 0022 D1), in place
	// of the child's answer. The turn goes on without the child, a cancel
	// of it does not reach the child (D4), and the child's answer is kept
	// as an inbox note on the step (delegation.go). The call's child
	// intent freezes it (J9): a deploy that flips it changes agent_rev and
	// leaves the calls in flight as they started.
	Async bool
	// Deliver, with Async, delivers the child's answer to the parent's
	// model when it comes: a notice (DeliveryNotice) in a steer of the
	// open turn, or a turn start when none is open (deliver). The call's
	// child intent freezes it (journal.ChildIntentHead.Deliver) and raises
	// the session's min_reader to DeliverProto. It enters agent_rev.
	Deliver bool
	// maxSubagents, with Child, is the tool's MaxSubagents: above 0, a
	// call's child session is not created while that many child sessions
	// of the session run (findChild). It is how the host
	// schedules, not what the model sees: it enters no agent_rev.
	maxSubagents int
	// agent, with Child, is the name of the agent the tool's child
	// sessions run (RunsAgent), recorded in each child's header
	// (ExtAgent) so any host resolves it. It enters agent_rev: a deploy
	// that hands the tool's calls to another agent changes who runs them.
	agent string
	// input, with Child, is the child's input text from the call's
	// arguments (ChildInput), frozen in the child intent; nil: the
	// arguments as text.
	input func(args json.RawMessage) string
	// prompt, with Child, is the prompt of the tool's child sessions, nil
	// for none (ChildPrompt).
	prompt *RunPrompt
	// Admit, with Child, is the call's dispatch through the host's tool
	// chain (a parent agent's middleware), asked once per call when a
	// wake is about to create the call's child and it does not exist yet
	// (findChild: after the MaxSubagents slot check, so a call that waits
	// for a slot is not asked again on every wake; an Async call that
	// waits is asked before its receipt), under the turn's run context, as a tool's Run would be called. It
	// answers admitted when the chain reached its end: the child is
	// created. Otherwise the chain answered the call itself, out as its
	// `ok` result or err as its `error` result, and no child is ever
	// created for it. A wake that dies before it records that answer asks
	// again. It is behaviour, not the agent: it enters no agent_rev.
	Admit func(ctx context.Context, c ToolCall) (admitted bool, out json.RawMessage, err error)
	// signedChild, with Child, makes each child's header require signed
	// decisions (FlagRequireSigned) whatever the parent's flags: a
	// child's flags are its parent's or its own definition's
	// (SignedChild).
	signedChild bool
}

// ErrPushConfig: a push worker (Worker.Budget > 0) whose model or a tool
// declares no timeout, or one longer than the budget, so a step could
// never start; Wake returns it before it claims. Wake
// also returns it, once released, from an invocation that had work left
// and appended nothing because its next step needs the whole budget or
// more (a timeout equal to the budget never fits once any time has
// passed). A step that fits the budget and not the time this invocation
// had left is no error: Report.Again, Report.Late.
var ErrPushConfig = sentinel.New("wake budget cannot fit a step")

// ErrClaimLost is Wake's answer when another holder's live lease refused
// its claim (journal.ErrLeaseHeld, which it wraps): the wake wrote nothing
// and ran nothing, so the session is not at rest as far as this host can
// tell — that holder may be running the turn, or about to consume a row.
var ErrClaimLost = fmt.Errorf("claim lost: %w", journal.ErrLeaseHeld)

// DefaultToolTimeout is a tool call's fixed deadline when its tool
// declares none (outside push, where a timeout is required).
const DefaultToolTimeout = 5 * time.Minute

// CheckRequestExpiry refuses a Worker.RequestExpiry no wait can carry:
// a wait's deadline_ms is whole milliseconds, at least one
// (journal.ErrNoDeadline under 1ms) and at most journal.MaxOpenTurnAge
// (journal.ErrCap above). 0 is DefaultRequestExpiry. Wake checks it
// before the claim: found only when a call parks, it would fail after
// the model answered, and every retry would ask the model again.
func CheckRequestExpiry(d time.Duration) error {
	switch {
	case d == 0:
		return nil
	case d < time.Millisecond:
		return fmt.Errorf("RequestExpiry %v: under 1ms: %w", d, journal.ErrNoDeadline)
	case d > journal.MaxOpenTurnAge:
		return fmt.Errorf("RequestExpiry %v: above %v: %w", d, journal.MaxOpenTurnAge, journal.ErrCap)
	}
	return nil
}

// DefaultRequestExpiry is a wait's deadline when the worker sets none: a
// wait always has one.
const DefaultRequestExpiry = 24 * time.Hour

// Worker is the configuration of a wake. It holds nothing that survives a
// wake: every Wake claims, reads and folds from the store, so a restarted
// worker is just a new value.
type Worker struct {
	// Store is the session's store. Through a *Views (NewViews) a wake
	// reads the records appended since the view's head, and its appends
	// advance the view; any other store is read whole at each wake.
	Store journal.Store
	Model Model
	Tools []Tool
	// System is the system text every model call is shown, but for a run
	// that stores its own (Prompt).
	System string
	// Prompt, when set, makes the instructions of each run in place of
	// System. The text is made as a run starts, stored in its start and
	// sent with every model call of the run. An error in making it ends the
	// run failed, matching ErrPrompt, before any model call, with the
	// error's text on the record: it names values and never holds one. An
	// open run that began without a stored text gets one the same way,
	// stored with its adopt record, before it goes on. A panic of its
	// functions is such an error. nil: every run that stores no text is
	// sent System.
	Prompt *RunPrompt
	// PromptFailed, when set, is told of each run that ended because its
	// text could not be made, once its end is stored: the turn, the prompt
	// and why, which names values and never holds one. On the wake's
	// goroutine.
	PromptFailed func(turn string, prompt journal.PromptRef, why string)
	// PromptUnused, when set, is told the names of values a run does not
	// use, sorted, once for each reason (Unused constants), and of those a
	// call's child is not given for their type, once for each call. prompt
	// names the prompt, the child's for a call, "" when the program has none.
	// On the wake's goroutine.
	PromptUnused func(prompt, why string, names []string)
	// Config is the model params every call is sent, as sent (the effort
	// level included); nil: none. agent_rev and the model result's cfg
	// hash are taken over these bytes as given, with no
	// re-canonicalisation (journal.Canonicalize refuses floats, which
	// params hold): marshal them deterministically (a struct, or sorted
	// keys), or two workers with the same params get two agent_revs and
	// adopt each other's turns.
	Config json.RawMessage
	// Build names the deployed build in the turn stamp (J13); "": unknown.
	// thread sets weft's version.Version: an adopt across builds reads
	// cause deploy, else config.
	Build   string
	Keyring map[string][]byte // salts by top-level Header.KeyRef; a child session's derives from its parent's (ChildKeyRef, saltIn)
	Holder  string            // the claim's holder (an assignment id)
	TTL     time.Duration     // lease
	// Header is the session's header as the caller just read it; nil: the
	// wake reads it (one List). The wake resolves the session's salt from
	// it before the claim. A session created again under the key
	// meanwhile (the claim returns a header of another Gen) is not woken:
	// the wake ends the lease it took, due now, and returns an error
	// wrapping journal.ErrNotFound (Recreated), having written no record.
	// With Header nil the salt is resolved again from the header the
	// claim returns, and a session created again under another key
	// reference fails with ErrNoSalt after the claim.
	Header *journal.Header
	// RequestExpiry is a request's lifetime, written as deadline_ms on
	// each wait (thread's ApprovalExpiry): a decision offered at or
	// past it does not apply, and the wait expires. An edit's new wait
	// gets a full lifetime of its own. 0: DefaultRequestExpiry; else from
	// 1ms to journal.MaxOpenTurnAge (CheckRequestExpiry).
	RequestExpiry time.Duration
	// DecisionKeys verifies decision signatures, by Sig.KeyID (J14). Wake
	// refuses a ring that fails Keyring.Validate (ErrBadKeyring).
	DecisionKeys Keyring
	// RequireSigned makes the wake take signed decisions only, as
	// FlagRequireSigned does, also of a session whose header does not say
	// so: the header is the store's word, this the worker's own.
	RequireSigned bool
	// Hook, when set, is called at every boundary; true kills the wake
	// there (ErrKilled, no release).
	Hook func(Boundary) bool
	Rand io.Reader // nil: crypto/rand
	// Budget, when > 0, is the push (FaaS) shape: the
	// time one invocation may take, counted from the claim on the store's
	// clock up to its last known now, plus the worker's clock since the
	// store call that gave it. A step (a model call, or a parallel batch of calls) starts
	// only if its timeout fits the time left; otherwise the wake releases
	// with a wake pending (every append that leaves work carries Wake =
	// now) and the next invocation goes on. Under push, ModelTimeout and
	// every tool's Timeout must be set and at most Budget.
	Budget time.Duration
	// ModelTimeout is a model call's timeout, judged against Budget; 0:
	// none (required under push). A call runs under it, counted on Clock
	// from its send: past it the call's context is canceled, nothing it
	// answered is recorded, and the turn ends with reason EndModelError
	// and the timeout in the end record's payload. An automatic
	// compaction, its hooks and every summarizer it asks together, runs
	// under it too (compactTime).
	ModelTimeout time.Duration
	// Clock is the local monotonic clock of the lease timer and the tool
	// deadlines; nil: the system's.
	Clock Clock
	// Compact, when set, is the session's compaction (compact.go): the
	// trigger before each model step, the overflow re-run (a model step
	// that fails with core.ErrContextOverflow compacts, reason overflow,
	// and is asked again once), the hooks. Wake resolves it for the
	// Model's Info (CompactConfig.Resolve: ModelWindows, ModelReserves)
	// and refuses one whose knobs do not fit (ErrCompactConfig). nil: no automatic compaction, and
	// an overflow ends the turn EndModelError, as any model error does.
	Compact *CompactConfig
	// Offers, when set, tells the wake of rows offered to its session
	// while it awaits a model call: each receive on the channel it returns
	// for the session's key is a row offered (stop ends the
	// subscription). The wake then reads the inbox, as it does at each
	// lease renewal during the call (a row offered through another
	// process), and a cancel of the open turn, or a message that
	// interrupts it (BusyInterrupt, BusyRollback), stops the call: the
	// turn then ends canceled as the row is applied. nil: rows offered
	// through this process are found at the renewals too.
	Offers func(journal.SessionKey) (rows <-chan struct{}, stop func())
	// Live, when set, is offered each model call of the wake (Live.Open)
	// and receives what the model streams for it. Nothing it receives is
	// recorded.
	Live Live
	// Observe, when set, reports the session's state log from the records
	// each append commits, and its Metadata rides every call's context
	// (observe.go).
	Observe *Observer
	// ResultCap, when set, is the cap on a result of the named tool, in
	// bytes (core's MaxResultBytes; 0: none). A call's Run caps its own
	// answer; this one is for what a person wrote, a resolve's text and an
	// edit's arguments, which the records hold whole: the model is shown
	// them up to the cap (State.ResultPart). nil: none.
	ResultCap func(tool string) int
	// Stop, when set, is the agent's intended end (core's StopWhen): asked
	// once per model step with calls, when every call of the step has its
	// result, with the turn's steps so far as core's loop shows them to a
	// condition (the last is that step). True ends the turn as a final
	// answer does (reason ""), unless a steer was recorded since: the
	// model is asked again, so a steer always reaches a model call. It is
	// user code: a panic ends the turn EndModelError naming it.
	Stop func(steps []core.StepRecord) bool
	// LateAnswer, when set, is called after the answer of a handler that
	// outlived its deadline was offered to the session's inbox (it
	// replaces the call's `unknown` at the next wake), so the host can
	// wake the session. It may run after Wake has returned, on the
	// handler's goroutine.
	LateAnswer func()
	// MaxSteps is a turn's model-step budget (core.MaxSteps): a turn that
	// has recorded MaxSteps model steps and would ask the model again
	// ends with reason EndMaxSteps instead, after the last step's calls
	// have their results, as core's loop fails a run with
	// core.ErrMaxSteps. It is counted from the turn's records, so it
	// holds across wakes and restarts. 0: no budget.
	MaxSteps int
	// UsageLimit bounds a turn's usage (core.UsageLimit), its model steps'
	// and its calls' child runs' (TurnUsage), and what the child sessions
	// its calls started reported they spent (limitUsage): a turn
	// whose usage, summed from its records, is above it in
	// input or output tokens (a zero field: no bound) and that would ask
	// the model again ends with reason EndUsageLimit and core's
	// ErrUsageLimit text, as core's loop fails a run. A step that ends the
	// turn may overshoot it. A child session's spend counts once its answer
	// is in the records, late or not, and nothing before that: until then
	// it is bounded by its own agent's limit and by what this turn had left
	// when it was created (ExtLimit). Not counted: a session
	// delegated by code, and the session's own summaries.
	UsageLimit core.Usage
	// DetectLoops ends a turn whose last DetectLoops model steps (2 or
	// more; 0: off) asked for the same tool calls — the same names and
	// arguments, in any order — and that would ask the model again, with
	// reason EndLoopDetected and core's ErrLoopDetected text, as core's
	// loop fails a run (core.DetectLoops). It is judged from the turn's
	// records, so arguments are compared as recorded (canonical JSON):
	// two calls that differ only in their JSON's whitespace or key order
	// are the same call here.
	DetectLoops int
	// MaxModelRetries ends a turn in which one tool's results asked the
	// model to retry (core.ModelRetry; Result.Retry) more than
	// MaxModelRetries times in a row and that would ask the model again,
	// with reason EndModelRetries and core's ErrModelRetriesExceeded text,
	// as core's loop fails a run (core.MaxModelRetries). It is counted from
	// the turn's records, so it holds across wakes and restarts: per tool
	// name, in model-step order, each RETRY result counts one, and a step
	// in which the tool has a successful result (as the model reads it,
	// a resolve decision included) resets its count; any other error
	// neither counts nor resets. A RETRY answer over the inline cap is
	// recorded as the cap's error and does not count. 0: no bound.
	MaxModelRetries int
	// MaxRestarts bounds the restarts of a turn's model step:
	// before each model call a wake appends a non-critical model intent,
	// and model intents since the turn's last model result (Turn.Asks) are
	// one call and its restarts — a wake that crashed or was killed while
	// the model ran, or whose append after the model answered failed. A
	// turn that has restarted MaxRestarts times and would ask the model
	// again ends with reason EndRestartLimit and ErrRestartLimit's text
	// instead. It is counted from the turn's records, so it holds across
	// wakes and processes; a model result resets it. The overflow
	// re-ask (a compaction with reason overflow, then the model asked
	// again) is not a restart. 0: DefaultMaxRestarts.
	MaxRestarts int
	// MaxDeliveredTurns bounds the turns deliveries start one after
	// another (DeliveredRun): a delivery at rest that would start one
	// more keeps the child's answer as its note, reason
	// NoteChildUndelivered, and starts no turn; a turn a person's or
	// code's input starts resets the count, and a delivery as a steer
	// of an open turn does not count. 0: DefaultMaxDeliveredTurns.
	MaxDeliveredTurns int
	// Parallelism is the most calls of a model step that run at once
	// (core.Parallelism), as core's loop bounds a step's batch: calls
	// start in call order, a call waits for a slot and no later call
	// overtakes it; 1 runs them one at a time in call order. Their
	// intents are still written in one batch (J9): only their dispatch is
	// ordered, so a crash part way leaves the calls not yet started maybe
	// started, settled by class like any other. 0: no bound.
	Parallelism int
	// Alone, when set, is asked before a model call whose step was cut off
	// before (suspectAsks unanswered intents or more): such a turn may be
	// what kills its worker, and the turns beside it then count a restart
	// each time it does. ok lets the wake call, and done is told once the
	// call is over; !ok makes the wake release the session, due at once,
	// with Report.PutOff.
	Alone func() (done func(), ok bool)
	// Panicked, when set, is told of each panic of a user hook the wake
	// contains (a tool's approval Rule, the Stop condition, a tool's
	// Reconcile, a tool's Park rule), with the hook's name and
	// the panic's value, once per panic.
	Panicked func(hook string, p any)
}

// panicked reports p, a panic of hook, to w.Panicked.
func (w *Worker) panicked(hook string, p any) {
	if w.Panicked != nil {
		w.Panicked(hook, p)
	}
}

// DefaultMaxRestarts is the restart bound of a Worker whose MaxRestarts
// is 0 (the default of pi).
const DefaultMaxRestarts = 5

// DefaultMaxDeliveredTurns is the bound of a Worker whose
// MaxDeliveredTurns is 0.
const DefaultMaxDeliveredTurns = 8

// maxDeliveredTurns is the worker's bound of turns deliveries start in
// a row, its default applied.
func (w *Worker) maxDeliveredTurns() int {
	if w.MaxDeliveredTurns > 0 {
		return w.MaxDeliveredTurns
	}
	return DefaultMaxDeliveredTurns
}

// maxRestarts is the worker's restart bound, its default applied.
func (w *Worker) maxRestarts() int {
	if w.MaxRestarts > 0 {
		return w.MaxRestarts
	}
	return DefaultMaxRestarts
}

// push returns the wake's push budget, nil when the worker is not push,
// or ErrPushConfig when a step could never fit it.
func (w *Worker) push() (*PushBudget, error) {
	if w.Budget <= 0 {
		return nil, nil
	}
	if w.ModelTimeout <= 0 || w.ModelTimeout > w.Budget {
		return nil, fmt.Errorf("%w: model timeout %v, budget %v", ErrPushConfig, w.ModelTimeout, w.Budget)
	}
	b := &PushBudget{Model: w.ModelTimeout, Tools: make(map[string]time.Duration, len(w.Tools)), Rules: map[string]time.Duration{},
		Parallelism: w.Parallelism, Sequential: map[string]bool{}}
	for _, t := range w.Tools {
		if t.Child {
			// A child call starts a session and takes no time here, but
			// its rule is asked in this wake, as any tool's.
			if t.Rule != nil {
				if r := t.ruleBound(); r > w.Budget {
					return nil, fmt.Errorf("%w: tool %q approval rule bound %v, budget %v (the rule's bound counts against the budget: set weft.ApprovalRuleTimeout lower)", ErrPushConfig, t.Name, r, w.Budget)
				}
				b.Rules[t.Name] = t.ruleBound()
			}
			continue
		}
		if t.Timeout <= 0 || t.Timeout > w.Budget {
			return nil, fmt.Errorf("%w: tool %q timeout %v, budget %v", ErrPushConfig, t.Name, t.Timeout, w.Budget)
		}
		if t.Rule != nil {
			// A call its rule is asked about takes the rule's bound before
			// its own timeout: past the budget it could never run.
			if r := t.ruleBound(); r+t.Timeout > w.Budget {
				return nil, fmt.Errorf("%w: tool %q approval rule bound %v and timeout %v, budget %v (the rule's bound counts against the budget: set weft.ApprovalRuleTimeout lower)", ErrPushConfig, t.Name, r, t.Timeout, w.Budget)
			}
			b.Rules[t.Name] = t.ruleBound()
		}
		b.Tools[t.Name] = t.Timeout
		if t.Sequential {
			b.Sequential[t.Name] = true
		}
	}
	return b, nil
}

// ruleBound is how long t's Rule may take to answer one call: its
// RuleTimeout, else core.DefaultApprovalRuleTimeout.
func (t Tool) ruleBound() time.Duration {
	if t.RuleTimeout > 0 {
		return t.RuleTimeout
	}
	return core.DefaultApprovalRuleTimeout
}

func (w *Worker) tool(name string) (Tool, bool) {
	for _, t := range w.Tools {
		if t.Name == name {
			return t, true
		}
	}
	return Tool{}, false
}

func (w *Worker) hit(b Boundary) bool { return w.Hook != nil && w.Hook(b) }

// Wake advances one session: claim, read, fold, then plan and execute
// until it can release with the next wake. It is the one entry point a
// host calls, when Wakes().Due returns the session or after an Offer
// (without Wakes), and it is stateless: any host may call it, any number
// of times, at any moment. A claim loser (the lease is live,
// another host's wake) returns ErrClaimLost having written nothing. An early wake
// (a wait not yet due) writes nothing and releases with the same wake.
//
// Wake times are the store's: every append that leaves work carries
// Wake = the store's last known now (the claim's, a renew's, or the
// previous append's stored At), so a session whose writer dies is due
// again once its lease lapses. The release carries the next wake: the
// earliest open wait's deadline when idle, now while work remains (the
// push budget stopped it), none when nothing waits; a yield states a
// backoff. A release refused because a row arrived after the last inbox
// read (ErrInboxNotEmpty) re-reads the inbox and plans again, so that row
// is never left without a wake.
//
// A hook kill returns ErrKilled with no release. A push invocation
// that wrote nothing since its next step needs the whole budget returns
// ErrPushConfig after its release.
// Any other error returns with no release. Unless it is a real conflict
// (ErrConflict while the lease is still live: a writer bug), the
// wake first self-fences and hands off every answer its handlers give,
// so a held answer is never lost to `unknown`. A lease lost on the
// local timer (ErrLeaseLost) or a failed background renew takes the same
// path; the lease is kept by a timer, never a Renew per call (lease.go).
// A wake whose ctx ended (a host cut it off) then waits for its canceled
// handlers, hands their answers off and ends its lease, the session due
// at once, so the next wake need not wait for the lease to lapse
// (releaseCut).
// After an append whose outcome is unknown it writes nothing more:
// only a new claim, which re-reads the journal, goes on. The inbox is read at the claim, after
// each consume and refused release, and again before any plan that calls
// the model, writes intents, expires a wait or ends the turn once an
// append has come
// since the last read, and before a model answer or a middleware park is
// appended (readInbox; while rows it read still wait, a Stat that shows no
// newer row stands for the read). Before calls held back until then start,
// the wake looks for a stop alone (stopWaits); calls that start together
// with their intents all run after a cancel stored since the read before.
func (w Worker) Wake(ctx context.Context, k journal.SessionKey) error {
	_, err := w.WakeReport(ctx, k)
	return err
}

// Report is what one Wake did beside its error: whether it held the
// session's lease, the head seq its claim read, whether it appended
// anything, and whether it stopped with work left.
type Report struct {
	// Claimed is set once the wake holds the lease: every record it
	// appended has a seq above From, the head its claim read.
	Claimed bool
	From    uint64
	// To is the seq of the last record the wake appended; From while it
	// appended none. The wake's records are those in (From, To].
	To uint64
	// Wrote is set once the wake appended a record, whatever became of it
	// after: a wake that claimed and released without it found nothing to
	// do (an early wake, a turn held for another engine).
	Wrote bool
	// Again is set when a push wake (Budget) released with work left
	// and appended something, or lost the time for its first step (Late):
	// the session is due again at once, for the next invocation. It is set too when the wake claimed a life created
	// again since its caller read the header (Recreated): the wake ended
	// the lease it took on that life, whose own push may have met it, so
	// the new life is due at once.
	Again bool
	// Late is set when a push wake appended nothing since the time left
	// did not fit its next step, which the whole budget fits: the claim or
	// the reads were slow, say. It names the step and the times. Nothing
	// moved, so a host that wakes the session at once may find the same.
	Late string
	// PutOff is set when the wake released with its model call not made,
	// since Worker.Alone refused it: the session is due at once.
	PutOff bool
	// Unfound is set when the wake did the work there was and failed with
	// ErrDamaged for the store's count of unread rows alone (release): the
	// session can still be served.
	Unfound bool
	// Ahead is how far past the store's clock the next wake its release
	// set lies, from the store's time the wake last read (the claim's,
	// or its last append's); zero when it released none ahead, or did
	// not release.
	Ahead time.Duration
}

// WakeReport is Wake that also reports what the wake did (Report),
// whatever its error.
func (w Worker) WakeReport(ctx context.Context, k journal.SessionKey) (Report, error) {
	var rep Report
	err := w.wake(ctx, k, &rep)
	return rep, err
}

// wake is Wake, filling rep as it goes.
func (w Worker) wake(ctx context.Context, k journal.SessionKey, rep *Report) error {
	if w.Rand == nil {
		w.Rand = rand.Reader
	}
	if w.Clock == nil {
		w.Clock = systemClock{}
	}
	budget, err := w.push()
	if err != nil {
		return err
	}
	if err := w.DecisionKeys.Validate(); err != nil {
		return fmt.Errorf("DecisionKeys: %w", err)
	}
	if w.Compact != nil {
		c, err := w.Compact.Resolve(modelInfo(w.Model))
		if err != nil {
			return err
		}
		w.Compact = &c
	}
	if err := CheckRequestExpiry(w.RequestExpiry); err != nil {
		return err
	}
	if w.hit(Boundary{Kind: BClaimBefore}) {
		return ErrKilled
	}
	// The salt is resolved before the claim, from the header (immutable):
	// a wake that cannot resolve it — a keyring of another session under
	// the same key, deleted and created again — never takes the lease,
	// which would block the session's own writer for a TTL.
	var hdr journal.Header
	if w.Header != nil {
		hdr = *w.Header
	} else if hdr, err = journal.ReadHeader(ctx, w.Store, k); err != nil {
		return err
	}
	if len(w.saltOf(hdr)) == 0 {
		return fmt.Errorf("key_ref %q: %w", hdr.KeyRef, journal.ErrNoSalt)
	}
	sent := w.Clock.Now()
	l, err := w.Store.Claim(ctx, k, w.Holder, w.TTL, journal.ReaderRange{Lo: LoopProto, Hi: ReaderProto})
	if errors.Is(err, journal.ErrLeaseHeld) {
		return ErrClaimLost
	}
	if err != nil {
		return err
	}
	rep.Claimed, rep.From, rep.To = true, l.HeadSeq, l.HeadSeq
	if w.hit(Boundary{Kind: BClaimAfter}) {
		return ErrKilled
	}
	ls := newLease(ctx, &w, k, l, sent)
	defer ls.stop()
	if w.Header != nil && (l.Header.Gen != w.Header.Gen || !bytes.Equal(l.Header.Ext[ExtEval], w.Header.Ext[ExtEval])) {
		// Created again under the key since the caller read its header:
		// this wake is not of that life. An import keeps the gen of its
		// file, so the marks that decided whether this worker may run the
		// session are compared too. It ends the lease it took at
		// once, due now, writing no record.
		ls.releaseCut(ctx)
		rep.Again = true
		return Recreated(k)
	}
	salt := w.saltOf(l.Header)
	if len(salt) == 0 {
		return fmt.Errorf("key_ref %q: %w", l.Header.KeyRef, journal.ErrNoSalt)
	}
	given, err := headerLimit(l.Header)
	if err != nil {
		ls.releaseRefused(ctx)
		return err
	}
	givenTurn := ""
	if given != (core.Usage{}) && l.Header.Lineage != nil {
		if givenTurn, err = parentTurnID(l.Header.Lineage); err != nil {
			return err
		}
	}
	// The wake's state is a private copy of the session's view: it folds
	// its own batches into it and never publishes it.
	// One Stat under the lease serves the view and checkRoom: nothing but
	// this wake changes the head, the reserve or the open turn while it
	// holds the lease.
	var st State
	var fresh bool
	var changed map[uint64]bool
	stat, err := w.Store.Stat(ls.ctx, k)
	if err == nil && stat.Gen != l.Header.Gen {
		// Deleted and created again between the claim and the Stat: the
		// lease was of the life that is gone.
		ls.releaseCut(ctx)
		rep.Again = true
		return Recreated(k)
	}
	if err == nil {
		err = viewsOf(w.Store).ViewAt(ls.ctx, k, stat, func(v *View) error {
			st, fresh = v.State.Clone(), forkFresh(l.Header, v.Records)
			changed = changedRecords(v, salt)
			return nil
		})
	}
	if err != nil {
		switch {
		case ctx.Err() != nil:
			ls.releaseCut(ctx)
		case Unreadable(err):
			ls.releaseRefused(ctx)
		}
		return ls.fenced(err)
	}
	x := &wake{w: &w, ctx: ls.ctx, host: ctx, k: k, hdr: l.Header, life: l.Incarnation, salt: salt, signedOnly: w.RequireSigned || RequiresSigned(l.Header), st: st, after: l.HeadSeq, inboxStale: true, fresh: fresh, changed: changed,
		lease: ls, start: l.Now, exec: Exec{Local: map[string]Local{}, Missing: map[string]Missing{}, Push: budget, Prompt: w.Prompt != nil, Tools: w.shapes(),
			ToolsHash: reqHashes(w.request("", nil)).Tools, SignedOnly: w.RequireSigned || RequiresSigned(l.Header), Child: l.Header.Lineage != nil, LeaseTTL: w.TTL, MaxSteps: w.MaxSteps, Parallelism: w.Parallelism,
			UsageLimit: w.UsageLimit, DetectLoops: w.DetectLoops, MaxModelRetries: w.MaxModelRetries, MaxRestarts: w.maxRestarts(),
			Given: given, GivenTurn: givenTurn},
		tools: newHandlers(ls.ctx), intentSent: map[string]time.Time{}, leftOut: map[string]leftOut{}, refused: map[string]Refusal{}, raced: -1, rep: rep}
	// Only this goroutine calls the store. When the wake returns (a kill
	// included), its handlers are canceled and waited for: nothing of a
	// dead wake runs on after it, but for a handler already abandoned past
	// its deadline (see dispatch).
	defer x.tools.close()
	x.ownState()
	if err = x.checkRoom(stat); err == nil {
		err = x.run()
	}
	switch {
	case err == nil, errors.Is(err, ErrKilled), errors.Is(err, ErrPushConfig):
		return err
	case errors.Is(err, journal.ErrConflict) && !x.lease.lost():
		return err
	}
	x.selfFence()
	err = x.handOff(err)
	if ctx.Err() != nil {
		// Cut off by the host: the handlers, canceled, answer soon, and
		// the wake's return waits for them all the same (handlers.close).
		for x.handling() {
			x.complete(<-x.tools.done)
		}
		err = x.handOff(err)
		x.lease.releaseCut(ctx)
	} else if Unreadable(err) {
		x.lease.releaseRefused(ctx)
	}
	return err
}

// handling reports whether a handler of the wake still runs.
func (x *wake) handling() bool {
	for _, l := range x.exec.Local {
		if l.Phase == LocalRunning {
			return true
		}
	}
	return false
}

// wake is the state of one Wake call. It dies with the call.
type wake struct {
	w *Worker
	// estimateErr is the first failure of the Estimator in this wake
	// (compactFailed): reported once, and the Estimator is not asked
	// again.
	estimateErr error
	// compactLate says that an automatic compaction of this wake ran out
	// of its time (autoCompact): the trigger rests until the next wake.
	compactLate bool
	// compactRan says that a compaction ran (its hooks, trimmer or summary
	// call: leased) and no look for a stop came after it (stopCompacted), nor
	// a read of the inbox (readInbox).
	compactRan bool
	// ctx is the lease's context: the watchdog cancels it at the lost
	// point. host is the caller's, for the hand-off after self-fencing.
	ctx   context.Context
	host  context.Context
	k     journal.SessionKey
	hdr   journal.Header // the session's header, as the claim read it
	life  string         // the life of the session the claim was taken in (Lease.Incarnation)
	lease *lease
	salt  []byte
	// signedOnly: only signed decisions count: the session's header carries
	// FlagRequireSigned, or the worker requires them (Worker.RequireSigned).
	signedOnly bool
	st         State
	after      uint64                              // the head seq
	start      time.Time                           // the store's now at the claim: the push budget counts from it
	exec       Exec                                // what the wake knows beside the journal
	stamps     map[journal.PromptRef]journal.Stamp // the worker's stamp by prompt (stamp)
	tools      *handlers
	// intentSent holds, by step, the local time the append of the
	// intent this wake committed was sent: its fixed deadline counts
	// from there.
	intentSent map[string]time.Time
	// leftOut holds, by step, the values a child intent built and not yet
	// stored leaves out (tellLeftOut).
	leftOut map[string]leftOut
	// refused is why the wake kept each person's decision it wrote as
	// evidence, by record id (decide), for its approval.decision record.
	refused map[string]Refusal
	// spans are the spans of the model calls this wake made, by model step
	// (stepCtx).
	spans map[string]trace.SpanContext
	sent  time.Time // local time the last append was sent
	// fixed names, while appendIntents writes them, the intents of calls
	// that never started (IntentSpec.Until): their ttl_ms is the deadline
	// they froze, which freezeDeadlines keeps.
	fixed map[string]bool

	// The inbox as last read (see Wake).
	inbox        []journal.InboxRow
	inboxStale   bool
	inboxAppends int      // appends at the last read
	inboxSeq     uint64   // the newest row a read has shown
	inboxOwn     bool     // inbox is the wake's own copy, not the slice the store returned
	consumed     []uint64 // the rows of inbox that appends since the last read consumed
	appends      int      // appends made in this wake
	looked       int      // appends at the last look for a stop (stopWaits)
	stopSeen     bool     // a look found a stop, and the inbox was not read since
	// raced is x.appends at the last growth the store refused for want
	// of room (errRoomRace), -1 for none: the wake re-plans after one,
	// and fails on a second with no append between.
	raced int
	// unfound counts the releases in a row the store refused for an unread
	// row that no inbox read since has found (release).
	unfound int

	// answered: this wake offered a child session's answer to its parent
	// (answerParent).
	answered bool
	// childState is the state of each child whose answer this wake keeps
	// as a note, by step (noteChild): what a delivering call's
	// subagent.result record says (observe).
	childState map[string]string
	// fresh: the session is a fork holding only what Fork imported
	// (forkFresh); its first committed append reports the fork (observe).
	fresh bool
	// changed is the seqs of the records a call may run from that were
	// changed in the store since they were written (changedRecords).
	changed map[uint64]bool
	// rep is the caller's Report: release sets Again.
	rep *Report
}

// run plans and executes until the wake releases.
func (x *wake) run() error {
	for {
		x.drain()
		if x.inboxStale {
			if err := x.readInbox(); err != nil {
				return err
			}
		}
		if x.exec.Push != nil {
			x.exec.Push.Remaining = x.remaining()
		}
		if x.exec.Parks == nil {
			x.exec.Parks = x.pendingParks()
		}
		x.readStop()
		x.exec.Stamp = x.stamp(nil)
		if t := x.st.open(); t != nil {
			x.exec.Stamp = x.stamp(t.Prompt) // the run's own version, not the program's
		}
		acts, err := Plan(x.st, x.exec, x.inbox, x.lease.now)
		if err != nil {
			return err
		}
		if x.inboxAppends != x.appends && (decides(acts) || x.st.startsUndisputed(acts)) {
			x.inboxStale = true
			continue
		}
		stopped := false // a stop waits: only results are stored before it
	acts:
		for i, a := range acts {
			stopped = stopped || x.stopWaits(a)
			if stopped && a.Kind != ActRecordResult {
				continue
			}
			if a.Kind == ActDispatch {
				if err := x.markStarted(acts[i:]); err != nil {
					return err
				}
			}
			released, err := x.do(a)
			if errors.Is(err, errRoomRace) && x.raced != x.appends {
				x.raced = x.appends // re-plan with the rows that took the room
				break acts
			}
			if err != nil || released {
				return err
			}
		}
		if stopped {
			if err := x.takeStop(); err != nil {
				return err
			}
		}
	}
}

// stopWaits looks for a stop before a, a dispatch or a child to create,
// when records were appended since the last look at the inbox: a cancel of
// the open turn, or a message that interrupts it (endsOpenTurn), offered
// since. A stop it found stays found until the inbox is read (readInbox),
// which alone says whether it still stands. A look that fails tells of none: the append of the start itself
// tells of a lost lease or store. Nor does the wake look while a call
// whose started mark is stored has not been dispatched: if it ended
// before that, the call would be unknown.
func (x *wake) stopWaits(a Action) bool {
	if a.Kind != ActDispatch && a.Kind != ActChild || x.appends == x.inboxAppends || x.appends == x.looked {
		return false
	}
	if x.stopSeen {
		return true
	}
	for step, l := range x.exec.Local {
		if ts := x.st.Steps[step]; l.Phase == LocalFresh && ts != nil && ts.Current().Started {
			return false
		}
	}
	if stop, err := x.endsOpenTurn(); err == nil && stop {
		x.stopSeen = true
		return true
	}
	x.looked = x.appends
	return false
}

// takeStop has the inbox read again, to apply the stop stopWaits found,
// once the calls of this wake that run have ended and their results are
// stored.
func (x *wake) takeStop() error {
	for _, l := range x.exec.Local {
		if l.Phase == LocalRunning {
			_, err := x.do(Action{Kind: ActWait})
			return err
		}
	}
	x.inboxStale = true
	return nil
}

// errRoomRace wraps a segment_records refusal of an append (nothing
// stored): a row offered after the wake's last inbox read took the room
// the batch grew into (journal.CheckBatchRoom). append has folded the
// state again from the store and marked the inbox stale, so the next
// plan judges the growth with that row counted and takes a no-room path
// (the turn ends model_error, a call settles as recovery would) instead
// of failing the wake.
var errRoomRace = errors.New("the store refused the append for want of room")

// ownState gives the wake's copy of the session's state what only a wake
// knows: the tools' result caps and, for a signed-only session, which
// grants a signed decision stands behind. Nobody clones that copy, so a
// step it copied stays its own over its appends (State.ownStep).
func (x *wake) ownState() {
	x.st.owned = map[string]bool{}
	x.st.capOf = x.w.ResultCap
	if x.signedOnly {
		x.st.vouches = x.vouched
	}
}

// refold replaces the wake's state with a private copy of the session's
// view, after an append the store refused: the batch was folded in
// first.
func (x *wake) refold() error {
	if err := viewsOf(x.w.Store).View(x.ctx, x.k, func(v *View) error {
		x.st, x.changed = v.State.Clone(), changedRecords(v, x.salt)
		x.ownState()
		return nil
	}); err != nil {
		return x.lease.fenced(err)
	}
	x.inboxStale = true
	return nil
}

// readInbox reads the inbox. Besides the reads before a plan (run), a
// check of the room the open turn may grow into reads it again before
// the growth is appended (an answer, a middleware park): rows that
// landed while the model or a handler ran hold room (held), and a check
// that counts them refuses the growth cleanly where the store would
// refuse the append (journal.CheckBatchRoom).
//
// While rows it read are left, it does not read them again after each one
// it takes, which would cost the square of their number: when Stat shows
// that nothing but its own appends happened since (onlyMine), those rows are
// the inbox: only an append consumes a row, and only an erase, or a delete,
// changes one.
func (x *wake) readInbox() error {
	if x.exec.rows == nil {
		x.exec.rows = &rowCache{}
	}
	left := x.inbox
	for _, seq := range x.consumed {
		x.exec.rows.consumed(seq)
		i := 0
		for i < len(left) && left[i].Seq != seq {
			i++
		}
		switch {
		case i == 0 && len(left) > 0:
			left = left[1:]
		case i < len(left):
			if !x.inboxOwn {
				left, x.inboxOwn = slices.Clone(left), true
			}
			left = slices.Delete(left, i, i+1)
		}
	}
	same := false
	if len(left) > 0 {
		stat, err := x.w.Store.Stat(x.ctx, x.k)
		if err != nil {
			return x.lease.fenced(err)
		}
		same = x.onlyMine(stat)
	}
	if !same {
		in, err := x.w.Store.Inbox(x.ctx, x.k, 0)
		if err != nil {
			return x.lease.fenced(err)
		}
		x.exec.rows.read(left, in)
		left, x.inboxOwn = in, false
		for i := range in {
			x.inboxSeq = max(x.inboxSeq, in[i].Seq)
		}
	}
	x.inbox, x.consumed, x.inboxStale, x.inboxAppends = left, nil, false, x.appends
	x.stopSeen = false
	x.compactRan = false // this read is the look
	if len(left) > 0 {
		x.unfound = 0
	}
	return nil
}

// onlyMine reports that stat shows the life of the session this wake
// claimed, its journal at the wake's last append, and no inbox row newer
// than those the wake has read. A row a read left out (a store whose reads
// lag) is newer than those, so the inbox is read again. It is also read
// again before each plan when the newest row was consumed before this wake:
// nothing tells that row from one left out, which may be a cancel.
func (x *wake) onlyMine(stat journal.Stat) bool {
	return stat.Incarnation == x.life && stat.Status == journal.StatusOpen && stat.HeadSeq == x.after && stat.InboxSeq == x.inboxSeq
}

// maxUnfound is how many releases in a row the store may refuse for an unread
// row the inbox does not hold. Only the lease's holder consumes a row, so one
// is a contradiction already. The wake looks again after unfoundPause, then
// after twice that, before it says so: a store whose reads lag shows the row.
const (
	maxUnfound   = 4
	unfoundPause = 25 * time.Millisecond
)

// decides reports a plan that starts new work, closes a wait on time or
// ends the turn: a model call, an intent batch, a reconcile ask, an expiry
// or a turn end, or records a person's answer to a call the tool may just
// have answered itself. A row that landed since the last read (a cancel, a decision in time) must
// be judged before it.
func decides(acts []Action) bool {
	for _, a := range acts {
		switch a.Kind {
		case ActCallModel, ActAppendIntents, ActExpire, ActEndTurn, ActReconcile, ActResolve:
			return true
		case ActAdopt:
			return a.Text // a cancel read first spares the turn a text
		}
	}
	return false
}

// do executes one action. released reports that the wake let go of the
// session (released, or yielded).
func (x *wake) do(a Action) (released bool, err error) {
	switch a.Kind {
	case ActWait:
		c, err := await(x.lease, x.tools.done)
		if err != nil {
			return false, err
		}
		x.complete(c)
		return false, nil
	case ActRelease:
		return x.release(a)
	case ActYield:
		return true, x.yield()
	case ActAdopt:
		return false, x.adopt(a)
	case ActStartTurn:
		if a.Input != nil {
			return false, x.startQueued(*a.Input)
		}
		return false, x.consumeMessage(a.Row, a.TurnID, journal.PhaseStart)
	case ActQueueInput:
		return false, x.consumeMessage(a.Row, a.TurnID, journal.PhaseQueued)
	case ActEvidence:
		return false, x.evidence(a.Row, a.Note)
	case ActCallModel:
		return x.callModelAlone()
	case ActAppendIntents:
		return false, x.appendIntents(a.Intents, a.Settle)
	case ActDispatch:
		return false, x.dispatch(a.Step, a.Attempt)
	case ActRecordResult:
		return false, x.recordResult(a)
	case ActEndTurn:
		return false, x.endTurn(a.Status, a.Payload, a.Causes...)
	case ActDecide:
		return false, x.decide(a)
	case ActExpire:
		return false, x.expire(a.Step)
	case ActCancel:
		return false, x.cancel(a)
	case ActSteer:
		return false, x.steer(a.Row, a.TurnID)
	case ActNoteCancel:
		return false, x.noteCancel(a.Row)
	case ActLateResult:
		return false, x.lateResult(a)
	case ActResolve:
		return false, x.resolve(a)
	case ActReconcile:
		return false, x.reconcile(a)
	case ActGrant:
		return false, x.consumeGrant(a.Row)
	case ActRevoke:
		return false, x.consumeRevoke(a.Row)
	case ActChild:
		return false, x.findChild(a)
	case ActSession:
		return false, x.consumeSession(a.Row)
	case ActDeliver:
		return false, x.deliver(a)
	}
	return false, fmt.Errorf("unknown action %v", a.Kind)
}

// suspectAsks is how many model intents with no recorded answer make a
// turn one to ask alone (Worker.Alone): so many that two more would end it
// (ErrRestartLimit), four under DefaultMaxRestarts. Fewer say little: each
// deploy leaves one on every turn it cuts, and asking those turns one at a
// time would hold them all up. Under a bound of one or two restarts it is
// the bound itself, one more ends the turn: a single deploy puts nothing in
// the line under two, and under one there is no room to wait longer.
func (w *Worker) suspectAsks() int {
	n := w.maxRestarts()
	return max(min(2, n), n-1)
}

// callModelAlone is callModel for a step Worker.Alone lets in now, and a
// release for one it does not.
func (x *wake) callModelAlone() (released bool, err error) {
	if x.w.Alone == nil || x.st.open().Asks < x.w.suspectAsks() {
		return false, x.callModel()
	}
	done, ok := x.w.Alone()
	if ok {
		defer done()
		return false, x.callModel()
	}
	x.rep.PutOff = true
	released, err = x.release(Action{})
	x.rep.PutOff = released
	return released, err
}

// release lets go of the session with its next wake: the earliest open
// wait's deadline from its stored At when idle (an early wake that wrote
// nothing re-arms it here), else now (the push budget stopped it
// with work left). A row that landed since the last inbox read refuses it; the wake
// reads the inbox and plans again. Refused maxUnfound times in a row with
// no row to be found, the store's count of unread rows is wrong and no release
// can succeed: ErrDamaged. A push invocation that releases with
// work left having appended nothing, its next step needing the whole
// budget or more, returns ErrPushConfig once released: no invocation can
// start that step, so the host is told rather than woken forever for
// nothing. One whose next step fits the budget lost the time on its way
// there and reports it (Report.Late); one that waits for a landing moment
// has its wake ahead and is due then.
// a names the step that did not fit and the time it needs (Unfit, Need).
func (x *wake) release(a Action) (bool, error) {
	if x.w.hit(Boundary{Kind: BReleaseBefore}) {
		return false, ErrKilled
	}
	if err := x.answerParent(); err != nil {
		return false, err
	}
	next := x.nextWake()
	err := x.lease.release(next)
	if errors.Is(err, journal.ErrInboxNotEmpty) {
		x.unfound++
		if x.unfound >= maxUnfound {
			x.rep.Unfound = true
			return false, fmt.Errorf("%w: the store counts an unread inbox row, and the inbox holds none", ErrDamaged)
		}
		if x.unfound > 1 {
			select { // the store's time, not the lease clock's
			case <-time.After(unfoundPause << (x.unfound - 2)):
			case <-x.ctx.Done():
			}
		}
		x.inbox, x.exec.rows, x.inboxStale = nil, nil, true // a row it does not know: read them all
		return false, nil
	}
	if err != nil {
		return false, err
	}
	x.rep.Ahead = max(next.Sub(x.lease.now), 0)
	if x.w.hit(Boundary{Kind: BReleaseAfter}) {
		return false, ErrKilled
	}
	if p := x.exec.Push; p != nil && !idle(x.st) && !x.rep.PutOff {
		switch {
		case x.appends > 0:
			x.rep.Again = true
		case a.Need >= x.w.Budget:
			return true, fmt.Errorf("%w: no step fits the budget: %s, %v left of %v when the invocation planned", ErrPushConfig, a.Unfit, p.Remaining, x.w.Budget)
		case x.rep.Ahead == 0:
			x.rep.Again = true
			x.rep.Late = fmt.Sprintf("%s, %v left of %v when the invocation planned", cmp.Or(a.Unfit, "the next step did not fit"), p.Remaining, x.w.Budget)
		}
	}
	return true, nil
}

// yield releases without writing: the open turn is too new
// for this engine, or held for another agent_rev. It states a next wake all the same, so the session is not
// lost to Due: now plus the lease TTL (a backoff, so a worker that can
// continue the turn gets it), or an open wait's deadline if that comes
// first and is still ahead. A deadline already past is not used: it
// would make the session due at once, and every worker that cannot write
// it would claim and yield it in a hot loop. A refused release (rows are
// waiting) leaves the lease to lapse.
func (x *wake) yield() error {
	if x.w.hit(Boundary{Kind: BReleaseBefore}) {
		return ErrKilled
	}
	wake := x.lease.now.Add(x.w.TTL)
	if d := waitDeadline(x.st); d.After(x.lease.now) && d.Before(wake) {
		wake = d
	}
	err := x.lease.release(wake)
	if err == nil {
		x.rep.Ahead = wake.Sub(x.lease.now)
	}
	if err != nil && !errors.Is(err, journal.ErrInboxNotEmpty) {
		return err
	}
	return nil
}

// nextWake is the wake time the state leaves: now while work remains, so a
// session whose writer dies or stops is due again once its lease is free
// (J11), a child step not found in this wake and a child's answer not
// offered in this wake included (child.go); else the earliest open wait's
// or child step's deadline (child.go); else none. Work that waits only for landing moments
// (every pending step an open wait, a child's answer, or a Reconcile "not
// found" asked before its attempt could no longer land) wakes at the
// earliest of them plus a millisecond, the first store time past it, or
// an open wait's deadline if that comes first.
func (x *wake) nextWake() time.Time {
	if x.childToFind() || x.owesAnswer() {
		return x.lease.now
	}
	if !idle(x.st) {
		if w := x.landingWake(); !w.IsZero() {
			return w
		}
		return x.lease.now
	}
	return waitDeadline(x.st)
}

// landingWake is the wake of an open turn whose pending steps wait only
// for landing moments or decisions (nextWake); zero when any other work
// remains or no step waits for a landing moment.
func (x *wake) landingWake() time.Time {
	t := x.st.Turn()
	if t == nil || t.Ended {
		return time.Time{}
	}
	var w time.Time
	for _, id := range x.st.Pending() {
		ts := x.st.Steps[id]
		if ts.Open() || ts.awaitsChild() {
			continue
		}
		m, ok := x.exec.Missing[id]
		if !ok || !m.held(ts.Current().Attempt) {
			return time.Time{}
		}
		if at := m.Landing.Add(time.Millisecond); w.IsZero() || at.Before(w) {
			w = at
		}
	}
	if d := waitDeadline(x.st); !w.IsZero() && !d.IsZero() && d.Before(w) {
		w = d
	}
	return w
}

// waitDeadline is the earliest deadline of an open wait or of a child
// step awaiting its child's answer, counted from its stored At, or zero.
func waitDeadline(s State) time.Time {
	var w time.Time
	for _, ts := range s.Steps {
		var d time.Time
		switch {
		case ts.Open() && ts.Wait.Head.DeadlineMs > 0:
			d = ts.Wait.At.Add(time.Duration(ts.Wait.Head.DeadlineMs) * time.Millisecond)
		case ts.awaitsChild() && ts.Current().DeadlineMs > 0:
			cur := ts.Current()
			d = cur.At.Add(time.Duration(cur.DeadlineMs) * time.Millisecond)
		default:
			continue
		}
		if w.IsZero() || d.Before(w) {
			w = d
		}
	}
	return w
}

// idle reports a state with nothing to do until a row or a deadline
// arrives: no open turn and no queued input, or an open turn whose every
// pending step is an open approval wait or awaits its child's answer
// (parked).
func idle(s State) bool {
	t := s.Turn()
	if t == nil || t.Ended {
		return len(s.Queued) == 0
	}
	p := s.Pending()
	if len(p) == 0 {
		return false
	}
	for _, id := range p {
		if ts := s.Steps[id]; !ts.Open() && !ts.awaitsChild() {
			return false
		}
	}
	return true
}

// append is the wake's only path to Store.Append. It folds the batch into
// the wake's state first, with the seqs the fenced append must give (any
// error ends the wake), so the batch carries the wake time the state after
// it leaves (nextWake). The store sets At at commit, so the fold first
// uses the wake's now; once Append returns the stored At, the batch's
// intents and waits take it, since their durations count from it. A wait
// deadline the batch carries is therefore early by the time the store
// clock moved since the last store call (accepted): the release
// that follows re-arms it exactly, and an early wake writes nothing and
// re-arms it too. A batch holding a turn start raises min_reader to
// LoopProto in the same append (J8, minReader). It carries the reserve
// the state after it holds (reserveOf), so no row the store takes later
// eats into the room the open turn needs to close. An append that
// consumed a row marks the inbox stale. One the store refuses for want of
// room is errRoomRace, the state folded again from the store (refold).
func (x *wake) append(b journal.Batch, step string) error {
	if x.w.hit(Boundary{Kind: BAppendBefore, Step: step}) {
		return ErrKilled
	}
	if err := x.freezeDeadlines(b.Records); err != nil {
		return err
	}
	for i, r := range b.Records {
		r.Seq, r.At = x.after+uint64(i)+1, x.lease.now
		if err := x.st.Apply(journal.StoredRecord{Record: r}); err != nil {
			return err
		}
	}
	b.Wake = x.nextWake()
	b.MinReader = minReader(b.Records)
	b.Reserve, b.OpenTurn = x.reserve(), openTurnOf(&x.st)
	x.sent = x.lease.clock.Now()
	seqs, at, err := x.lease.append(x.after, b)
	var ce *journal.CapError
	if errors.As(err, &ce) && ce.Cap == journal.CapSegmentRecords {
		if rerr := x.refold(); rerr != nil {
			return errors.Join(err, rerr)
		}
		return fmt.Errorf("%w: %w", errRoomRace, err)
	}
	if err != nil {
		return err
	}
	if x.w.hit(Boundary{Kind: BAppendAfter, Step: step}) {
		return ErrKilled
	}
	if seqs[0] != x.after+1 {
		return fmt.Errorf("append gave seq %d after %d", seqs[0], x.after)
	}
	x.setAt(b.Records, seqs[0], seqs[len(seqs)-1], at)
	x.observe(b.Records, seqs, at)
	x.after = seqs[len(seqs)-1]
	x.appends++
	x.rep.Wrote, x.rep.To = true, x.after
	x.unwait()
	x.tellLeftOut(b.Records)
	x.tellPromptFailed(b.Records)
	if len(b.Consume) > 0 {
		x.consumed, x.inboxStale = append(x.consumed, b.Consume...), true
	}
	return nil
}

// freezeDeadlines sets the ttl_ms of each tool intent in recs, a batch
// about to be appended, to its frozen deadline: the time
// from the append its call may take, waiting for the calls ahead of it
// under Parallelism and Sequential, then running. Each intent comes with
// its own timeout as ttl_ms (intentRecord); schedule lays them out in
// order as gate dispatches them, and a call's deadline is where its
// timeout ends. When the rules can hold a call back (a Parallelism bound,
// a Sequential call in the batch or running), the batch starts once the
// calls this wake already runs or holds are past their own deadlines
// (gate dispatches it after them), so their time left on the local clock
// leads every deadline. A batch nothing holds back keeps each own
// timeout. A child intent is not gated, and an intent a fork copied is
// never dispatched: neither changes. Nor does the intent of a call that
// never started (x.fixed): it keeps the deadline it froze before,
// and the schedule counts it, at what is left of that, ahead of the
// calls after it.
func (x *wake) freezeDeadlines(recs []journal.Record) error {
	var idx []int
	var heads []journal.ToolIntentHead
	var durs []time.Duration
	var seq []bool
	in := map[string]bool{}
	gated := x.exec.Parallelism > 0
	for i, r := range recs {
		if r.Kind != journal.KindTool || r.Phase != journal.PhaseIntent {
			continue
		}
		var h journal.ToolIntentHead
		if err := json.Unmarshal(r.Head, &h); err != nil {
			return err
		}
		if h.Origin != nil {
			continue
		}
		var p intentPayload
		if err := json.Unmarshal(r.Payload.Inline, &p); err != nil {
			return err
		}
		sq := x.exec.Tools[p.Name].Sequential
		gated = gated || sq
		idx, heads, in[r.Step] = append(idx, i), append(heads, h), true
		durs, seq = append(durs, time.Duration(h.TTLMs)*time.Millisecond), append(seq, sq)
	}
	if !gated {
		return nil
	}
	var ahead time.Duration // the time left to the calls this wake already runs or holds
	now := x.lease.clock.Now()
	for step, l := range x.exec.Local {
		ts := x.st.Steps[step]
		if in[step] || ts == nil || l.Phase != LocalFresh && l.Phase != LocalRunning || ts.Current().Child != "" {
			continue
		}
		cur := ts.Current()
		ahead = max(ahead, x.intentSent[step].Add(time.Duration(cur.Head.TTLMs)*time.Millisecond).Sub(now))
	}
	for k, end := range schedule(durs, seq, x.exec.Parallelism) {
		ms := ceilMillis(ahead + end)
		if ms == heads[k].TTLMs || x.fixed[recs[idx[k]].Step] {
			continue
		}
		heads[k].TTLMs = ms
		h, err := journal.CanonicalHead(heads[k])
		if err != nil {
			return err
		}
		recs[idx[k]].Head = h
	}
	return nil
}

// setAt gives recs, a batch just appended at seqs from..to, the store-set
// At of the batch, where the fold keeps it: intents, waits and grants. The
// step of such an intent or wait is x.st's own since it was folded in
// (State.step).
func (x *wake) setAt(recs []journal.Record, from, to uint64, at time.Time) {
	in := func(seq uint64) bool { return seq >= from && seq <= to }
	for _, r := range recs {
		ts := x.st.Steps[r.Step]
		if ts == nil || r.Kind != journal.KindWait && r.Phase != journal.PhaseIntent {
			continue
		}
		if ts.Wait != nil && in(ts.Wait.Seq) {
			ts.Wait.At = at
		}
		for i := range ts.Intents {
			if in(ts.Intents[i].Seq) {
				ts.Intents[i].At = at
			}
		}
	}
	for _, g := range x.st.Grants {
		if in(g.Seq) {
			g.At = at
		}
	}
}

// completion is a handler's answer, sent from its goroutine.
type completion struct {
	step    string
	attempt uint32
	status  string
	payload []byte
	usage   core.Usage // what its child runs had spent by then
	// late: an `unknown` whose handler may still answer, through
	// lateAnswer.
	late bool
}

// meter sums what one call's child runs spent (ToolCall.Spent).
type meter struct {
	mu sync.Mutex
	u  core.Usage
}

func (m *meter) add(u core.Usage) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.u = m.u.Add(u)
}

func (m *meter) total() core.Usage {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.u
}

// handlers runs a wake's tool handlers, each in its own goroutine, and
// carries their answers back to the wake's goroutine.
type handlers struct {
	ctx    context.Context // every handler's context; canceled on self-fencing
	cancel context.CancelFunc
	done   chan completion
	stop   chan struct{} // closed when the wake returns: answers are dropped
	wg     sync.WaitGroup
}

func newHandlers(ctx context.Context) *handlers {
	hctx, cancel := context.WithCancel(ctx)
	return &handlers{ctx: hctx, cancel: cancel, done: make(chan completion), stop: make(chan struct{})}
}

// close cancels every handler, drops their answers and waits for them.
func (h *handlers) close() {
	h.cancel()
	close(h.stop)
	h.wg.Wait()
}

// selfFence stops the wake acting on the session: every
// running handler's context is canceled, and the wake dispatches and asks
// nothing more (its loop has returned). A handler that then fails answers
// `unknown`; it is handed off like any other answer.
func (x *wake) selfFence() { x.tools.cancel() }

// dispatch keeps the lease, then starts the handler under the intent's
// fixed deadline: ttl_ms from the send of the intent's
// append, on the worker's clock (every intent this wake writes freezes
// one, never 0, covering the calls gate dispatches ahead of it:
// freezeDeadlines). The handler runs until the earlier of that deadline
// and its start plus its tool's own timeout (DefaultToolTimeout when it
// declares none), so a call held back in the queue still gets its own
// timeout; a deadline already past is not dispatched at all and the
// call ends `canceled` (it never ran), or `unknown` when an earlier
// attempt of it may have taken effect (ranBefore; a Safe call has no
// effect).
// The handler's context tells that deadline (withBound). Its answer
// comes back on tools.done and
// is recorded by the wake's goroutine, one append per result. A handler
// error after self-fencing canceled it is an unknown outcome, not a
// failure. Past the deadline its context is canceled and its answer is
// no longer awaited: the call is recorded by its frozen class (Safe
// `error`, any other `unknown`; it may still take effect late), and an
// answer the handler gives later is offered to the inbox from the
// attempt's holder (lateAnswer), to replace that `unknown`.
func (x *wake) dispatch(step string, attempt uint32) error {
	cur := x.st.Steps[step].Current()
	if err := x.allowed(step); err != nil { // a refused append reads the records again (refold)
		return err
	}
	if x.w.hit(Boundary{Kind: BToolBefore, Step: step}) {
		return ErrKilled
	}
	if err := x.lease.keep(); err != nil {
		return err
	}
	x.exec.Local[step] = Local{Attempt: attempt, Phase: LocalRunning}
	t, ok := x.w.tool(cur.Name)
	call := ToolCall{Step: step, CallID: cur.Call, Attempt: attempt, Key: cur.Head.Key, Args: bytes.Clone(cur.Args), Approved: len(cur.Head.Authz) > 0,
		Live: x.toolLive(step), Index: x.st.models[cur.Model][1], Turn: x.observedRun(x.stepTurn(x.st.Steps[step])).TurnID}
	ttl := time.Duration(cur.Head.TTLMs) * time.Millisecond
	deadline, now := x.intentSent[step].Add(ttl), x.lease.clock.Now()
	limit := t.Timeout
	if limit <= 0 {
		limit = DefaultToolTimeout
	}
	at := now.Add(limit)
	if deadline.Before(at) {
		at = deadline
		if ttl > limit { // held back: the calls ahead took part of its deadline
			limit = deadline.Sub(now).Round(time.Millisecond)
		}
	}
	timer := x.lease.clock.TimerAt(at)
	late := !now.Before(deadline) // the append, or the calls ahead, took the whole deadline
	tctx := x.withDenyGrants(x.stepCtx(x.tools.ctx, cur.Model))
	// A call not dispatched now whose earlier attempt may have taken
	// effect did not "never run".
	unknown := x.st.Steps[step].ranBefore() && cur.Head.Class != journal.ClassSafe
	spent := new(meter)
	call.Spent = spent.add
	// The goroutine reads nothing the wake changes: x.st is folded into, and
	// replaced (refold), while handlers run.
	offer := x.lateAnswer(step, cur.Name, attempt, cur.Head.Holder)
	h := x.tools
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		defer timer.Stop()
		var c completion
		switch {
		case (late || !ok) && unknown:
			c = completion{step: step, attempt: attempt, status: journal.ToolUnknown, payload: notRerunPayload}
		case ok && late: // never started: its context would end at once
			c = completion{step: step, attempt: attempt, status: journal.ToolCanceled,
				payload: errorPayload(fmt.Errorf("tool %q was not started: its %v deadline passed before it could be dispatched", t.Name, ttl))}
		case ok:
			c = run(withBound(tctx, x.lease.clock, at), t, call, timer, func() bool { return !x.lease.clock.Now().Before(at) }, limit, cur.Head.Class, offer)
			c.usage = spent.total() // a child that returns after the deadline is not counted, as in a run
		default:
			c = completion{step: step, attempt: attempt, status: journal.ToolError, payload: errorPayload(core.NoSuchTool(cur.Name))}
		}
		select {
		case h.done <- c:
		case <-h.stop:
		}
	}()
	return nil
}

// answer is a handler's return.
type answer struct {
	out json.RawMessage
	err error
}

// run calls the handler and waits for its answer or the deadline timer,
// whichever comes first. A handler past its deadline is abandoned with
// its context canceled: its goroutine ends when it returns, and an
// answer of its own (a result, or an error that is not its context's,
// an unknown outcome) goes to late — unless the call is Safe,
// whose deadline result is a definite error no answer replaces. ctx tells
// the deadline, so a handler can fail at it by its own timer: past
// reports whether it has passed, and an error given then is a late
// answer, whichever the select saw first.
func run(ctx context.Context, t Tool, call ToolCall, deadline Timer, past func() bool, limit time.Duration, class string, late func(status string, payload []byte)) completion {
	c := completion{step: call.Step, attempt: call.Attempt, status: journal.ToolOK}
	tctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ans := make(chan answer, 1)
	ended := seam.Running(ctx)
	go func() {
		defer ended()
		out, err := t.Run(tctx, call)
		ans <- answer{out, err}
	}()
	expired := func() completion {
		c.status, c.payload = journal.ToolUnknown, unknownPayload(fmt.Sprintf("tool %q did not answer within %v", t.Name, limit))
		if class == journal.ClassSafe {
			c.status, c.payload = journal.ToolError, errorPayload(fmt.Errorf("tool %q timed out after %v", t.Name, limit))
			return c
		}
		c.late = true
		go func() {
			if status, payload, ok := lateResult(<-ans); ok {
				late(status, payload)
			}
		}()
		return c
	}
	select {
	case a := <-ans:
		switch {
		case a.err == nil:
			c.payload = a.out
		case ctx.Err() != nil:
			c.status, c.payload = journal.ToolUnknown, unknownPayload(a.err.Error())
		case past():
			ans <- a // for expired: its one place is free again
			return expired()
		case errors.Is(a.err, ErrOutcomeUnknown):
			c.status, c.payload = journal.ToolUnknown, unknownPayload(strings.TrimPrefix(a.err.Error(), ErrOutcomeUnknown.Error()+": "))
		default:
			c.status, c.payload = journal.ToolError, toolErrorPayload(a.err)
		}
	case <-deadline.C():
		return expired()
	}
	return c
}

// lateResult is the result a handler's return after its deadline gives:
// its output, or its own error; ok is false for no answer of its own
// (its context's error, an unknown outcome).
func lateResult(a answer) (status string, payload []byte, ok bool) {
	switch {
	case a.err == nil:
		return journal.ToolOK, a.out, true
	case errors.Is(a.err, context.Canceled), errors.Is(a.err, context.DeadlineExceeded),
		errors.Is(a.err, ErrOutcomeUnknown):
		return "", nil, false
	}
	return journal.ToolError, toolErrorPayload(a.err), true
}

// lateAnswer offers the answer of attempt's handler, given after its
// deadline, to the session's inbox from the attempt's holder (the
// engine stamps the holder, as offerLate does): the next wake applies it
// over the call's `unknown` (planAnswer). It runs under the host's
// context without its cancellation, for handOffTimeout, possibly after
// the wake has returned; an offer the store does not confirm may have
// landed or not, and is logged on slog.Default, without the answer. Then it
// tells the host (Worker.LateAnswer).
func (x *wake) lateAnswer(step, tool string, attempt uint32, holder string) func(status string, payload []byte) {
	w, k, host := x.w, x.k, x.host
	return func(status string, payload []byte) {
		octx, cancel := context.WithTimeout(context.WithoutCancel(host), handOffTimeout)
		defer cancel()
		if _, err := (Inbox{Store: w.Store}).Answer(octx, k, Verified(holder), step, attempt, status, payload); err != nil {
			slog.Default().Warn("weft: a tool answered after its deadline, and the store did not confirm the answer: it may be lost",
				"session", k.String(), "step", step, "tool", tool, "attempt", attempt, "err", err)
		} else if w.LateAnswer != nil {
			w.LateAnswer()
		}
	}
}

// ErrOutcomeUnknown, wrapped by a Tool.Run error ("%w: detail"), says the
// handler started and gave no answer of its own (core rule 1's unknown
// outcome): the call is recorded `unknown` with detail, never `error`.
var ErrOutcomeUnknown = errors.New("outcome unknown")

// UnknownText is the error text of every `unknown` result payload, the
// text the model and a person see for it. Core's in-run
// OUTCOME_UNKNOWN text ends with the same sentence (ADR 0033), and the
// transcript shows an `unknown` result as core does: its detail as the
// cause, then this sentence. Recording a call
// `unknown` stops this run's writes, not the call: a stale worker's call
// may already have run and may still take effect once, late. A tool that
// must not act twice passes ToolCall.Attempt to a receiver that rejects
// stale attempts.
const UnknownText = "outcome unknown: the call may already have run and may still take effect late; do not assume it did not happen"

// unknownPayload is the payload of an `unknown` result: UnknownText as
// the error, and detail saying why the outcome is unknown.
func unknownPayload(detail string) []byte {
	b, _ := journal.Marshal(map[string]string{"error": UnknownText, "detail": detail})
	return b
}

// overCapPayload is the error payload of an answer too large to record:
// what answered, its size and the cap it broke.
func overCapPayload(what string, n int) []byte {
	return errorPayload(fmt.Errorf("%s answered %d bytes, over the %d-byte %s cap; the answer was not recorded",
		what, n, journal.MaxInlineBytes, journal.CapInlineBytes))
}

func errorPayload(err error) []byte {
	b, _ := journal.Marshal(map[string]string{"error": err.Error()})
	return b
}

// toolErrorPayload is the `error` payload of a handler's own error: its
// text, and "retry": true when the error asks the model to retry the
// call (core.ModelRetry: a core.ToolError with code core.CodeRetry, at
// any depth of its chain, as core's loop reads it), which the turn's
// MaxModelRetries counts (Result.Retry).
func toolErrorPayload(err error) []byte {
	if te, ok := errors.AsType[*core.ToolError](err); !ok || te.Code != core.CodeRetry {
		return errorPayload(err)
	}
	b, _ := journal.Marshal(struct {
		Error string `json:"error"`
		Retry bool   `json:"retry"`
	}{err.Error(), true})
	return b
}

// drain takes every answer already sent, without blocking.
func (x *wake) drain() {
	for {
		select {
		case c := <-x.tools.done:
			x.complete(c)
		default:
			return
		}
	}
}

// complete takes a handler's answer. An answer over MaxInlineBytes could
// be neither appended nor handed off, so a later wake would run the call
// again: it becomes an `error` result naming the cap, which the model sees.
func (x *wake) complete(c completion) {
	if journal.CapInlineBytes.Check(int64(len(c.payload))) != nil {
		name := ""
		if ts := x.st.Steps[c.step]; ts != nil {
			name = ts.Current().Name
		}
		c.status, c.payload = journal.ToolError, overCapPayload(fmt.Sprintf("tool %q", name), len(c.payload))
	}
	if l, ok := x.exec.Local[c.step]; ok && l.Attempt == c.attempt {
		x.exec.Local[c.step] = Local{Attempt: c.attempt, Phase: LocalDone, Status: c.status, Payload: c.payload, Usage: c.usage, late: c.late}
	}
}

// handOff offers every answer this wake holds, or still gets from a
// running handler, to the inbox as a late answer under its attempt's
// assignment (J10). It writes no record. A failed Offer
// does not stop it: every other answer is still offered, and it returns
// err joined with every Offer's error that err does not already hold (a
// store that refuses every call, such as a closed one, fails the wake
// and each Offer with the same error, which is returned once). It waits
// for running handlers
// until the host's context ends; the answers it holds by then are still
// offered (offerLate). The `unknown` of a call past its deadline is not
// offered: one holder answers an attempt once (Inbox.Answer), and that
// place is for the handler's own answer (lateAnswer). No reader misses it:
// a handed-off `unknown` is no answer (planAnswer), and with none the next
// wake recovers the call by its class.
func (x *wake) handOff(err error) error {
	for {
		steps := make([]string, 0, len(x.exec.Local))
		for s := range x.exec.Local {
			steps = append(steps, s)
		}
		sort.Strings(steps)
		running := false
		for _, step := range steps {
			switch l := x.exec.Local[step]; l.Phase {
			case LocalDone:
				if !l.late {
					if e := x.offerLate(step, l); e != nil && !errors.Is(err, e) {
						err = errors.Join(err, e)
					}
				}
				delete(x.exec.Local, step)
			case LocalRunning:
				running = true
			}
		}
		if !running {
			return err
		}
		select {
		case c := <-x.tools.done:
			x.complete(c)
		case <-x.host.Done():
			return err
		}
	}
}

// checkRoom compares the reserve and open turn the store holds for the
// session (stat, read under the wake's lease) with what the fold says the writer holds
// (reserveOf, openTurnOf). Every append declares them, so a mismatch
// means a writer other than this engine's wrote the head, or an import
// of an export journal.Export did not write; the store judges offers by
// the stored values, so a reserve too low lets rows take the room the
// open turn needs to close. On a mismatch it warns on slog.Default and
// appends, before anything else, a `reserve` record alone, the append
// carrying the fold's values. With no room left for that append (rows
// the store took under the stored values fill the segment) the wake
// fails with the segment_records cap and writes nothing: no later
// append could close the turn either, and the session needs replacing.
func (x *wake) checkRoom(stat journal.Stat) error {
	r, open := x.reserve(), openTurnOf(&x.st)
	if stat.Reserve == r && stat.OpenTurn == open {
		return nil
	}
	slog.Default().Warn("weft: the stored reserve does not match the journal; a reserve record corrects it",
		"session", x.k.ID, "stored_reserve", stat.Reserve, "reserve", r, "stored_open_turn", stat.OpenTurn, "open_turn", open)
	rec, err := x.randomRecord(journal.KindReserve, "", "", 0, false, struct{}{}, []byte(`{}`))
	if err != nil {
		return err
	}
	err = x.append(journal.Batch{Records: []journal.Record{rec}}, "")
	if errors.Is(err, errRoomRace) {
		return fmt.Errorf("the stored reserve %d and open turn %q do not match the journal's %d and %q, and the segment has no room to correct them: %w",
			stat.Reserve, stat.OpenTurn, r, open, err)
	}
	return err
}

// handOffTimeout bounds each hand-off offer. Offers run under the host's
// context without its cancellation: a host shutting down (its context
// canceled) is the moment a held answer most needs handing off, and the
// stores refuse a call under a canceled context.
const handOffTimeout = 5 * time.Second

// offerLate offers one handler answer through the Inbox, from the
// attempt's holder as the journal names it: the engine stamps the holder,
// nothing else. The row has no place for what the call's child runs spent
// (docs/limits.md L27). A retried offer is one row (Inbox.Answer). It
// runs under the host's context without its cancellation, for
// handOffTimeout.
func (x *wake) offerLate(step string, l Local) error {
	ts := x.st.Steps[step]
	if ts == nil {
		return nil
	}
	var holder string
	for _, in := range ts.Intents {
		if in.Attempt == l.Attempt {
			holder = in.Head.Holder
		}
	}
	octx, cancel := context.WithTimeout(context.WithoutCancel(x.host), handOffTimeout)
	defer cancel()
	_, err := Inbox{Store: x.w.Store}.Answer(octx, x.k, Verified(holder), step, l.Attempt, l.Status, l.Payload)
	return err
}

// orNull is p, or JSON null for an empty payload.
func orNull(p []byte) []byte {
	if len(p) == 0 {
		return []byte(`null`)
	}
	return p
}

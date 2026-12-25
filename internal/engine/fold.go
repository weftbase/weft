package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/sentinel"
	"github.com/weftbase/weft/journal"
	"go.opentelemetry.io/otel/trace"
)

// Inbox row kinds the engine reads.
const (
	// RowMessage is the inbox row kind that starts a turn. Its head holds
	// the ingress turn id ({"turn_id": ...}), its payload the input: one
	// user message on core's message wire.
	RowMessage = journal.OfferMessage
	// RowDecision answers an approval wait (J3, J14). Target is the step.
	RowDecision = journal.OfferDecision
	// RowCancel cancels the turn its Target names.
	RowCancel = journal.OfferCancel
	// RowSteer gives the turn its Target names more input, shown to its
	// next model call. Its payload is a user message, like a message's.
	RowSteer = journal.OfferSteer
	// RowToolResult is a tool answer from outside the writer's wake: a
	// worker that lost its lease, or another worker or FaaS invocation
	// (J10, A4). Target is the step, Attempt the attempt, From the
	// assignment id weft's API stamped. Its head is a ResultRowHead.
	RowToolResult = "tool_result"
)

// Decision outcomes. An open set.
const (
	// OutcomeApprove approves the call; under a quorum it counts as one
	// approver's part until the quorum is met.
	OutcomeApprove = "approve"
	// OutcomeDeny decides at once: a `denied` result, no intent.
	OutcomeDeny = "deny"
	// OutcomeExpired is the engine's own: the wait passed its deadline.
	OutcomeExpired = "expired"
	// OutcomeEdit corrects the call's arguments (the decision's payload):
	// the wait closes and a new wait opens for the same step at rev+1,
	// with a commitment over them, in the same append. The edit counts
	// as the editor's approval of the new wait; approvals of the old
	// arguments never count.
	OutcomeEdit = "edit"
	// OutcomeResolve settles the call with the decision's payload as its
	// result, verbatim: the handler never runs.
	OutcomeResolve = "resolve"
	// OutcomeResolveError is OutcomeResolve with the result marked an
	// error.
	OutcomeResolveError = "resolve_error"
)

// EndModelError is the turn end reason of a turn whose model step could
// not be recorded; the end record's payload says why ({"error": ...}).
const EndModelError = "model_error"

// EndCanceled is the turn end reason of a canceled turn.
const EndCanceled = "canceled"

// EndMaxSteps is the turn end reason of a turn that spent its model-step
// budget (Worker.MaxSteps) and would ask the model again; the end
// record's payload names core.ErrMaxSteps ({"error": ...}). core's
// error.type and stopped_by token for the same end.
const EndMaxSteps = "max_steps"

// EndUsageLimit is the turn end reason of a turn that used (limitUsage)
// more than Worker.UsageLimit and would ask the model again; the end
// payload names core.ErrUsageLimit with the counts, in core's words.
// core's error.type and stopped_by token for the same end.
const EndUsageLimit = "usage_limit"

// EndLoopDetected is the turn end reason of a turn whose last
// Worker.DetectLoops model steps asked for the same tool calls and that
// would ask the model again; the end payload names core.ErrLoopDetected,
// in core's words. core's error.type and stopped_by token for the same
// end.
const EndLoopDetected = "loop_detected"

// EndModelRetries is the turn end reason of a turn in which one tool's
// results asked the model to retry (Result.Retry) more times in a row
// than Worker.MaxModelRetries allows and that would ask the model again;
// the end payload names core.ErrModelRetriesExceeded with the tool and
// the counts, in core's words. core's error.type and stopped_by token for
// the same end.
const EndModelRetries = "model_retries_exceeded"

// EndRestartLimit is the turn end reason of a turn whose model step has
// restarted Worker.MaxRestarts times in a row (each model intent past the
// first with no model result between: Turn.Asks less one) and that would
// ask the model again; the end payload names ErrRestartLimit with the
// counts. weft's own: core has no such guard.
const EndRestartLimit = "restart_limit"

// ErrRestartLimit is the cause a turn past Worker.MaxRestarts ends with
// (EndRestartLimit): a wake that crashes, is killed or fails its append
// each time the model answers would otherwise ask the model forever.
var ErrRestartLimit = sentinel.New("restart limit reached")

// recordV is the version of every kind this engine reads and writes (J8).
const recordV = 1

// Errors Fold returns. Each is wrapped with the record's seq, kind and
// phase; match with errors.Is.
var (
	// ErrDamaged means the journal breaks a rule every writer keeps: a
	// head or payload that does not decode, a result with no intent or
	// wait for its step and attempt, a model result outside an open turn.
	// It maps to the quarantine reason "damaged".
	ErrDamaged = sentinel.New("damaged journal")
	// ErrUnsupported means a critical record this engine cannot apply: an
	// unknown kind or phase, a newer version, or a kind not built yet
	// (J8). It maps to the quarantine reason "reader_too_old".
	ErrUnsupported = sentinel.New("unsupported critical record")
)

// ResultRowHead is the head of an offered tool_result row.
type ResultRowHead struct {
	Status string `json:"status,omitempty"` // journal.Tool*; "": ok.
	// ChildUsage, on a child session's answer, is what the run its parent
	// started spent (parentTurnSpent), a journal.Usage; none: nothing
	// reported. It is read apart from the status (childReport): one that
	// does not decode never costs the answer.
	ChildUsage json.RawMessage `json:"child_usage,omitempty"`
}

// Call is one tool call in a model response: a tool call part of its
// message, as the engine dispatches it.
type Call struct {
	ID   string
	Name string
	Args json.RawMessage
}

// Response is a model answer, the model result record's payload:
// one assistant message on core's message wire (ADR 0001) — text, files,
// reasoning with its provider signature, tool calls — with the usage and
// stop reason core reported. Provider goes to the record's head, never
// the payload (J13); a reasoning signature is valid only for the
// provider its part names.
type Response struct {
	Message    core.Message    `json:"message"`
	Usage      core.Usage      `json:"usage,omitzero"`
	StopReason core.StopReason `json:"stop_reason,omitempty"`
	Provider   ProviderStamp   `json:"-"` // who answered (J13); the fold reads it from the record's head
	// SystemHash, when the model reports it, is the h1 hash of the system
	// text it actually sent (journal.ChainHash of the text): the model
	// result's req.sys records it in place of the hash of Request.System,
	// so text the model layer composed in (core's PromptSnippets) is
	// covered as sent. "": the request's own system text was sent.
	SystemHash string `json:"-"`
	// Span is the span the call was made under, zero when none was made:
	// the calls of the step run under it while the wake lasts.
	Span trace.SpanContext `json:"-"`
}

// Calls returns the tool calls of the message, in part order.
func (r Response) Calls() []Call {
	var out []Call
	for _, p := range r.Message.Content {
		if c, ok := p.(core.ToolCallPart); ok {
			out = append(out, Call{ID: c.ID, Name: c.Name, Args: c.Args})
		}
	}
	return out
}

// decodeInput reads a turn input: the payload of a message or steer row
// and of the turn records made from them, one user message on core's
// message wire. The values beside it are read apart (sentOf). Plan applies it to a row before the row becomes a
// record, so Fold can treat a failure as damage.
func decodeInput(b []byte) (core.Message, error) {
	var m core.Message
	if err := json.Unmarshal(b, &m); err != nil {
		return core.Message{}, err
	}
	if m.Role != core.RoleUser {
		return core.Message{}, fmt.Errorf("input role %q, want %q", m.Role, core.RoleUser)
	}
	return m, nil
}

// intentPayload is the payload of a tool intent and of a wait: which model
// step and call it belongs to, stored so a reader never re-derives it from
// the step id (J1).
type intentPayload struct {
	Model string          `json:"model"`
	Call  string          `json:"call"`
	Name  string          `json:"name"`
	Args  json.RawMessage `json:"args,omitempty"`
}

// childPayload is the payload of a `child` intent: the call, as a tool
// intent's, and the input text the child session is offered, frozen when
// the intent is written (the arguments as text, or what the tool's
// ChildInput made of them), so whichever process finds the child offers
// it the same input, however it configures the tool. Values, frozen with
// it, are what the parent's run gave the child's prompt (childValues):
// member values of the child's first message (childInput), whose run judges
// what they hold.
type childPayload struct {
	intentPayload
	Input  string `json:"input"`
	Values Values `json:"values,omitempty"`
}

// Queued is a message consumed while a turn was open (a turn queued
// record) that has not started a turn yet (J10).
type Queued struct {
	TurnID  string
	InputID string
	Input   []byte // the record's payload, copied into the turn start
	// Actor is who sent the message (its row's sender, kept on the
	// queued record), copied into the turn start; nil when unknown.
	Actor *journal.Actor
}

// Turn is one turn of the session.
type Turn struct {
	ID    string        // turn_id from the head; "" if none
	Start string        // the turn start record's id
	Input core.Message  // the input, a user message
	Stamp journal.Stamp // from the turn start, moved by each adopt (J13)
	// StartSeq is the turn start record's seq: the turn's first record.
	StartSeq uint64
	// Dropped reports a drop cancel of the turn (Inbox.Drop) recorded
	// before its start.
	Dropped bool
	// OnChange is the turn start's on_change policy: "" and
	// journal.OnChangeAdopt adopt; any other value holds the turn for its
	// agent_rev.
	OnChange string
	// Prompt names the prompt the turn's instructions were made from and
	// System is their text; nil and "": the turn runs under the
	// program's (Worker.System).
	Prompt *journal.PromptRef
	System string
	// Values are the values set for the turn when Prompt is set, else
	// those its message sent, a null included; Defaults are the
	// prompt's defaults its text used, and win for this turn: a name in
	// both has a value the prompt declares another type for, kept for
	// the runs after.
	Values, Defaults Values
	Models           []ModelStep
	Steers           []Steer // in record order
	Ended            bool
	// EndSeq is the turn end record's seq; 0 while the turn is open.
	EndSeq uint64
	// Asks is the number of model intents since the turn's last model
	// result (or its start), less one for each overflow compaction since
	// (its model call was answered, with the overflow, and the re-ask is
	// no restart): model calls that left no recorded answer.
	// Each past the first is a restart (Worker.MaxRestarts); a model
	// result resets it.
	Asks int
	// Called reports that a model call of the turn started: a model
	// intent or result is recorded for it. A call stopped in flight (a
	// cancel) leaves its intent and no result: the turn ran.
	Called bool
	// Delivered reports a turn a delivery started (deliver): its start
	// names the id DeliveryTurnID derives from the child its actor is.
	Delivered bool
	Reason    string // end reason: "" (the model answered), EndCanceled, EndModelError, EndMaxSteps, EndUsageLimit, EndLoopDetected, EndModelRetries or EndRestartLimit
	// Causes are the codes of the named errors the end's cause matched
	// (Cause); nil: none, or an end an earlier weft wrote.
	Causes []string
	// PromptFailed names the prompt the turn's text could not be made from
	// (its end's), nil when that is not why it ended; Prompt is then nil.
	PromptFailed *journal.PromptRef
	// EndPayload is the end record's payload: the cause of an
	// EndModelError, as an error object.
	EndPayload []byte
}

// Steer is a steer record of a turn: a user message shown to the model
// after the first After model steps and their results.
type Steer struct {
	After int
	// Seq is the seq of the record that owns it on the path: the steer
	// record's, or for a steer recorded before its turn started, the turn
	// start's (the steer may sit on another line, as a rolled-back
	// turn's).
	Seq   uint64
	Input core.Message
}

// steeredSince reports a steer recorded after the turn's last model step:
// the model has not seen it yet.
func (t *Turn) steeredSince() bool {
	n := len(t.Steers)
	return n > 0 && t.Steers[n-1].After == len(t.Models)
}

// ModelStep is a model result record of a turn.
type ModelStep struct {
	Step     string
	Seq      uint64
	Response Response
	Tools    []string // tool step ids of its calls, in record order; nil until written
	// ToolsHash is the hash of the tool list the model was shown
	// (req.tools); "": unknown.
	ToolsHash string
	record    string // the id of its record, the one at Seq
}

// Intent is one tool intent record: one per attempt.
type Intent struct {
	Seq     uint64
	Rev     uint32 // the call's rev (edited arguments)
	Attempt uint32
	At      time.Time // store clock at commit; ttl_ms counts from it
	Head    journal.ToolIntentHead
	Model   string
	Call    string
	Name    string
	Args    json.RawMessage
	// Child is the child session a `child` intent names (child.go); "":
	// a tool intent. A child intent's Head holds only its key, and the
	// child session's reserved-kind sender as its holder: the child answers
	// as itself.
	Child string
	// DeadlineMs is a child intent's deadline_ms, from At: past it the
	// step ends `unknown` (child.go). 0 for a tool intent.
	DeadlineMs int64
	// Async is a child intent's frozen mode: its result is the receipt
	// line, recorded at once (acceptAsync), whatever the tool now says.
	Async bool
	// Deliver is a child intent's frozen delivery (an Async call of a
	// tool with Deliver): its child's answer is delivered to the model
	// when it comes (deliver).
	Deliver bool
	// Input is a child intent's frozen input text (childPayload): what
	// findChild offers the child session. "" for a tool intent.
	Input string
	// Values are a child intent's frozen values for the child's prompt
	// (childPayload), offered with Input; nil: none.
	Values Values
	// Copied marks a child intent a fork copied (its head's origin): the
	// child is the origin's, never created or adopted here.
	Copied bool
	// Started: a `started` record names this attempt, so its
	// handler may have run. A tool intent with none never ran
	// (notStarted).
	Started bool
}

// Result is one tool result record.
type Result struct {
	Seq     uint64
	Attempt uint32
	Status  string
	Late    bool
	Payload []byte
	// Resolved is a person's answer to an `unknown` call
	// (journal.ToolResultHead.Resolved); "": the result is no person's
	// answer of that kind.
	Resolved string
	// Usage is what the attempt's child runs spent (the head's usage).
	Usage core.Usage
	// person marks a result a person's decision gave (OutcomeResolve,
	// OutcomeResolveError): Payload holds their text whole.
	person bool
	// Retry marks a `tool` result whose handler asked the model to retry
	// the call (core.ModelRetry: a core.ToolError with code
	// core.CodeRetry): an `error` whose payload carries "retry": true
	// (toolErrorPayload). A decision's result or a child's never does.
	Retry bool
}

// Wait is an approval wait for a call (J3). It is the call's first
// record: no intent is written until a decision approves it. A
// middleware park (journal.ParkMiddleware, on records written before
// weft 0.27 only) is the one wait after
// an intent: the intent's attempt answered input_required, and the wait
// gates the next attempt at the next rev.
type Wait struct {
	Seq     uint64
	At      time.Time        // store clock at commit; deadline_ms counts from it
	Attempt uint32           // the attempt it gates
	Head    journal.WaitHead // Head.Class and Head.Schema: the tool when the call parked
	Model   string
	Call    string
	Name    string
	Args    json.RawMessage
	// payload and commit are the record's own payload bytes and their
	// commitment: what a wake checks the call against before it runs under
	// an approval of this wait (wake.intact).
	payload []byte
	commit  string
}

// Approval is one approver's counted part of a wait's quorum.
type Approval struct {
	Seq uint64 // the decision record
	// Approver is the identity a quorum counts (approverOf): "key:" and
	// the decision's signature key id, else "from:" and its Actor's id;
	// "": unknown (counts as one where one approval suffices).
	Approver string
	NotAfter time.Time // the decision's signed not_after; zero: none
}

// ToolStep is everything the journal holds for one tool step id, over the
// whole session (J12: effect records are found by seq, not by branch).
type ToolStep struct {
	Step string
	at   [2]int // its model step: Turns[at[0]].Models[at[1]]
	// Wait is the call's current approval wait: the latest rev, after
	// any edit. nil: the call needed no approval.
	Wait *Wait
	// Approvals are the counted approvals of Wait, in seq order: a
	// critical approve decision under a quorum, or the edit that opened
	// Wait.
	Approvals []Approval
	// decided are the recorded approves and edits of the call's waits, kept
	// as evidence or applied, for their signatures (wake.signers).
	decided []decided
	// edit is an applied edit whose new wait is the next record (the
	// same append); nil: none.
	edit *Approval
	// edited: an edit's new wait was applied, so the call runs on the
	// edit's arguments, not the model's.
	edited bool
	// Approved is the seq of a decision record (journal.PhaseApproved) that
	// approved Wait before any intent was written; 0: none.
	Approved uint64
	// ApprovedNotAfter is the earliest signed not_after of the approvals
	// that met the quorum; zero: none.
	ApprovedNotAfter time.Time
	// approvedAt is the At of the record that set Approved.
	approvedAt time.Time
	// evidence is a fork's fork point (fork_of.seq) once the fold is
	// past it: approvals at or below it are copies of the origin's,
	// evidence that never counts toward the fork's quorum (J14). 0: none.
	evidence uint64
	Intents  []Intent // one per attempt, attempts rising
	Results  []Result
	// ChildAnswered: a child step whose child session's answer met the
	// step settled already and is kept as an inbox note (NoteChild): an
	// Async call's child that answered, or was erased or deleted. Its
	// child has existed and its delegation is over, so it is never
	// created again (planDeferred).
	ChildAnswered bool
	// childSpent is what the step's child session reported it spent, from
	// the first record that says so (reported); zero: nothing.
	childSpent core.Usage
	// Conflicts are the tool's answers that came after a person's
	// (Result.Resolved) and do not agree with it, in seq order.
	Conflicts []Result
}

// usage sums what the step's results after seq copied record of its child
// runs; nil: nothing.
func (t *ToolStep) usage(copied uint64) core.Usage {
	var u core.Usage
	if t == nil {
		return u
	}
	for _, r := range t.Results {
		if r.Seq > copied {
			u = u.Add(r.Usage)
		}
	}
	return u
}

// coreUsage is a head's usage as core counts it; zero for none.
func coreUsage(u *journal.Usage) core.Usage {
	if u == nil {
		return core.Usage{}
	}
	return core.Usage{InputTokens: u.InputTokens, OutputTokens: u.OutputTokens, CachedInputTokens: u.CacheReadTokens,
		CacheWriteTokens: u.CacheWriteTokens, ReasoningTokens: u.ReasoningTokens}
}

// Current is the latest intent. A step with only a wait has none: Current
// then returns the call from the wait, with Seq 0 and a zero head.
func (t *ToolStep) Current() Intent {
	if len(t.Intents) > 0 && !t.waitAhead() {
		return t.Intents[len(t.Intents)-1]
	}
	w := t.Wait
	return Intent{Rev: w.Head.Rev, Attempt: w.Attempt, At: w.At, Model: w.Model, Call: w.Call, Name: w.Name, Args: w.Args}
}

// Open reports an approval wait no decision has closed: no intent and no
// result of its attempt yet.
func (t *ToolStep) Open() bool {
	return t.Wait != nil && t.Approved == 0 && t.edit == nil && t.waitAhead() && !t.answered(t.Wait.Attempt)
}

// waitAhead reports a Wait that gates an attempt no intent has taken:
// the step's first record, or a middleware park's wait after an
// attempt answered input_required.
func (t *ToolStep) waitAhead() bool {
	return t.Wait != nil && (len(t.Intents) == 0 || t.Wait.Attempt > t.Intents[len(t.Intents)-1].Attempt)
}

// answered reports a result of attempt.
func (t *ToolStep) answered(attempt uint32) bool {
	for _, r := range t.Results {
		if r.Attempt == attempt {
			return true
		}
	}
	return false
}

// inForce is the approvals of Wait that count (counts) and are still in
// force at at: no signed not_after, or at not after it. Plan judges a decision row at
// its At, the fold a decision record at its At (later), so the fold never
// counts an approval Plan did not.
func (t *ToolStep) inForce(at time.Time) []Approval {
	var out []Approval
	for _, a := range t.Approvals {
		if t.countsApproval(a) && (a.NotAfter.IsZero() || !at.After(a.NotAfter)) {
			out = append(out, a)
		}
	}
	return out
}

// counted reports an approval of Wait from approver in force at at.
func (t *ToolStep) counted(approver string, at time.Time) bool {
	for _, a := range t.inForce(at) {
		if a.Approver == approver {
			return true
		}
	}
	return false
}

// approvers is the number of distinct approvers of Wait in force at at.
func (t *ToolStep) approvers(at time.Time) int { return distinct(t.inForce(at)) }

// distinct is the number of distinct approvers in as.
func distinct(as []Approval) int {
	seen := map[string]bool{}
	for _, a := range as {
		seen[a.Approver] = true
	}
	return len(seen)
}

// authz is the seqs of the decisions that approve Wait: its approvals in
// force at at, then Approved if it is not one of them.
func (t *ToolStep) authz(at time.Time) []uint64 {
	var out []uint64
	for _, a := range t.inForce(at) {
		out = append(out, a.Seq)
	}
	if t.Approved != 0 && !slices.Contains(out, t.Approved) {
		out = append(out, t.Approved)
	}
	return out
}

// approve marks Wait approved by the decision at seq, at at, on the
// approvals in force then plus extra (a decision not in Approvals; nil:
// none). ApprovedNotAfter is the earliest not_after among them, so a
// later dispatch re-checks every one. If they no longer meet the quorum
// (one Plan counted lapsed before the record was written), it is the
// earliest not_after of all, which has passed: the wait expires.
func (t *ToolStep) approve(seq uint64, at time.Time, extra *Approval) {
	live := t.inForce(at)
	if extra != nil {
		live = append(live, *extra)
	}
	if distinct(live) < t.Wait.Head.Approvals() {
		live = nil
		for _, a := range t.Approvals {
			if t.countsApproval(a) {
				live = append(live, a)
			}
		}
		if extra != nil {
			live = append(live, *extra)
		}
	}
	var na time.Time
	for _, a := range live {
		if !a.NotAfter.IsZero() && (na.IsZero() || a.NotAfter.Before(na)) {
			na = a.NotAfter
		}
	}
	t.Approved, t.ApprovedNotAfter, t.approvedAt = seq, na, at
}

// awaitsIntent reports a wait approved with no intent written yet.
func (t *ToolStep) awaitsIntent() bool {
	return t.Approved != 0 && t.waitAhead() && !t.answered(t.Wait.Attempt)
}

// Settled returns the applied result of the current attempt. The first
// result applies; a later late result replaces it once, and only if it
// was unknown (a true answer after recovery recorded unknown, or a
// person's, which nothing replaces). An
// older attempt's result is stored and never applied (J9).
func (t *ToolStep) Settled() (Result, bool) {
	_, out, ok := t.settle()
	return out, ok
}

// replaced is the `unknown` result of the current attempt and the late
// answer that replaced it (Settled); ok false when none did.
func (t *ToolStep) replaced() (unknown, late Result, ok bool) {
	first, last, _ := t.settle()
	return first, last, first.Seq != last.Seq
}

// settle is the first result of the current attempt and the one that
// applies.
func (t *ToolStep) settle() (first, last Result, ok bool) {
	cur := t.Current().Attempt
	for _, r := range t.Results {
		if r.Attempt != cur {
			continue
		}
		switch {
		case !ok:
			first, last, ok = r, r, true
		case last.Status == journal.ToolUnknown && !last.Late && r.Late:
			last = r
		}
	}
	return first, last, ok
}

// State is the fold of one session's journal. Fold, FoldSession, ApplyTail
// and Apply are the only writers; Plan and Transcript only read it.
type State struct {
	Turns  []Turn
	Queued []Queued // queued inputs not started yet, in seq order
	Steps  map[string]*ToolStep
	// Canceled holds the turn ids a cancel record names. A turn that
	// starts with its id here ends `canceled` before its first model
	// call: the cancel arrived before the turn opened.
	Canceled map[string]bool
	// Dropped holds the turn ids a drop cancel names (Inbox.Drop):
	// a turn here that ends canceled before it started was dropped from
	// the queue.
	Dropped map[string]bool
	// Steered holds the steers recorded for a queued turn, by turn id, in
	// record order. The turn is shown them right after its input when it
	// starts, wherever they were recorded.
	Steered map[string][]Steer
	// Settled holds the turn ids of the message rows consumed into no
	// turn of their own, each with the seq of the record that consumed
	// it: a note that refuses the message (journal.NoteHead
	// MessageTurnID), or the steer of a message steered into another
	// turn (journal.SteerHead MessageTurnID). Such a message has had its
	// one outcome: a row for its turn id again starts nothing.
	Settled map[string]uint64

	// Grants holds the session's grants by grant id, each
	// with its revocation and its uses.
	Grants map[string]*GrantState

	// Tree is the session tree (the leaf, the path) and the session
	// records (tree.go).
	Tree

	// always is the last decision if it is an approval that asked to grant
	// its call for the future; the grant it minted (vouched), or the note
	// that refused it (alwaysRefused), is in the same append.
	always *decided
	// vouches, set on a wake's own state of a signed-only session, reports
	// whether a grant has a signed decision behind it (wake.vouched); nil:
	// every grant decides.
	vouches func(*GrantState) bool
	// capOf, set on a wake's own state, is Worker.ResultCap; nil: none.
	capOf func(tool string) int

	// editing is the step of an applied edit whose new wait must be the
	// next record; "": none.
	editing string

	journal   string                 // the session's own journal id (Fold)
	head      uint64                 // the seq of the last record applied; 0: none
	fork      uint64                 // a fork's fork point, fork_of.seq (FoldSession); 0: not a fork
	forked    bool                   // the fold is past fork: copied approvals are evidence
	models    map[string][2]int      // model step id -> (turn index, model index)
	grantSeqs map[uint64]*GrantState // Grants by record seq, for authz refs
	compacts  map[string]*compactRec // compaction records by id (compact.go)
	queuedIDs map[string]string      // turn id -> its turn queued record's id
	sets      map[string]set         // what each turn start and steer brings to the set values, by record id
	async     []string               // the Async child steps, in intent order (planDeferred)
	disputed  []string               // the steps a person called not done and the tool done, in record order (disputedCall)
	notDone   bool                   // a person called some step not done
	owned     map[string]bool        // the steps ownStep copied since the last Clone; nil: not kept (applyAll, wake.ownState)
	rows      map[uint64]uint64      // the inbox row of each applied decision, grant and conflict note, by record seq (knewOf)
}

// Clone returns a private copy of s for a caller that will change
// it (ApplyTail, Apply, or a writer's own edits): nothing the copy
// changes is seen by s, and nothing s changes is seen by the copy. The
// copy shares with s only what the engine never writes in place, each
// replaced whole when it changes: the tool steps the open turn does not
// list (ownStep), ended turns' Models and Steers, Queued.Input,
// Intent.Args and the intent head's Authz, Result.Payload, Wait.Args,
// Turn.EndPayload, the Content of every message, each GrantState's Actor,
// every Values and Turn.Prompt, the tree's nodes, and the compaction
// records. A writer's own edits reach the open turn and its steps only.
func (s *State) Clone() State {
	c := *s
	if s.Turns != nil {
		c.Turns = make([]Turn, len(s.Turns), len(s.Turns)+1) // a wake starts one turn, as a rule
		copy(c.Turns, s.Turns)
	}
	c.Steps = maps.Clone(s.Steps)
	if t := c.open(); t != nil {
		t.Models, t.Steers = slices.Clone(t.Models), slices.Clone(t.Steers)
		for i := range t.Models {
			t.Models[i].Tools = slices.Clone(t.Models[i].Tools)
			for _, id := range t.Models[i].Tools {
				c.Steps[id] = c.Steps[id].clone()
			}
		}
	}
	c.Queued = slices.Clone(s.Queued)
	c.Canceled = maps.Clone(s.Canceled)
	c.Dropped = maps.Clone(s.Dropped)
	c.Settled = maps.Clone(s.Settled)
	if s.Steered != nil {
		c.Steered = make(map[string][]Steer, len(s.Steered))
		for id, ss := range s.Steered {
			c.Steered[id] = slices.Clone(ss)
		}
	}
	grants := make(map[*GrantState]*GrantState, len(s.Grants))
	if s.Grants != nil {
		c.Grants = make(map[string]*GrantState, len(s.Grants))
		for id, g := range s.Grants {
			cg := *g
			cg.steps = maps.Clone(g.steps)
			c.Grants[id], grants[g] = &cg, &cg
		}
	}
	if s.grantSeqs != nil {
		c.grantSeqs = make(map[uint64]*GrantState, len(s.grantSeqs))
		for seq, g := range s.grantSeqs {
			c.grantSeqs[seq] = grants[g]
		}
	}
	c.Labels = maps.Clone(s.Labels)
	c.Meta = maps.Clone(s.Meta)
	c.Customs = slices.Clone(s.Customs)
	c.Pinned = maps.Clone(s.Pinned)
	c.nodes = maps.Clone(s.nodes)
	c.extras = slices.Clone(s.extras)
	c.models = maps.Clone(s.models)
	c.compacts = maps.Clone(s.compacts)
	c.queuedIDs = maps.Clone(s.queuedIDs)
	c.sets = maps.Clone(s.sets)
	c.async = slices.Clone(s.async)
	c.disputed = slices.Clone(s.disputed)
	c.rows = maps.Clone(s.rows)
	c.owned = nil
	return c
}

// ownStep is the tool step id for a fold to change in place, nil when
// there is none: whatever writes to a step, or through its Wait, takes it
// here. A step may be shared with another State (Clone) unless the open
// turn lists it, so its place in s is given to a copy first, once for as
// long as s keeps owned.
func (s *State) ownStep(id string) *ToolStep {
	ts := s.Steps[id]
	if ts == nil || s.owned[id] {
		return ts
	}
	if t := s.open(); t != nil {
		if at, ok := s.models[ts.Current().Model]; ok && at[0] == len(s.Turns)-1 && slices.Contains(t.Models[at[1]].Tools, id) {
			return ts
		}
	}
	ts = ts.clone()
	s.Steps[id] = ts
	if s.owned != nil {
		s.owned[id] = true
	}
	return ts
}

// clone is a deep copy of t (State.Clone).
func (t *ToolStep) clone() *ToolStep {
	c := *t
	if t.Wait != nil {
		w := *t.Wait
		c.Wait = &w
	}
	if t.edit != nil {
		a := *t.edit
		c.edit = &a
	}
	c.Approvals = slices.Clone(t.Approvals)
	c.decided = slices.Clone(t.decided)
	c.Intents = slices.Clone(t.Intents)
	c.Results = slices.Clone(t.Results)
	c.Conflicts = slices.Clone(t.Conflicts)
	return &c
}

// Turn returns the latest turn, or nil.
func (s *State) Turn() *Turn {
	if len(s.Turns) == 0 {
		return nil
	}
	return &s.Turns[len(s.Turns)-1]
}

// started reports whether turn id has a turn record: open or ended.
func (s *State) started(id string) bool {
	for i := range s.Turns {
		if s.Turns[i].ID == id {
			return true
		}
	}
	return false
}

// open returns the latest turn if it has not ended, or nil.
func (s *State) open() *Turn {
	if t := s.Turn(); t != nil && !t.Ended {
		return t
	}
	return nil
}

// Pending returns the tool steps of the latest turn whose current attempt
// has no result, in record order.
func (s *State) Pending() []string {
	t := s.Turn()
	if t == nil {
		return nil
	}
	var out []string
	for _, m := range t.Models {
		for _, id := range m.Tools {
			if _, ok := s.Steps[id].Settled(); !ok {
				out = append(out, id)
			}
		}
	}
	return out
}

// Fold builds the State of session id from its records in seq order. It
// is pure: no store, no clock. id is the session's own journal id: an
// authz ref counts as a use of the session's grant at its seq only when
// it names it (J15). A record of an unknown kind, phase or newer version
// is skipped unless it is critical (ErrUnsupported, J8); a record that
// breaks the journal's rules is ErrDamaged. A fork's quorum needs its
// header: fold a fork with FoldSession.
func Fold(id string, records []journal.StoredRecord) (State, error) {
	return fold(State{journal: id}, records)
}

// FoldSession is Fold of the session whose stored header is h. In a
// fork (h.ForkOf), the decisions copied from the origin, at or below
// fork_of.seq, are evidence (J14): once the fold is past the fork
// point they count toward no quorum and are named in no authz the fork
// writes. What they decided in the origin stands: a call they approved
// there is the origin's (Fork pins it).
func FoldSession(h journal.Header, records []journal.StoredRecord) (State, error) {
	s := State{journal: h.ID}
	if h.ForkOf != nil {
		s.fork = h.ForkOf.Seq
	}
	return fold(s, records)
}

func fold(s State, records []journal.StoredRecord) (State, error) {
	if len(records) > 0 {
		s.nodes = make(map[string]*node, len(records)) // one node a record: not grown step by step
	}
	if err := s.ApplyTail(records); err != nil {
		return State{}, err
	}
	return s, nil
}

// ApplyTail folds records, the records a store holds past those already
// folded into s up to its head, into s, then runs finish at that head:
// s is then equal to the fold of every record from the first (Fold,
// FoldSession), whatever head s stood at before. The tail must continue
// that head: its seqs run on from it with no gap and no repeat (a fold
// from no record starts at seq 1); a record that does not is ErrDamaged
// (Apply). A reader that keeps a folded State across reads (thread's
// session cache) folds each new tail with it. On error s is left partly
// applied and must be dropped.
func (s *State) ApplyTail(records []journal.StoredRecord) error {
	if err := s.applyAll(records); err != nil {
		return err
	}
	return s.finish()
}

// applyAll applies records in order. Nobody takes a Clone of s meanwhile,
// so a step copied for one record is s's own for the rest (ownStep).
func (s *State) applyAll(records []journal.StoredRecord) error {
	if s.owned == nil {
		s.owned = map[string]bool{}
		defer func() { s.owned = nil }()
	}
	for _, r := range records {
		if err := s.Apply(r); err != nil {
			return err
		}
	}
	return nil
}

// finish holds the rules that depend on where a fold stops rather than
// on any record: they run at a head, once every record up to it is
// applied, by ApplyTail (and so by every fold) and nothing else, so a fold
// from the first record and a fold of a prefix with the rest applied give
// the same State at every head. Running it again at the same head
// changes nothing, so a reader may run it after each tail.
//
//   - Fork point: a fork's fold that holds its fork point has passed it,
//     though no record past it exists yet (a fork that pinned nothing):
//     the copied approvals are evidence from here on (pastFork, the rule
//     Apply runs before each record).
//   - Edit: an edit's new wait is the next record, written in the same
//     append, so a head never falls between them: a fold that ends after
//     an edit with no new wait is ErrDamaged.
//   - Maps: a folded State holds its step and model maps even with no
//     record, as one with records does (Apply makes them), so a fold of
//     no record compares equal and "Steps != nil" means folded.
func (s *State) finish() error {
	s.init()
	s.pastFork(s.head + 1)
	if s.editing != "" {
		return fmt.Errorf("%w: the journal ends after an edit of %s with no new wait", ErrDamaged, s.editing)
	}
	return nil
}

// init makes the maps Apply writes and a folded State holds.
func (s *State) init() {
	if s.Steps == nil {
		s.Steps = map[string]*ToolStep{}
	}
	if s.models == nil {
		s.models = map[string][2]int{}
	}
}

// pastFork passes a fork's fork point (passFork) once the fold holds it:
// next is the seq of the record about to be applied (Apply), or the one
// after the head (finish). The one place a fold judges the fork point.
func (s *State) pastFork(next uint64) {
	if s.fork != 0 && next > s.fork {
		s.passFork()
	}
}

// passFork marks every step's approvals so far as a fork's copies of
// its origin's: evidence (ToolStep.evidence). Once.
func (s *State) passFork() {
	if s.forked {
		return
	}
	s.forked = true
	for id := range s.Steps {
		s.ownStep(id).evidence = s.fork
	}
}

// Apply folds one more record into s; the executor uses it for its own
// appends instead of reading them back. It judges r alone, not the head
// it stops at (finish): a reader folding a tail read from a store at its
// head uses ApplyTail. r must be the record after the head s stands at
// (seq 1 for a State that holds no record): a gap or a repeat is
// ErrDamaged, as the fold could not equal the fold of the journal.
// On error s is left partly applied and must be dropped.
func (s *State) Apply(r journal.StoredRecord) error {
	if r.Seq != s.head+1 {
		return fmt.Errorf("%w: seq %d %s/%s does not follow the head at seq %d", ErrDamaged, r.Seq, r.Kind, r.Phase, s.head)
	}
	s.init()
	s.pastFork(r.Seq)
	s.head = r.Seq
	if s.editing != "" && (r.Kind != journal.KindWait || r.Step != s.editing) {
		return fmt.Errorf("%w: seq %d %s/%s: an edit of %s is not followed by its new wait", ErrDamaged, r.Seq, r.Kind, r.Phase, s.editing)
	}
	s.attach(r.Record)
	var err error
	known := true
	switch {
	case r.V > recordV:
		known = false
	case r.Kind == journal.KindTurn && r.Phase == journal.PhaseStart:
		err = s.turnStart(r.Record)
	case r.Kind == journal.KindTurn && r.Phase == journal.PhaseQueued:
		err = s.turnQueued(r.Record)
	case r.Kind == journal.KindTurn && r.Phase == journal.PhaseEnd:
		err = s.turnEnd(r.Record)
	case r.Kind == journal.KindTurn && r.Phase == journal.PhaseAdopt:
		err = s.turnAdopt(r.Record)
	case r.Kind == journal.KindModel && r.Phase == journal.PhaseIntent:
		s.modelIntent()
	case r.Kind == journal.KindModel && r.Phase == journal.PhaseResult:
		err = s.modelResult(r.Record)
	case r.Kind == journal.KindTool && r.Phase == journal.PhaseIntent:
		err = s.toolIntent(r.Record)
	case r.Kind == journal.KindTool && r.Phase == journal.PhaseResult,
		r.Kind == journal.KindChild && r.Phase == journal.PhaseResult:
		err = s.toolResult(r.Record)
	case r.Kind == journal.KindChild && r.Phase == journal.PhaseIntent:
		err = s.childIntent(r.Record)
	case r.Kind == journal.KindWait && r.Phase == "":
		err = s.wait(r.Record)
	case r.Kind == journal.KindCancel && r.Phase == "":
		err = s.cancel(r.Record)
	case r.Kind == journal.KindSteer && r.Phase == "":
		err = s.steer(r.Record)
	case r.Kind == journal.KindGrant && r.Phase == "":
		err = s.grant(r.Record)
	case r.Kind == journal.KindGrantRevoked && r.Phase == "":
		err = s.grantRevoked(r.Record)
	case r.Kind == journal.KindLeaf && r.Phase == "":
		err = s.leaf(r.Record)
	case r.Kind == journal.KindBranchSummary && r.Phase == "":
		err = s.branchSummary(r.Record)
	case r.Kind == journal.KindLabel && r.Phase == "":
		err = s.label(r.Record)
	case r.Kind == journal.KindInfo && r.Phase == "":
		err = s.info(r.Record)
	case r.Kind == journal.KindCustom && r.Phase == "":
		err = s.custom(r.Record)
	case r.Kind == journal.KindCustomMessage && r.Phase == "":
		err = s.customMessage(r.Record)
	case r.Kind == journal.KindPin && r.Phase == "":
		err = s.pin(r.Record)
	case r.Kind == journal.KindCompaction && r.Phase == "":
		err = s.compaction(r.Record)
	case r.Kind == journal.KindDecision && r.Phase == journal.PhaseApproved:
		err = s.approved(r.Record)
	case r.Kind == journal.KindDecision && r.Phase == "" && r.Flags&journal.FlagCritical != 0:
		known, err = s.decision(r.Record)
	case r.Kind == journal.KindInbox && r.Phase == journal.PhaseNote:
		s.note(r.Record)
	case r.Kind == journal.KindStarted && r.Phase == "":
		err = s.startMark(r.Record)
	case r.Kind == journal.KindReserve && r.Phase == "":
		// The room the writer declared, corrected (checkRoom): no state.
	case r.Kind == journal.KindDecision && r.Phase == "":
		// Evidence, or an approve or deny whose effect is in the records
		// beside it (an intent with authz, a `denied` result, a grant).
	default:
		known = false
	}
	if r.Kind == journal.KindDecision {
		s.decidedBy(r)
	}
	if errors.Is(err, ErrReservedKey) {
		// A reserved name is refused at the inbox; read
		// back, it is weft's own meaning this reader does not know, not
		// damage: skipped, or, critical, it keeps this reader out.
		known, err = false, nil
	}
	if !known && r.Flags&journal.FlagCritical != 0 {
		return fmt.Errorf("%w: seq %d: %s/%s v%d", ErrUnsupported, r.Seq, r.Kind, r.Phase, r.V)
	}
	if err != nil {
		return fmt.Errorf("%w: seq %d %s/%s: %w", ErrDamaged, r.Seq, r.Kind, r.Phase, err)
	}
	return nil
}

// note folds an inbox note: evidence, which changes nothing, except a
// message it refuses, which is settled (State.Settled), and a child's
// answer kept on its settled step (NoteChild, NoteChildUndelivered), which marks the step
// ChildAnswered, and the worker's note of a grant (grantNoted), which
// marks the grant Inert, and of a refused approve always (alwaysRefused).
// Only the writer writes a note's reason, after checking
// the row came from the step's holder (planAnswer), so no caller can
// mark a step.
func (s *State) note(r journal.Record) {
	var h journal.NoteHead
	if decodeHead(r.Head, &h) != nil {
		return
	}
	if h.MessageTurnID != "" {
		s.settle(h.MessageTurnID, r.Seq)
	}
	s.grantNoted(r, h)
	if h.Reason == NoteResolvedConflict {
		s.conflictNoted(r, h.InputID)
	}
	s.alwaysRefused(r, h)
	if !childNote(h.Reason) {
		return
	}
	if ts := s.ownStep(r.Step); ts != nil {
		ts.ChildAnswered = true
		ts.reported(h.ChildUsage)
	}
}

// startMark folds a `started` record: each attempt it names is
// marked as one whose handler may have run. A name that matches no
// intent marks nothing: the record only ever adds a mark, so it can never
// make a started call look unstarted.
func (s *State) startMark(r journal.Record) error {
	var h journal.StartedHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	for _, c := range h.Calls {
		ts := s.ownStep(c.Step)
		if ts == nil {
			continue
		}
		for i := range ts.Intents {
			if ts.Intents[i].Attempt == c.Attempt {
				ts.Intents[i].Started = true
			}
		}
	}
	return nil
}

// notStarted reports a tool intent no `started` record names: its
// handler never ran, since a writer writes the mark before any
// handler starts. A child intent has no mark (its child session is the
// effect), and a fork's copy (origin) is the origin's call, which may
// have started there.
func notStarted(in Intent) bool {
	return !in.Started && in.Child == "" && in.Head.Origin == nil
}

// neverRan reports a step none of whose attempts may have started: its
// current intent and every earlier one has no mark.
// One earlier attempt with a mark may have taken effect, so the step is not "never started" whatever its
// latest attempt says: it recovers by its class.
func (t *ToolStep) neverRan() bool {
	return len(t.Intents) > 0 && notStarted(t.Current()) && !t.ranBefore()
}

// ranBefore reports that an attempt before the current one may have
// started: whatever is known of the current attempt, the call may have
// taken effect.
func (t *ToolStep) ranBefore() bool {
	for _, in := range t.Intents[:max(len(t.Intents)-1, 0)] {
		if !notStarted(in) {
			return true
		}
	}
	return false
}

func (s *State) turnStart(r journal.Record) error {
	var h journal.TurnStartHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	in, err := decodeInput(r.Payload.Inline)
	if err != nil {
		return err
	}
	var defaults Values
	var system string
	sent := set{full: h.Prompt != nil}
	if sent.full {
		if sent.values, defaults, system, err = promptOf(h.Prompt, r.Payload.Inline); err != nil {
			return err
		}
	} else {
		sent = sentOf(r.Payload.Inline)
	}
	if s.open() != nil {
		return errors.New("turn start while a turn is open")
	}
	t := Turn{ID: h.TurnID, Start: r.ID, StartSeq: r.Seq, Dropped: s.Dropped[h.TurnID], Input: in, Stamp: h.Stamp, OnChange: h.OnChange,
		Prompt: h.Prompt, System: system, Values: sent.values, Defaults: defaults, Delivered: deliveredStart(r.Actor, h.TurnID)}
	s.sends(r.ID, sent)
	if h.TurnID != "" {
		for _, st := range s.Steered[h.TurnID] {
			// It belongs to this turn, wherever it was recorded (the
			// line of a turn since rolled back): shown when the start is.
			st.Seq = r.Seq
			t.Steers = append(t.Steers, st)
		}
		delete(s.Steered, h.TurnID)
	}
	s.Turns = append(s.Turns, t)
	if h.InputID != "" {
		i := slices.IndexFunc(s.Queued, func(q Queued) bool { return q.InputID == h.InputID })
		switch {
		case i == 0: // the oldest, as a rule: the others are not copied for each start
			s.Queued = s.Queued[1:]
		case i > 0:
			s.Queued = append(s.Queued[:i:i], s.Queued[i+1:]...)
		}
	}
	return nil
}

func (s *State) turnQueued(r journal.Record) error {
	var h journal.TurnStartHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	if _, err := decodeInput(r.Payload.Inline); err != nil {
		return err
	}
	if h.InputID == "" {
		// Only a turn start with the same input_id closes it:
		// without one it would start a turn on every wake.
		return errors.New("queued input with no input_id")
	}
	s.Queued = append(s.Queued, Queued{TurnID: h.TurnID, InputID: h.InputID, Input: r.Payload.Inline, Actor: r.Actor})
	if s.queuedIDs == nil {
		s.queuedIDs = map[string]string{}
	}
	s.queuedIDs[h.TurnID] = r.ID
	return nil
}

func (s *State) turnEnd(r journal.Record) error {
	var h journal.TurnEndHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	t := s.open()
	if t == nil {
		return errors.New("turn end with no open turn")
	}
	t.Ended, t.EndSeq, t.Reason, t.Causes, t.PromptFailed, t.EndPayload = true, r.Seq, h.Reason, h.Causes, h.Prompt, r.Payload.Inline
	return nil
}

func (s *State) turnAdopt(r journal.Record) error {
	var h journal.TurnAdoptHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	t := s.open()
	if t == nil {
		return errors.New("turn adopt with no open turn")
	}
	t.Stamp = h.To
	if h.Prompt == nil {
		return nil
	}
	if t.Prompt != nil {
		return errors.New("turn adopt brings a second text")
	}
	values, defaults, system, err := promptOf(h.Prompt, r.Payload.Inline)
	if err != nil {
		return err
	}
	t.Prompt, t.System, t.Values, t.Defaults = h.Prompt, system, values, defaults
	// The set is the one the turn started with: it stands in the start's
	// place, so a steer before this record still counts after it.
	s.sends(t.Start, set{values: values, full: true})
	return nil
}

func (s *State) modelResult(r journal.Record) error {
	var h journal.ModelResultHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	var resp Response
	if err := json.Unmarshal(r.Payload.Inline, &resp); err != nil {
		return err
	}
	t := s.open()
	if t == nil {
		return errors.New("model result with no open turn")
	}
	if _, dup := s.models[r.Step]; dup {
		return errors.New("model step id repeated")
	}
	s.models[r.Step] = [2]int{len(s.Turns) - 1, len(t.Models)}
	resp.Provider = ProviderStamp{Provider: h.Provider, API: h.API, Model: h.Model}
	m := ModelStep{Step: r.Step, Seq: r.Seq, Response: resp, record: r.ID}
	if h.Req != nil {
		m.ToolsHash = h.Req.Tools
	}
	t.Models = append(t.Models, m)
	t.Asks, t.Called = 0, true
	return nil
}

// modelIntent folds a model intent (non-critical): one more model
// call of the open turn with no recorded answer yet (Turn.Asks). Outside
// an open turn it counts nothing; its head and payload are not read.
func (s *State) modelIntent() {
	if t := s.open(); t != nil {
		t.Asks++
		t.Called = true
	}
}

func (s *State) toolIntent(r journal.Record) error {
	var h journal.ToolIntentHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	var p intentPayload
	if err := json.Unmarshal(r.Payload.Inline, &p); err != nil {
		return err
	}
	ts, err := s.step(r.Step, p.Model)
	if err != nil {
		return err
	}
	if n := len(ts.Intents); n > 0 && r.Attempt <= ts.Intents[n-1].Attempt {
		return errors.New("intent attempt does not rise")
	}
	s.grantUses(r.Step, h.Authz)
	s.toolSchema(p.Name, h.Schema)
	ts.Intents = append(ts.Intents, Intent{Seq: r.Seq, Rev: r.Rev, Attempt: r.Attempt, At: r.At, Head: h,
		Model: p.Model, Call: p.Call, Name: p.Name, Args: p.Args})
	return nil
}

func (s *State) wait(r journal.Record) error {
	var h journal.WaitHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	var p intentPayload
	if err := json.Unmarshal(r.Payload.Inline, &p); err != nil {
		return err
	}
	ts, err := s.step(r.Step, p.Model)
	if err != nil {
		return err
	}
	s.toolSchema(p.Name, h.Schema)
	w := &Wait{Seq: r.Seq, At: r.At, Attempt: r.Attempt, Head: h, Model: p.Model, Call: p.Call, Name: p.Name, Args: p.Args,
		payload: r.Payload.Inline, commit: r.Commit}
	if e := ts.edit; e != nil {
		// The new wait of an edit: the next rev, counting the editor.
		if r.Rev != ts.Wait.Head.Rev+1 {
			return errors.New("an edit's new wait is not at the next rev")
		}
		ts.Wait, ts.Approvals, ts.edit, ts.edited, s.editing = w, []Approval{*e}, nil, true, ""
		if ts.approvers(r.At) >= h.Approvals() {
			ts.approve(e.Seq, r.At, nil)
		}
		return nil
	}
	s.takesGrants(p.Name, h.Always)
	if h.Source == journal.ParkMiddleware && len(ts.Intents) > 0 {
		// A middleware park: the current attempt was answered
		// input_required before its handler ran; the wait gates the next
		// attempt at the next rev, a fresh wait with no approvals.
		cur := ts.Current()
		res, ok := ts.Settled()
		if !ok || res.Status != journal.ToolInputRequired || cur.Child != "" || r.Rev != cur.Rev+1 || r.Attempt <= cur.Attempt {
			return errors.New("a middleware wait for a step whose attempt is not input_required")
		}
		ts.Wait, ts.Approvals, ts.Approved, ts.ApprovedNotAfter, ts.approvedAt = w, nil, 0, time.Time{}, time.Time{}
		return nil
	}
	if ts.Wait != nil || len(ts.Intents) > 0 {
		return errors.New("wait for a step that already has records")
	}
	ts.Wait = w
	return nil
}

// toolResult stores a result. J9: it needs an intent, or a wait, for the
// same step and attempt at a lower seq, of its own kind: a `child` result
// answers a child intent, a `tool` result a tool intent or a wait.
func (s *State) toolResult(r journal.Record) error {
	var h journal.ToolResultHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	ts := s.ownStep(r.Step)
	if ts == nil {
		return errors.New("result with no intent or wait for its step")
	}
	if h.Resolved != "" {
		if err := checkResolved(r, h); err != nil {
			return err
		}
		s.notDone = s.notDone || h.Resolved == journal.ResolvedNotDone
	}
	child := r.Kind == journal.KindChild
	found := !child && ts.Wait != nil && ts.Wait.Attempt == r.Attempt
	for _, in := range ts.Intents {
		found = found || in.Attempt == r.Attempt && (in.Child != "") == child
	}
	if !found {
		return errors.New("result for an attempt with no intent or wait")
	}
	ts.Results = append(ts.Results, Result{Seq: r.Seq, Attempt: r.Attempt, Status: h.Status, Late: h.Late, Payload: r.Payload.Inline, Resolved: h.Resolved, Usage: coreUsage(h.Usage),
		Retry: !child && h.Status == journal.ToolError && retryPayload(r.Payload.Inline)})
	if child {
		ts.reported(h.ChildUsage)
	}
	return nil
}

// retryPayload reports an error payload marked "retry": true
// (toolErrorPayload).
func retryPayload(b []byte) bool {
	var p struct {
		Retry bool `json:"retry"`
	}
	return json.Unmarshal(b, &p) == nil && p.Retry
}

// approved marks an open wait approved with its intent still to write.
func (s *State) approved(r journal.Record) error {
	var h journal.DecisionHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	ts := s.ownStep(r.Step)
	if ts == nil || !ts.Open() || s.open() == nil || h.Outcome != OutcomeApprove || h.WaitID != ts.Wait.Head.WaitID {
		return errors.New("approved decision for no open wait")
	}
	a := Approval{Seq: r.Seq, Approver: approverOf(h, r.Actor), NotAfter: h.NotAfter.Time}
	if !ts.counts(a.Approver) {
		return errors.New("unsigned approved decision on a quorum wait")
	}
	ts.approve(r.Seq, r.At, &a)
	return nil
}

// decision applies a critical decision record (phase ""): one this engine
// applies on the fold, not through the records beside it. An approve
// counts toward the wait's quorum and approves the call once the quorum
// is met; an edit closes the wait, and the next record must be its new
// wait; resolve and resolve_error settle the call with the payload,
// verbatim. It must bind the step's open wait in the open turn. An
// outcome this engine does not know reports known false (J8).
func (s *State) decision(r journal.Record) (known bool, err error) {
	var h journal.DecisionHead
	if err := decodeHead(r.Head, &h); err != nil {
		return true, err
	}
	switch h.Outcome {
	case OutcomeApprove, OutcomeEdit, OutcomeResolve, OutcomeResolveError:
	default:
		return false, nil
	}
	ts := s.ownStep(r.Step)
	if ts == nil || !ts.Open() || s.open() == nil || h.WaitID != ts.Wait.Head.WaitID || h.Commitment != ts.Wait.Head.Commitment {
		return true, errors.New("applied decision for no open wait")
	}
	a := Approval{Seq: r.Seq, Approver: approverOf(h, r.Actor), NotAfter: h.NotAfter.Time}
	if h.Outcome != OutcomeApprove && !ts.counts(a.Approver) {
		return true, errors.New("unsigned applied decision on a quorum wait")
	}
	switch h.Outcome {
	case OutcomeApprove:
		ts.Approvals = append(ts.Approvals, a)
		if ts.approvers(r.At) >= ts.Wait.Head.Approvals() {
			ts.approve(a.Seq, r.At, nil)
		}
	case OutcomeEdit:
		ts.edit, s.editing = &a, r.Step
	default:
		status := journal.ToolOK
		if h.Outcome == OutcomeResolveError {
			status = journal.ToolError
		}
		ts.Results = append(ts.Results, Result{Seq: r.Seq, Attempt: ts.Wait.Attempt, Status: status, Payload: r.Payload.Inline, person: true})
	}
	return true, nil
}

// Approver identity kinds (J14): a signed decision is its key's, an
// unsigned one its sender's. The prefixes keep the two apart, so a
// sender whose id equals a key id is never that key.
const (
	approverKey  = "key:"
	approverFrom = "from:"
)

// approverOf is the identity a quorum counts for a decision (J14):
// "key:" and its signature's key id, else "from:" and its actor's id; ""
// when it has neither.
func approverOf(h journal.DecisionHead, actor *journal.Actor) string {
	switch {
	case h.Sig != nil:
		return approverKey + h.Sig.KeyID
	case actor != nil && actor.ID != "":
		return approverFrom + actor.ID
	}
	return ""
}

// counts reports whether a decision from approver may decide Wait other
// than by deny, or count toward its quorum (J14): any where one approval
// suffices; under a quorum above one only a signed one, one key one
// approver. An unsigned approve on a quorum wait is recorded and never
// counted; Plan does not apply an unsigned edit, resolve or
// resolve_error there.
func (t *ToolStep) counts(approver string) bool {
	return quorumCounts(approver, t.Wait.Head.Approvals())
}

// countsApproval reports whether a counts toward Wait's quorum: its
// approver counts, and it is no copy a fork holds of its origin's
// decisions (J14: those are evidence).
func (t *ToolStep) countsApproval(a Approval) bool {
	return countsToward(a, t.Wait.Head.Approvals(), t.evidence)
}

// countsToward reports whether approval a counts toward a quorum of
// quorum approvers, evidence the fork point a fork's fold has passed (0:
// none): a is past it (J14: a fork's copies of its origin's decisions
// are evidence), and its approver is one the quorum counts, any where
// one approval suffices, a signed one under a quorum above one. The one
// rule the fold (counts, countsApproval) and an approval's readers
// (ApprovalInfo.Approved) count by.
func countsToward(a Approval, quorum int, evidence uint64) bool {
	return a.Seq > evidence && quorumCounts(a.Approver, quorum)
}

// quorumCounts reports whether a quorum of quorum approvers counts
// approver (an approverOf identity): any where one approval suffices,
// only a signed one under a quorum above one.
func quorumCounts(approver string, quorum int) bool {
	return quorum <= 1 || strings.HasPrefix(approver, approverKey)
}

func (s *State) cancel(r journal.Record) error {
	var h journal.CancelHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	if h.TurnID != "" {
		if s.Canceled == nil {
			s.Canceled = map[string]bool{}
		}
		s.Canceled[h.TurnID] = true
		if h.Drop {
			if s.Dropped == nil {
				s.Dropped = map[string]bool{}
			}
			s.Dropped[h.TurnID] = true
		}
	}
	return nil
}

// settle records message turn id as consumed into no turn of its own by
// the record at seq; the first record that settles it stands.
func (s *State) settle(id string, seq uint64) {
	if _, ok := s.Settled[id]; ok {
		return
	}
	if s.Settled == nil {
		s.Settled = map[string]uint64{}
	}
	s.Settled[id] = seq
}

// queued reports a queued input that starts turnID.
func (s *State) queued(turnID string) bool {
	for _, q := range s.Queued {
		if q.TurnID == turnID {
			return true
		}
	}
	return false
}

// steer adds a steer to the open turn it names, or keeps it for the
// queued turn it names until that turn starts. A steered message is
// settled (State.Settled).
func (s *State) steer(r journal.Record) error {
	var h journal.SteerHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	if h.MessageTurnID != "" {
		s.settle(h.MessageTurnID, r.Seq)
	}
	in, err := decodeInput(r.Payload.Inline)
	if err != nil {
		return err
	}
	t := s.open()
	switch {
	case h.TurnID == "":
		return errors.New("steer names no turn")
	case t != nil && t.ID == h.TurnID:
		t.Steers = append(t.Steers, Steer{After: len(t.Models), Seq: r.Seq, Input: in})
	case s.queued(h.TurnID):
		if s.Steered == nil {
			s.Steered = map[string][]Steer{}
		}
		s.Steered[h.TurnID] = append(s.Steered[h.TurnID], Steer{Seq: r.Seq, Input: in})
	default:
		return errors.New("steer for a turn that is neither open nor queued")
	}
	sent := sentOf(r.Payload.Inline)
	sent.steer = true
	s.sends(r.ID, sent)
	return nil
}

// step returns the tool step id for an intent or a wait, creating it on
// first sight and linking it to its model step. Like a model result, it
// needs the open turn, and the model step must be in it: a call is never
// dispatched or parked after its turn ended.
func (s *State) step(id, model string) (*ToolStep, error) {
	pos, ok := s.models[model]
	if !ok {
		return nil, errors.New("tool record for a model step not in the journal")
	}
	if s.open() == nil || pos[0] != len(s.Turns)-1 {
		return nil, errors.New("tool record outside its model step's open turn")
	}
	if ts := s.ownStep(id); ts != nil { // an ended turn's, if the journal uses its id again
		return ts, nil
	}
	ts := &ToolStep{Step: id, at: pos}
	s.Steps[id] = ts
	m := &s.Turns[pos[0]].Models[pos[1]]
	m.Tools = append(m.Tools, id)
	return ts, nil
}

// decodeHead reads a head; an empty head reads as all fields missing.
func decodeHead(h json.RawMessage, v any) error {
	if len(h) == 0 {
		return nil
	}
	return json.Unmarshal(h, v)
}

// Transcript is what the model is shown, on core's message wire, along
// the path from the root to the session's leaf (tree.go). With a
// compaction on the path it is the model context the latest one makes
// (compact.go: its summary, the records it pinned, the records from its
// first kept one, the trims above it replayed); the records stay as
// they are. Otherwise it is each turn's
// input, each model answer's message (an empty one is left out: silent),
// one tool message per model step
// holding each call's applied result in call order, and each steer, in
// record order, exactly as recorded; a branch summary and a custom
// message where they sit on the path. Only records on the path are
// shown: a turn on a branch the session left is not. A record that
// belongs to a step is shown because its owner is on the path, wherever
// it sits: a call's applied result whenever its model step is (a
// reconciled result applied after the session branched away is shown
// when it branches back, and a branch into the middle of a turn shows
// every call with its result). A late answer that came after something
// on the path read the call's `unknown` does not take its place: the
// `unknown` stays as it was read, and the answer follows as a user
// message (late.go). A steer recorded before its turn started
// whenever the turn's start is. A steer comes after
// the results of the model step before it, never between a call and its
// result. It takes no tool list: history is never fitted to the current
// tools, and a call to a tool removed since is shown as it was made.
// Messages are shown as stored: a reasoning part keeps its signature and
// the provider that issued it, and fitting it to the provider now asked
// (dropping another's signature, J13) is the adapter's job. Pure.
func Transcript(s State) []core.Message {
	its := s.modelContext(s.Leaf)
	if len(its) == 0 {
		return nil
	}
	return msgsOf(its)
}

// items is the transcript along the path to leaf, each message with the
// record that owns it (a tool message: its model step's).
func (s *State) items(leaf string) []item {
	on := s.line(leaf)
	return s.itemsOn(on, s.lateAnswers(leaf, on))
}

// tail is the end of items(leaf): every item at seq from or after it, and
// maybe some before. It reads the records of the turn from is in and the
// turns after it, not the whole path: a turn's records stay on one line.
func (s *State) tail(leaf string, from uint64) []item {
	var start uint64
	for i := len(s.Turns) - 1; i >= 0; i-- {
		if s.Turns[i].StartSeq <= from {
			start = s.Turns[i].StartSeq
			break
		}
	}
	return s.itemsOn(s.lineFrom(leaf, start), s.lateAnswers(leaf, nil))
}

// itemsOn is the transcript of the records on the line on, or on the end
// of one that starts with a turn, with the late answers as late has them.
func (s *State) itemsOn(on line, late lateShown) []item {
	out := make([]item, 0, len(on)/2) // about two records to a message
	extras, news := s.extras, late.news
	// flush adds what stands between the turns' messages and is older
	// than before. A turn's messages rise by seq, a step's results with
	// the step's own, so nothing gets between a call and its result.
	flush := func(before uint64) {
		for {
			switch {
			case len(news) > 0 && news[0].seq < before && (len(extras) == 0 || news[0].seq < extras[0].seq):
				out = append(out, news[0])
				news = news[1:]
			case len(extras) > 0 && extras[0].seq < before:
				if id, ok := on.at(extras[0].seq); ok {
					out = append(out, item{shown: extras[0], id: id})
				}
				extras = extras[1:]
			default:
				return
			}
		}
	}
	add := func(seq uint64, m core.Message) {
		if id, ok := on.at(seq); ok {
			flush(seq)
			out = append(out, item{shown: shown{seq: seq, msg: m}, id: id})
		}
	}
	for i := range s.Turns {
		if t := &s.Turns[i]; len(on) > 0 && t.StartSeq >= on[0].seq && on.has(t.StartSeq) {
			s.turnMessages(t, t.StartSeq, late.stays, add)
		}
	}
	flush(math.MaxUint64)
	return out
}

// TurnMessages returns turn t's own messages in conversation order, from
// its records: its input, its steers, each model answer and its calls'
// settled results — whatever a compaction or the leaf shows of them now.
// It is what the turn said and was told, for code: a late answer is the
// call's result, and no message tells of it. Pure.
func TurnMessages(s State, t *Turn) []core.Message {
	var out []core.Message
	s.turnMessages(t, s.node(t.Start).seq, nil, func(_ uint64, m core.Message) {
		if !silent(m) {
			out = append(out, m)
		}
	})
	return out
}

// silent reports the message of a model step that answered nothing (no
// text, no reasoning, no call). Its record stands, and may be a
// compaction's boundary or a pin, but it is shown to nobody: core's loop
// adds no message for such a step, and providers refuse an empty one.
func silent(m core.Message) bool { return m.Role == core.RoleAssistant && len(m.Content) == 0 }

// turnMessages hands turn t's messages to add in conversation order,
// each with the seq of the record that owns it (the input: start). stays
// are the results shown in place of the settled ones (results).
func (s *State) turnMessages(t *Turn, start uint64, stays map[string]Result, add func(seq uint64, m core.Message)) {
	add(start, t.Input)
	steers := t.Steers
	steer := func(after int) {
		for len(steers) > 0 && steers[0].After == after {
			add(steers[0].Seq, steers[0].Input)
			steers = steers[1:]
		}
	}
	steer(0)
	for i, m := range t.Models {
		add(m.Seq, m.Response.Message)
		var results []core.Part
		if len(m.Tools) > 0 {
			results = make([]core.Part, 0, len(m.Tools))
			for part := range s.results(m, stays) {
				results = append(results, part)
			}
		}
		if len(results) > 0 {
			add(m.Seq, core.Message{Role: core.RoleTool, Content: results})
		}
		steer(i + 1)
	}
}

// results are the settled results of model step m's calls as the model
// reads them, in record order; a call with no result yet is left out, and
// one in stays shows that result (lateShown).
func (s *State) results(m ModelStep, stays map[string]Result) iter.Seq[core.ToolResultPart] {
	return func(yield func(core.ToolResultPart) bool) {
		for _, id := range m.Tools {
			res, ok := s.Steps[id].Settled()
			if !ok {
				continue
			}
			if unknown, ok := stays[id]; ok {
				res = unknown
			}
			if !yield(s.ResultPart(id, res)) {
				return
			}
		}
	}
}

// ResultPart is result r of tool step step as the model reads it: its
// call's id and name, and the content resultPart gives, after the
// edited arguments when the call ran on an edit's (OutcomeEdit). In a
// wake's state (capOf) what a person wrote is cut at the tool's result
// cap, as in a run; any other reader sees it whole. A late answer is
// never cut here: it was cut once, when the tool answered, and only a
// wake knows the cap. The step must be one
// s holds. Pure.
func (s *State) ResultPart(step string, r Result) core.ToolResultPart {
	ts := s.Steps[step]
	cur := ts.Current()
	part := resultPart(cur.Call, cur.Name, r)
	if ts.edited && len(ts.Intents) > 0 {
		// The call ran on an edit's arguments, not the model's own: the
		// model is told so.
		part.Content = editedLine + string(cur.Args) + "\n" + part.Content
	}
	if s.capOf == nil || r.Late {
		return part
	}
	limit := s.capOf(cur.Name)
	switch {
	case r.person:
		part.Content = capResult(part.Content, limit)
	case ts.edited && limit > 0:
		part.Content = capResult(part.Content, max(limit, len(editedLine))) // the line itself stays whole
	}
	return part
}

// cutMark is the line that ends a result core cut at a cap
// (core.MaxResultBytes), with the bytes it removed.
const cutMark = "\n…[truncated %d bytes]"

// capResult is core's cut of a result at limit bytes (0: none), on a rune
// boundary, with its marker. A text whose end core cut before (the answer
// of an edited call) counts what that cut removed.
func capResult(s string, limit int) string {
	gone := 0
	if i := strings.LastIndexByte(s, '\n'); i >= 0 {
		if _, err := fmt.Sscanf(s[i:], cutMark, &gone); err == nil && s[i:] == fmt.Sprintf(cutMark, gone) {
			s = s[:i]
		} else {
			gone = 0
		}
	}
	if limit <= 0 || len(s) <= limit {
		if gone > 0 {
			s += fmt.Sprintf(cutMark, gone)
		}
		return s
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + fmt.Sprintf(cutMark, len(s)-cut+gone)
}

// editedLine starts the result of a call that ran on an edit's
// arguments, before them and a newline: core's pinned EDITED line
// (core.EditToolCall, ADR 0007's 2026-11-04 amendment), so an edited
// call reads the same under the engine as in a core run.
const editedLine = "EDITED: the call ran with the arguments "

// resultPart is a recorded result as the model reads it. An `ok`
// payload is the tool's output: a JSON string reads as its value (a core
// tool's text, as the bridge records it), anything else as its bytes.
// Every other status is an error part reading the payload's error text;
// an `unknown` one reads as core's in-run text does, the payload's
// detail as the cause before the one unknown sentence (UnknownText, ADR
// 0033): "OUTCOME_UNKNOWN: <detail>; <UnknownText>". A person's answer
// (Result.Resolved) reads as a sentence about it (personText).
func resultPart(call, name string, r Result) core.ToolResultPart {
	p := core.ToolResultPart{CallID: call, Name: name}
	if r.Resolved != "" {
		p.Content, p.IsError = personText(r), r.Status != journal.ToolOK
		return p
	}
	if r.Status == journal.ToolOK {
		if json.Unmarshal(r.Payload, &p.Content) != nil {
			p.Content = string(r.Payload)
		}
		return p
	}
	p.IsError = true
	var e struct {
		Error  *string `json:"error"` // "" is an error with no text
		Detail string  `json:"detail"`
	}
	if json.Unmarshal(r.Payload, &e) != nil || e.Error == nil {
		p.Content = string(r.Payload)
		return p
	}
	p.Content = *e.Error
	if r.Status == journal.ToolUnknown {
		p.Content = core.CodeOutcomeUnknown + ": " + *e.Error
		if e.Detail != "" {
			p.Content = core.CodeOutcomeUnknown + ": " + e.Detail + "; " + *e.Error
		}
	}
	return p
}

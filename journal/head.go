package journal

import (
	"time"
)

// Head structs by kind. All plain, none
// of it content. Every field is optional: a missing field reads as
// the zero value stated in its comment, and a zero value is omitted when
// written. Marshal a head with CanonicalHead before storing it in
// Record.Head. Head times are durations in milliseconds from the record's
// stored At (J6); the only absolute time is a decision's
// signed not_after.

// timeLayout is the canonical timestamp form: RFC 3339 UTC with exactly
// three fraction digits.
const timeLayout = "2006-01-02T15:04:05.000Z"

// CanonicalTime returns t in UTC truncated to the millisecond: the value a
// timestamp has after a canonical round trip. A store sets Record.At to it.
func CanonicalTime(t time.Time) time.Time { return t.UTC().Truncate(time.Millisecond) }

func formatTime(t time.Time) (string, error) {
	u := CanonicalTime(t)
	if y := u.Year(); y < 0 || y > 9999 {
		return "", Errorf(ErrNotCanonical, "timestamp year %d outside 0000-9999", y)
	}
	return u.Format(timeLayout), nil
}

func parseTime(s string) (time.Time, error) {
	v, err := time.Parse(timeLayout, s)
	if err != nil || v.Format(timeLayout) != s {
		return time.Time{}, Errorf(ErrNotCanonical, "timestamp %q is not YYYY-MM-DDTHH:MM:SS.mmmZ", s)
	}
	return v, nil
}

// Time is an absolute timestamp stored in canonical JSON: a value an
// outside party signs (DecisionHead.NotAfter) and a header's creation
// time (the engine's ext created_at). It encodes as RFC 3339 UTC with
// exactly three fraction digits (2026-11-11T09:00:00.000Z), truncating
// below a millisecond, and decodes only that form. The zero Time is
// omitted (omitzero) and means "not set".
type Time struct{ time.Time }

// MarshalJSON writes the canonical timestamp form.
func (t Time) MarshalJSON() ([]byte, error) {
	s, err := formatTime(t.Time)
	if err != nil {
		return nil, err
	}
	return []byte(`"` + s + `"`), nil
}

// UnmarshalJSON accepts only the canonical timestamp form.
func (t *Time) UnmarshalJSON(b []byte) error {
	if len(b) < 2 || b[0] != '"' || b[len(b)-1] != '"' {
		return Errorf(ErrNotCanonical, "timestamp %s is not a string", b)
	}
	v, err := parseTime(string(b[1 : len(b)-1]))
	if err != nil {
		return err
	}
	t.Time = v
	return nil
}

// Tool classes frozen in a tool intent (J9). They are stored bytes, so
// they are literals here, not core's names; they equal core's replay
// policies (a test holds that). An open set on read.
const (
	ClassNever = "never"
	ClassSafe  = "safe"
	ClassKeyed = "keyed"
)

// Park sources (seam.PendingSource): why a call parked, stored
// in WaitHead.Source. They are stored bytes, so they are literals here,
// not core's names; they equal core's PendingSource values (a test holds
// that). Only the sources the engine writes are named; an open set on
// read.
const (
	ParkApproval   = "approval"    // the tool's approval rule left the call to a person
	ParkSource     = "park_source" // an agent ParkSource (a breakpoint)
	ParkMiddleware = "middleware"  // records written before weft 0.27 only: a tool layer or the dispatch gate parked it before its handler ran
)

// Tool result statuses (J9). An open set.
const (
	ToolOK            = "ok"
	ToolError         = "error"
	ToolUnknown       = "unknown"
	ToolDenied        = "denied"
	ToolCanceled      = "canceled"
	ToolInputRequired = "input_required"
)

// Turn on_change policies. Missing means OnChangeAdopt.
const (
	OnChangeAdopt = "adopt"
	OnChangeHold  = "hold"
)

// Adopt causes. An open set.
const (
	CauseDeploy   = "deploy"
	CauseOperator = "operator"
	CauseRollback = "rollback"
	CauseConfig   = "config"
)

// Stamp is the version a turn runs under (J13).
type Stamp struct {
	LoopProto Proto  `json:"loop_proto,omitempty"` // on the Proto scale; 0: unknown.
	AgentRev  string `json:"agent_rev,omitempty"`  // tagged hash of prompt, tool schemas, guardrails, model config; "": unknown.
	Build     string `json:"build,omitempty"`      // "": unknown.
}

// TurnStartHead: kind turn, phase start (J13). Its stamp is written flat
// (loop_proto, agent_rev, build). A turn queued record (phase queued) uses
// the same head with only TurnID and InputID set; the turn start with the
// same InputID closes it (J10).
type TurnStartHead struct {
	TurnID  string `json:"turn_id,omitempty"`  // minted at ingress, unique per session (J3); "": none.
	InputID string `json:"input_id,omitempty"` // inbox row consumed; "": not from the inbox.
	Stamp
	OnChange string `json:"on_change,omitempty"` // OnChangeAdopt or OnChangeHold; "": adopt.
	// Prompt names the prompt the turn's instructions were made from: the
	// payload then holds the text (system), all the values set for the
	// turn (values) and the defaults the text used (defaults, which win for
	// the turn over a value of the same name). nil: the
	// turn runs under the program's instructions, and values are only
	// what its message sent. A record with it needs reader level 3.
	Prompt *PromptRef `json:"prompt,omitempty"`
}

// PromptRef names one version of a prompt.
type PromptRef struct {
	Name    string `json:"name,omitempty"`
	Version string `json:"version,omitempty"` // the version id, "p1:" and a hash of the prompt's source.
}

// TurnEndHead: kind turn, phase end.
type TurnEndHead struct {
	TurnID string `json:"turn_id,omitempty"`
	Reason string `json:"reason,omitempty"` // open set; "": the model answered.
	// Causes are codes of the named errors a "model_error" matched, so a
	// reader's error matches them again; open set, nil: none, or unknown.
	Causes []string `json:"causes,omitempty"`
	// Prompt names the prompt the turn's text could not be made from, when
	// that is the cause ("prompt"); nil otherwise. It needs no reader
	// level: a reader that does not know it folds the same end.
	Prompt *PromptRef `json:"prompt,omitempty"`
}

// StepCheck is the adopt-time check of one open step.
type StepCheck struct {
	Step   string `json:"step,omitempty"`
	Rev    uint32 `json:"rev,omitempty"`
	Result string `json:"result,omitempty"` // open set, e.g. "ok", "tool_missing", "schema_changed", "class_changed"; "": not checked.
	Reason string `json:"reason,omitempty"`
}

// TurnAdoptHead: kind turn, phase adopt.
type TurnAdoptHead struct {
	TurnID string      `json:"turn_id,omitempty"`
	From   Stamp       `json:"from,omitzero"`   // zero: unknown.
	To     Stamp       `json:"to,omitzero"`     // zero: unknown.
	Cause  string      `json:"cause,omitempty"` // Cause* constants; "": unknown.
	Checks []StepCheck `json:"checks,omitempty"`
	// Prompt names the prompt a turn that began without a stored text got
	// one from: the payload then holds system, values and defaults, as a
	// turn start's does (TurnStartHead.Prompt). nil: the turn keeps what
	// it has. A record with it needs reader level 3.
	Prompt *PromptRef `json:"prompt,omitempty"`
}

// Usage is the token counts of a model step, a summary, or the child runs
// a tool call started. Zero: not reported.
type Usage struct {
	InputTokens      int64 `json:"input,omitempty"`
	OutputTokens     int64 `json:"output,omitempty"`
	CacheReadTokens  int64 `json:"cache_read,omitempty"`
	CacheWriteTokens int64 `json:"cache_write,omitempty"`
	ReasoningTokens  int64 `json:"reasoning,omitempty"`
}

// Add adds v's counts to u.
func (u *Usage) Add(v Usage) {
	u.InputTokens += v.InputTokens
	u.OutputTokens += v.OutputTokens
	u.CacheReadTokens += v.CacheReadTokens
	u.CacheWriteTokens += v.CacheWriteTokens
	u.ReasoningTokens += v.ReasoningTokens
}

// ReqHashes are tagged hashes of what a model step was shown.
type ReqHashes struct {
	Sys   string `json:"sys,omitempty"`   // system text; "": unknown.
	Tools string `json:"tools,omitempty"` // tool list; "": unknown.
	Cfg   string `json:"cfg,omitempty"`   // model params, the effort level included; "": unknown.
}

// ModelResultHead: kind model, phase result (J13).
type ModelResultHead struct {
	Provider string     `json:"provider,omitempty"`
	API      string     `json:"api,omitempty"`
	Model    string     `json:"model,omitempty"`
	Usage    *Usage     `json:"usage,omitempty"`
	Req      *ReqHashes `json:"req,omitempty"`
}

// Ref names a record in a named journal (J14, J15): never a bare seq, so
// a namespace journal can be added with no format change.
type Ref struct {
	Journal string `json:"journal,omitempty"` // session id, or a namespace journal's id once one exists.
	Seq     uint64 `json:"seq,omitempty"`
}

// Origin marks a record copied by a fork (J12): the source session and
// seq, and optionally the record id and the ChainHash of its stored envelope.
type Origin struct {
	Session string `json:"session,omitempty"`
	Seq     uint64 `json:"seq,omitempty"`
	ID      string `json:"id,omitempty"`
	Hash    string `json:"hash,omitempty"`
}

// ToolIntentHead: kind tool, phase intent (J9). Frozen when written.
// Durations count from the record's store-set At; the
// creation time is At.
type ToolIntentHead struct {
	Key       string  `json:"key,omitempty"`        // idempotency key, stored (J1); "": none.
	KeyScheme string  `json:"key_scheme,omitempty"` // "": none.
	Class     string  `json:"class,omitempty"`      // Class* constants; "": never.
	Schema    string  `json:"schema,omitempty"`     // tagged hash of the input schema; "": unknown.
	Holder    string  `json:"holder,omitempty"`     // assignment id minted with the intent (A4); "": none.
	TTLMs     int64   `json:"ttl_ms,omitempty"`     // the call's deadline from At; required, above 0 (Record.Validate).
	Authz     []Ref   `json:"authz,omitempty"`      // decisions or grant uses that allowed it (J14, A12).
	Origin    *Origin `json:"origin,omitempty"`     // nil: not copied by a fork.
	N         uint32  `json:"n,omitempty"`          // inner CallTool counter (J2); 0: first.
}

// The values of ToolResultHead.Resolved.
const (
	// ResolvedDone: a person says that the call took effect.
	ResolvedDone = "done"
	// ResolvedNotDone: a person says that it did not.
	ResolvedNotDone = "not_done"
)

// StartedHead: kind started (J9): the calls one dispatch group
// starts, each by step and attempt, in dispatch order.
type StartedHead struct {
	Calls []StepAttempt `json:"calls,omitempty"`
}

// StepAttempt names one attempt of a tool step.
type StepAttempt struct {
	Step    string `json:"step,omitempty"`
	Attempt uint32 `json:"attempt,omitempty"`
}

// ToolResultHead: kind tool, phase result (J9).
type ToolResultHead struct {
	Status  string `json:"status,omitempty"`   // Tool* constants; "": unknown.
	Late    bool   `json:"late,omitempty"`     // answers an older attempt; stored, never applied.
	InputID string `json:"input_id,omitempty"` // inbox row consumed; "": not from the inbox.
	// Resolved is set on a person's answer to a call that read `unknown`:
	// ResolvedDone (status ok) or ResolvedNotDone (status error). It is
	// always beside Late, on a record with the person as its actor, and
	// raises the session's reader level to 5. "": no person's answer.
	Resolved string `json:"resolved,omitempty"`
	// Usage is what the child runs the attempt started (core.Subagent)
	// had spent when it was recorded, nested ones included; nil: nothing
	// known. Never a child session's: that is ChildUsage. Additive
	// and omitted when nil, so a call that spent nothing encodes as
	// before, and a reader that does not know it ignores it.
	Usage *Usage `json:"usage,omitempty"`
	// ChildUsage, on a `child` result, is what the child session said
	// with its answer that the run its parent started had spent: model
	// steps, their child runs, summaries. nil: nothing reported. Of the
	// records of one step the first with it counts (NoteHead.ChildUsage
	// included), for the parent run's limit, and for the parent's usage
	// once the child is gone. Additive, as Usage.
	ChildUsage *Usage `json:"child_usage,omitempty"`
}

// ChildIntentHead: kind child, phase intent (J1, J12): the child session
// id is stored, never recomputed. Authz names the decisions or grant
// uses that allowed the call, as a tool intent's does (J14, J15).
// DeadlineMs, from the record's At, is how long the parent waits for the
// child's answer: required, at most MaxOpenTurnAge, so a child that never
// answers cannot hold the parent's turn open. Origin marks an intent a
// fork copied, as a tool intent's does: its child session is the
// origin's, never the fork's. Async freezes the call's mode (J9): true,
// the call's result is the receipt line once the child exists, whatever
// the tool reads by then; additive and omitted when false, so a sync
// intent encodes as before. Deliver, on an Async intent, freezes that the
// child's answer is delivered to the parent's model when it comes (a
// notice in a steer or a turn start); additive and omitted when false.
// The append that writes an intent with Deliver raises the session's
// min_reader (docs/journal-format.md §2), so a reader that does not know
// delivery refuses the session rather than fold the answer as a plain
// note. A child step's result is kind child, phase result, with a
// ToolResultHead.
type ChildIntentHead struct {
	ChildSession string  `json:"child_session,omitempty"`
	Key          string  `json:"key,omitempty"`
	Authz        []Ref   `json:"authz,omitempty"`
	DeadlineMs   int64   `json:"deadline_ms,omitempty"`
	Async        bool    `json:"async,omitempty"`
	Deliver      bool    `json:"deliver,omitempty"`
	Origin       *Origin `json:"origin,omitempty"` // nil: not copied by a fork.
}

// WaitHead: kind wait (J3). Step and Rev name the target step, as the
// contract's wait row does; they must equal the record envelope's Step
// and Rev, and Record.Validate refuses a wait where they differ
// (ErrBadRecord), so neither copy can win over the other.
//
// Class and Schema are the parked call's tool class and input-schema hash
// when the wait was written, as a ToolIntentHead freezes them. A parked
// call has no intent yet, so the wait is the only record that holds them:
// a reader that adopts the turn to another version compares them with the
// current tool before the call is approved and run. Both are
// additive and omitted when empty, so a wait that names neither encodes
// as before.
//
// Quorum is how many approvals from distinct approvers the wait needs
// (Approvals reads it); one deny decides at once. Source is why the
// call parked (a Park* constant, seam.PendingSource). Both are omitted when
// zero.
//
// Always says that the tool allowed a standing approval when the call
// parked (core.AllowAlways), so that a process without the tool can refuse
// one; missing: not allowed. The Worker asks its own tool besides. Never
// beside a Quorum above 1.
type WaitHead struct {
	WaitID     string `json:"wait_id,omitempty"`
	DeadlineMs int64  `json:"deadline_ms,omitempty"` // from the record's At; required, at most MaxOpenTurnAge.
	Step       string `json:"step,omitempty"`        // target step.
	Rev        uint32 `json:"rev,omitempty"`
	Commitment string `json:"commitment,omitempty"` // m1: commit of the request.
	Class      string `json:"class,omitempty"`      // the tool's Class* constant when the call parked; "": never.
	Schema     string `json:"schema,omitempty"`     // tagged hash of the tool's input schema when the call parked; "": unknown.
	Quorum     uint32 `json:"quorum,omitempty"`     // approvals needed from distinct approvers; 0: 1.
	Source     string `json:"source,omitempty"`     // Park* constant; "": unknown.
	Always     bool   `json:"always,omitempty"`     // the tool allows a standing approval.
}

// Approvals is the number of distinct approvals the wait needs: Quorum,
// or 1 when it is missing.
func (h WaitHead) Approvals() int {
	return max(int(h.Quorum), 1)
}

// Validate checks what every wait requires: a wait id (ErrBadID) and a
// deadline (ErrNoDeadline) no later than MaxOpenTurnAge (*CapError).
func (h WaitHead) Validate() error {
	if h.WaitID == "" {
		return Errorf(ErrBadID, "wait has no wait_id")
	}
	if h.DeadlineMs <= 0 {
		return Errorf(ErrNoDeadline, "wait %q deadline_ms %d", h.WaitID, h.DeadlineMs)
	}
	if err := CapOpenTurnAgeMillis.Check(h.DeadlineMs); err != nil {
		return Errorf(err, "wait %q deadline", h.WaitID)
	}
	return nil
}

// Sig is a decision's stored signature (J14).
type Sig struct {
	Alg   string `json:"alg,omitempty"` // open set.
	KeyID string `json:"key_id,omitempty"`
	Value string `json:"value,omitempty"`
}

// DecisionHead: kind decision (J3, J14).
type DecisionHead struct {
	WaitID     string `json:"wait_id,omitempty"`
	Commitment string `json:"commitment,omitempty"` // the wait's commitment it binds (J3); the target step and rev are the record's.
	Outcome    string `json:"outcome,omitempty"`    // open set; "": none.
	Via        string `json:"via,omitempty"`        // pseudonymous.
	NotAfter   Time   `json:"not_after,omitzero"`   // absolute: signed by an outside party.
	Sig        *Sig   `json:"sig,omitempty"`        // nil: unsigned.
	InputID    string `json:"input_id,omitempty"`
	// Always: an approve that asked to grant the call's tool and exact
	// arguments for the future (J14). Under a quorum the approval that
	// completes it mints the grant when any counted approval asked.
	Always bool `json:"always,omitempty"`
}

// GrantHead: kind grant. Schema is the tagged hash of the tool's
// input schema at the mint: an allow grant does not match a call to a tool
// whose schema has changed since, a deny grant still does; "" matches on the name and arguments only.
// ExpiryMs counts from the record's At, on the store's clock (J15); 0:
// never. MaxUses bounds the calls the grant decides, counted on the fold
// from the intents whose authz names it; 0: unlimited.
type GrantHead struct {
	Tool     string `json:"tool,omitempty"`
	Deny     bool   `json:"deny,omitempty"`
	Schema   string `json:"schema,omitempty"`
	ExpiryMs int64  `json:"expiry_ms,omitempty"`
	MaxUses  int64  `json:"max_uses,omitempty"`
	Via      string `json:"via,omitempty"`      // the door it came in by; pseudonymous.
	InputID  string `json:"input_id,omitempty"` // the inbox row consumed, if any
}

// GrantRevokedHead: kind grant_revoked. Grant is the revoked
// grant's record id.
type GrantRevokedHead struct {
	Grant   string `json:"grant,omitempty"`
	InputID string `json:"input_id,omitempty"` // the inbox row consumed
}

// CancelHead: kind cancel, from a consumed cancel row (a durable
// cancel).
type CancelHead struct {
	TurnID  string `json:"turn_id,omitempty"`  // the turn the cancel names
	InputID string `json:"input_id,omitempty"` // the inbox row consumed
	// Drop marks a cancel that drops a turn not started yet from the
	// queue (thread's Turn.Cancel of a queued turn), so a reader tells it from any other
	// cancel; omitted otherwise.
	Drop bool `json:"drop,omitempty"`
}

// SteerHead: kind steer, from a consumed steer row or a message row
// steered into the open turn; the steer text is the payload.
type SteerHead struct {
	TurnID  string `json:"turn_id,omitempty"`  // the open turn it steers
	InputID string `json:"input_id,omitempty"` // the inbox row consumed
	// MessageTurnID is the turn id minted for the consumed message row
	// (its head's turn_id) when the row is a message the BusySteer
	// policy steered into TurnID, so a reader holding only that id tells
	// what became of the message; omitted for a steer row.
	MessageTurnID string `json:"message_turn_id,omitempty"`
}

// InputHead is the head of any other record that consumes an inbox row.
type InputHead struct {
	InputID string `json:"input_id,omitempty"`
}

// NoteHead: kind inbox, phase note (J10): a consumed row that applies to
// nothing. Reason says why a message row started no turn (NoteBusy,
// NoteInput), so its sender can be told; omitted for any other
// row, and for a message row whose turn the records already hold (its
// sender's handle settles from that turn).
type NoteHead struct {
	InputID string `json:"input_id,omitempty"`
	Reason  string `json:"reason,omitempty"`
	// MessageTurnID is the turn id minted for the consumed message row
	// (its head's turn_id) beside a Reason that refuses it, so a reader
	// holding only that id tells what became of the message; omitted
	// with no Reason, for a row that is not a message, and for a message
	// whose head names no turn.
	MessageTurnID string `json:"message_turn_id,omitempty"`
	// ChildUsage, on a note that keeps a child session's answer, is as a
	// `child` result's (ToolResultHead.ChildUsage).
	ChildUsage *Usage `json:"child_usage,omitempty"`
}

// The reasons a NoteHead gives for a message row that started no turn.
const (
	// NoteBusy: the row's busy policy was Reject and a turn was open.
	NoteBusy = "busy"
	// NoteInput: the row does not decode as a message.
	NoteInput = "input"
)

// LeafHead: kind leaf. Target is the record later records attach
// to; "" is the root: the next record starts a new line from nothing.
// Abandoned marks the settlement of a send that never ran (a turn
// canceled before it started), not a navigation. No payload.
type LeafHead struct {
	Target    string `json:"target,omitempty"`
	Abandoned bool   `json:"abandoned,omitempty"`
	InputID   string `json:"input_id,omitempty"` // the inbox row consumed, if any
}

// BranchSummaryHead: kind branch_summary. From is the record the
// left branch grew from; "" is the root. The summary text is the
// payload. It is written with its leaf, in one append.
type BranchSummaryHead struct {
	From string `json:"from,omitempty"`
}

// LabelHead: kind label. Target is the labelled record; the name
// is the payload.
type LabelHead struct {
	Target  string `json:"target,omitempty"`
	InputID string `json:"input_id,omitempty"` // the inbox row consumed
}

// CustomHead: kinds custom and custom_message. Kind is the
// caller's; the "weft/" prefix is reserved. A custom record's payload is
// the caller's data, a custom_message's one message on core's message
// wire.
type CustomHead struct {
	Kind    string `json:"kind,omitempty"`
	InputID string `json:"input_id,omitempty"` // the inbox row consumed
}

// PinHead: kind pin. Target is a record that carries a message.
// No payload.
type PinHead struct {
	Target  string `json:"target,omitempty"`
	InputID string `json:"input_id,omitempty"` // the inbox row consumed
}

// Compaction reasons. An open set.
const (
	CompactManual    = "manual"    // the host asked for it
	CompactThreshold = "threshold" // the trigger fired before a model step
	CompactTrim      = "trim"      // a trimmer's stubs, no summary
	CompactHook      = "hook"      // a CompactionConfig.Before hook replaced the trigger's plan (a manual one stays manual, an overflow re-run's overflow)
	CompactOverflow  = "overflow"  // a model step failed with a context overflow; its re-ask is no restart
)

// CompactionHead: kind compaction. FirstKept is the first record
// the model is still shown raw; Pinned the pinned records below it,
// shown after the summary; TokensBefore the estimated context it
// replaced. Provider, Model and Usage are the summarizer's, absent on a
// trim. A trim keeps the boundary in force: its FirstKept is the one
// before it ("" when none governs).
type CompactionHead struct {
	Reason       string   `json:"reason,omitempty"`
	FirstKept    string   `json:"first_kept,omitempty"`
	Pinned       []string `json:"pinned,omitempty"`
	TokensBefore int64    `json:"tokens_before,omitempty"`
	Provider     string   `json:"provider,omitempty"`
	Model        string   `json:"model,omitempty"`
	Usage        *Usage   `json:"usage,omitempty"`
	InputID      string   `json:"input_id,omitempty"` // the inbox row consumed, if any
}

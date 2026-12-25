package engine

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// LoopProto is the level of this engine's loop on the one version scale:
// the level it writes on turn starts (journal.Stamp) and the min_reader
// a turn start raises a session to. Plan yields an open turn stamped
// above it.
const LoopProto journal.Proto = 1

// DeliverProto is the level a child intent with deliver needs
// (journal.ChildIntentHead.Deliver): the append that writes one raises
// the session's min_reader to it, so a reader that would fold the
// delivered answer as a plain note (the 0.26 line, ReaderProto 1) refuses
// the session.
const DeliverProto journal.Proto = 2

// PromptProto is the level a record whose head names a prompt needs
// (journal.TurnStartHead.Prompt): a reader below it would run the turn
// under its own instructions in place of the stored ones.
const PromptProto journal.Proto = 3

// EvalProto is the level a session of a test run is created at (ExtEval):
// a reader below it does not know the marks and would run its tools.
const EvalProto journal.Proto = 4

// ResolveProto is the level a person's answer to an `unknown` call needs
// (journal.ToolResultHead.Resolved): a reader below it would show the
// model the person's words as the tool's own result, and replace them.
const ResolveProto journal.Proto = 5

// LimitProto is the level a child session with a limit of its own from its
// parent is created at (ExtLimit): a reader below it would spend without
// one.
const LimitProto = ResolveProto

// ReaderProto is the highest min_reader this build reads and continues:
// the top of its reader range. It claims with [LoopProto, ReaderProto],
// so the store refuses it a session whose min_reader is above it (J8),
// and every read refuses one (Readable).
const ReaderProto = ResolveProto

// ActionKind names what the executor does next.
type ActionKind int

// The actions Plan returns. Each consuming action names its inbox row in
// Action.Row; the executor consumes the row in the same append as the
// records the action writes (J10).
const (
	// ActStartTurn starts a turn: from a message row (Row, TurnID) or,
	// when Input is set, from the oldest queued input (no row).
	ActStartTurn ActionKind = iota + 1
	// ActQueueInput consumes a message row that arrived while a turn is
	// open into a turn queued record (Row, TurnID); a later turn starts
	// from it (J10).
	ActQueueInput
	// ActEvidence consumes a row that applies to nothing into an inbox
	// note (J10): an unknown kind, a row that does not decode, an answer
	// from someone other than the attempt's holder. Note is the note's
	// reason for a message row (journal.NoteBusy, journal.NoteInput).
	ActEvidence
	// ActSteer consumes Row, a steer row or a BusySteer message, into a
	// steer record for the turn TurnID, the open one or a queued one; that
	// turn's next model call is shown it.
	ActSteer
	// ActNoteCancel consumes a cancel row whose turn is not open into a
	// cancel record; if that turn starts later, it ends `canceled` first.
	ActNoteCancel
	// ActCancel ends the open turn `canceled`: it consumes Row (none when
	// the cancel is already recorded) and appends, in one append, the
	// first records of the calls in Intents (the last model step's calls
	// that have none yet), one result per Settle entry, and the turn end.
	// With Input, Row is a BusyInterrupt or BusyRollback message: it is
	// consumed into the start of Input's turn, after the end in the same
	// append, instead of a cancel record.
	ActCancel
	// ActLateResult consumes a tool_result row into a result for Step and
	// Attempt with Status and Payload. Late marks an answer that does not
	// settle the attempt the normal way: an older attempt's, or one that
	// replaces `unknown` (written under a random record id).
	ActLateResult
	// ActResolve consumes a resolve row into the late result Status, a
	// person's answer Resolved, for Step and Attempt.
	ActResolve
	// ActDecide consumes a decision row (Row, Decision) into a decision
	// record. Apply reports that it matches the open wait of Step and
	// Attempt in the journal; the executor applies it only if its
	// signature also verifies (J14), in one append: approve writes the
	// intent, deny a `denied` result, edit the new wait at rev+1 (and its
	// intent), resolve and resolve_error nothing beside the decision.
	// Tally marks an approval that does not meet the wait's quorum, or an
	// edit whose new wait needs more approvers: no intent, the decision is
	// counted on the fold. Deferred marks an approval or edit that meets
	// it but whose call does not fit the push budget: no intent either
	// (an approval is recorded under journal.PhaseApproved), and a later
	// plan writes it.
	ActDecide
	// ActExpire records an `expired` decision for the wait of Step and a
	// `denied` result for Attempt: an open wait past its deadline,
	// or an approval recorded alone whose not_after passed before its
	// intent was written.
	ActExpire
	// ActCallModel asks the model for the next step of the open turn.
	ActCallModel
	// ActAppendIntents appends Intents in one append (J9). The calls
	// named in Settle (over a count cap, J16) get their first record and
	// that result in the same append, and are never dispatched.
	ActAppendIntents
	// ActDispatch starts the tool of Step and Attempt; its intent was
	// committed in this wake.
	ActDispatch
	// ActRecordResult appends one tool result for Step and Attempt.
	// Handled marks an answer a handler of this wake gave.
	ActRecordResult
	// ActEndTurn appends the turn end: the model answered with text, or
	// with an `ok` call to a Tool.Answer tool, or a Worker.Stop condition
	// holds (reason ""); Status is the end reason, Payload its cause
	// (EndModelError: a Worker.Stop condition panicked; EndMaxSteps: the
	// turn's model-step budget is spent).
	ActEndTurn
	// ActWait blocks until a running tool of this wake answers.
	ActWait
	// ActRelease releases the lease: nothing to do, parked on approval
	// waits, or the next step does not fit the push budget. With Leave
	// it holds the lease for a millisecond instead, Row unread.
	ActRelease
	// ActAdopt moves the open turn to the worker's stamp: it appends
	// the adopt record (Adopt) and, in the same append, the first records
	// of the calls in Intents (the last model step's calls with none yet,
	// chosen against another tool list) and one result per Settle entry
	// for the steps that failed the narrow check and those calls. With
	// Text it stores the turn's instructions too.
	ActAdopt
	// ActYield releases without writing: the open turn's loop_proto is
	// above LoopProto, or its on_change policy holds it for
	// another agent_rev. The executor stops even if the release is
	// refused; the lease then lapses.
	ActYield
	// ActReconcile asks the tool's Reconcile about the maybe-started
	// attempt of Step and Attempt found on resume, which would otherwise
	// end `unknown`. Found, it appends an `ok` result with the
	// reconciled payload; not found, it writes nothing and notes the
	// answer in Exec.Missing for the plan (a re-run, `unknown` once the
	// retries are spent, or a wait for the landing moment); no answer,
	// it appends `unknown`.
	ActReconcile
	// ActGrant consumes a grant row (Row) into a grant record, its sender
	// the grantor.
	ActGrant
	// ActRevoke consumes a revoke row (Row) naming a live grant into a
	// grant_revoked record.
	ActRevoke
	// ActChild creates or re-finds the child session of the child step
	// Step and Attempt, and offers it its input (child.go); it writes no
	// record. Until a wake has done it, the session stays due.
	ActChild
	// ActSession consumes a session-record row (Row: branch, label,
	// info, custom, custom message, pin) into its records (tree.go).
	ActSession
	// ActDeliver consumes Row, the child's answer to the Async step Step
	// whose intent asks delivery, into its NoteChild note and, in the
	// same append, a notice to the model (deliver.go): a steer of the
	// open turn, or the start of a turn when none is open; with no room
	// for that, the note alone, under NoteChildUndelivered.
	ActDeliver
)

var actionNames = [...]string{
	ActStartTurn:     "start_turn",
	ActQueueInput:    "queue_input",
	ActEvidence:      "evidence",
	ActSteer:         "steer",
	ActNoteCancel:    "note_cancel",
	ActCancel:        "cancel",
	ActLateResult:    "late_result",
	ActResolve:       "resolve",
	ActDecide:        "decide",
	ActExpire:        "expire",
	ActCallModel:     "call_model",
	ActAppendIntents: "append_intents",
	ActDispatch:      "dispatch",
	ActRecordResult:  "record_result",
	ActEndTurn:       "end_turn",
	ActWait:          "wait",
	ActRelease:       "release",
	ActAdopt:         "adopt",
	ActYield:         "yield",
	ActReconcile:     "reconcile",
	ActGrant:         "grant",
	ActRevoke:        "revoke",
	ActChild:         "child",
	ActSession:       "session",
	ActDeliver:       "deliver",
}

// String returns the action's name, as tests and traces print it.
func (k ActionKind) String() string {
	if k > 0 && int(k) < len(actionNames) {
		return actionNames[k]
	}
	return "action(" + strconv.Itoa(int(k)) + ")"
}

// IntentSpec is one intent to append. Frozen nil: a first intent; the
// executor takes class and schema from the tool definition and mints
// the key. Frozen non-nil: a recovery attempt; the executor copies
// key, key_scheme, class, schema, authz and n from it and
// mints only a new holder (assignment id). Either takes ttl_ms from the
// current tool's timeout, the value the push budget judges.
type IntentSpec struct {
	Step string
	Rev  uint32 // the call's rev (edited arguments); part of the key (J2)
	// Approvals are the seqs of the decisions, or the session grant,
	// that approved a first intent, in seq order; the executor names them
	// in the intent's authz. nil: none.
	Approvals []uint64
	Attempt   uint32
	Model     string
	Call      string
	Name      string
	Args      json.RawMessage
	Frozen    *journal.ToolIntentHead
	// Grant is the session allow grant (its id) that approves a first
	// call (grantCall), which Approvals names. "": none.
	Grant string
	// Cut marks a call that is answered without being judged: one of a
	// step the output limit cut (cutCalls), or one whose arguments its
	// tool refuses (capCalls). Its intent only gives that result a call to
	// answer. It
	// opens no wait and no child, whatever its tool asks for.
	Cut bool
	// Until is, for a recovery attempt of a call that never started
	// (notStarted), the deadline its intent froze, on the store clock:
	// the new intent's ttl_ms runs to it and no further. Zero:
	// the intent takes its tool's timeout.
	Until time.Time
}

// Action is one thing to do. Which fields are set depends on Kind; each
// Act* constant names its fields.
type Action struct {
	Kind     ActionKind
	Row      journal.InboxRow
	TurnID   string
	Input    *Queued
	Step     string
	Attempt  uint32
	Status   string
	Payload  []byte
	Causes   []string           // ActEndTurn, ActCancel: the codes of the end's cause (causes)
	Prompt   *journal.PromptRef // ActCancel: the prompt the turn's text could not be made from
	Handled  bool
	Late     bool
	Apply    bool
	Tally    bool
	Deferred bool
	// Refused (ActDecide) is why the decision cannot apply as planned
	// (fit), "" when it can; decide judges the signature and an edit's
	// arguments beside it.
	Refused  Refusal
	Decision *journal.DecisionHead
	// Resolved (ActResolve) is the person's answer.
	Resolved string
	// Always (ActDecide) asks an applied approval to grant the call's
	// tool and exact arguments for the future; By is the approval
	// class the decision row carries (rows offered before weft 0.27).
	Always bool
	By     string
	// Note (ActEvidence) is the note's reason: why a message row started
	// no turn, or NoteChild for a child's answer that met its step
	// settled; "" for any other row.
	Note    string
	Intents []IntentSpec
	Settle  []Action // ActCancel, ActAdopt: one ActRecordResult per step it settles
	Adopt   *journal.TurnAdoptHead
	// Text (ActAdopt) says that the turn gets the instructions of the
	// worker's prompt with the adopt, or ends for want of them.
	Text bool
	// Leaf (ActCancel) is a leaf written after the turn end: a
	// rollback's branch back, or the abandoned settlement of a turn
	// canceled before it started (tree.go). nil: none.
	Leaf *journal.LeafHead
	// Unfit (ActRelease under push) names the step that does not fit
	// the time left and the time it needs; "" for any other release.
	Unfit string
	// Need (ActRelease under push) is the time the step that does not fit
	// the time left needs; 0 when nothing is held back for time.
	Need time.Duration
}

// LocalPhase is the executor's knowledge of a step attempt in this wake.
type LocalPhase int

// Local phases.
const (
	// LocalFresh: the intent committed in this wake; not dispatched yet.
	LocalFresh LocalPhase = iota + 1
	// LocalRunning: dispatched in this wake; no answer yet.
	LocalRunning
	// LocalDone: the handler answered; the result is not appended yet.
	LocalDone
	// LocalChild: a child step whose child session this wake created or
	// re-found; it waits for the child's answer (child.go).
	LocalChild
	// LocalChildWaits: a child step whose child session this wake did not
	// create, since MaxSubagents child sessions of the session run
	// (findChild); cleared by the wake's next append, when one may have
	// settled.
	LocalChildWaits
)

// Local is what the executor knows about one step attempt in this wake.
type Local struct {
	Attempt uint32
	Phase   LocalPhase
	Status  string // LocalDone
	Payload []byte // LocalDone
	// Usage is what the attempt's child runs spent, for the result
	// record this wake writes of it (resultRecord).
	Usage core.Usage
	// late is completion.late.
	late bool
}

// Missing is a Reconcile "not found" for one attempt. Asked is the
// store time the wake knew when the ask started (the lease's last known
// now, never later than the store's clock); Landing is the moment the
// attempt can no longer land (landing). The answer settles nothing until
// Asked is past Landing: before that an effect in flight could still
// answer it.
type Missing struct {
	Attempt uint32
	Asked   time.Time
	Landing time.Time
}

// held reports a "not found" asked before its attempt's landing moment
// for attempt: the step waits for that moment, when recovery asks again.
func (m Missing) held(attempt uint32) bool {
	return m.Attempt == attempt && !m.Asked.After(m.Landing)
}

// Exec is what the executor knows within one wake beside the journal: its
// own step attempts, and the worker's configuration (push budget, stamp,
// tool shapes). It dies with the wake: a new wake starts from the
// worker's configuration and no attempts, so nothing in it needs
// rebuilding from the store.
type Exec struct {
	// Local holds this wake's step attempts by step id: an intent it
	// committed, a call it runs, an answer it holds. A step with no entry
	// was found on resume.
	Local map[string]Local
	// Missing holds this wake's Reconcile "not found" answers by step id:
	// which attempt was asked, when, and when it can no longer
	// land. nil or no entry: not asked in this wake.
	Missing map[string]Missing
	// Push, when set, is the push budget; nil: no budget. A step
	// fits when its timeout is at most Remaining.
	Push *PushBudget
	// Stamp is the worker's own version (Worker.Stamp): an open turn
	// stamped otherwise is adopted to it first.
	Stamp journal.Stamp
	// Prompt reports a worker with a prompt (Worker.Prompt): an open turn
	// that stores no text is adopted with one first (needsText).
	Prompt bool
	// Tools holds the shape of each deployed tool by name, for the
	// narrow check at adopt.
	Tools map[string]ToolShape
	// ToolsHash is the hash of the tool list this worker shows the model
	// (req.tools). At adopt, the last model step's calls that have no
	// record yet are denied when the model was shown another list.
	ToolsHash string
	// SignedOnly reports a session whose header carries
	// FlagRequireSigned: a grant row, unsigned, is evidence.
	SignedOnly bool
	// Child reports a child session (its header has a lineage): a
	// steer for a turn that has ended is evidence there, never a
	// follow-up turn whose answer no parent reads.
	Child bool
	// Parks holds, by tool name, the Park rule answers (Tool.Park) for
	// the open turn's model step whose first records are not written
	// yet, read once for that step by the executor: capCalls counts a
	// call a rule parks as a wait, and its first record is that wait.
	// A tool with no entry has no rule, or its rule did not park.
	Parks map[string]string
	// rows is what the inbox rows judged so far decode to; the wake keeps
	// one over its plans. nil: this plan decodes them.
	rows *rowCache
	// Stop is the Worker.Stop verdict for the open turn's last model
	// step, read once by the executor when every call of that step has
	// its result; its Step is "" until then.
	Stop StopVerdict
	// LeaseTTL is the worker's lease time (Worker.TTL): how long after a
	// call's deadline a person may say that it was not done
	// (ToolStep.NotDoneAfter).
	LeaseTTL time.Duration
	// MaxSteps is the worker's turn budget (Worker.MaxSteps); 0: none.
	MaxSteps int
	// Parallelism is the worker's dispatch bound (Worker.Parallelism);
	// 0: none.
	Parallelism int
	// UsageLimit, DetectLoops and MaxModelRetries are the worker's turn
	// guards (Worker.UsageLimit, Worker.DetectLoops,
	// Worker.MaxModelRetries); zero: none.
	UsageLimit      core.Usage
	DetectLoops     int
	MaxModelRetries int
	// MaxRestarts is the worker's restart bound (Worker.MaxRestarts,
	// its default applied); 0: none.
	MaxRestarts int
	// Given is what a child session was given of its parent's limit
	// (ExtLimit), for the turn GivenTurn alone, which the parent started
	// (limitOf); zero: none.
	Given     core.Usage
	GivenTurn string
}

// rowFacts is what a message or a steer row decodes to, whatever the
// session holds.
type rowFacts struct {
	turnID     string // a message's, with busy and ok (decodeMessage)
	busy       Busy
	ok         bool   // the message decodes, or the steer's input does
	interrupts bool   // Interrupts
	record     string // a steer's record id (rowRecordID)
}

// rowCache holds what the waiting inbox rows decode to, by their seq: each
// plan judges every row that waits. The wake that owns it forgets a row it
// consumed, and one that a read no longer shows as it was.
type rowCache struct {
	rows  map[uint64]rowFacts
	turns map[string]int // how many message rows name each turn; nil until asked
}

// facts is r's rowFacts.
func (c *rowCache) facts(r *journal.InboxRow) rowFacts {
	f, ok := c.rows[r.Seq]
	if ok {
		return f
	}
	switch r.Kind {
	case RowMessage:
		f.turnID, f.busy, f.ok = decodeMessage(*r)
		f.interrupts = Interrupts(*r)
	case RowSteer:
		_, err := decodeInput(r.Payload)
		f.ok, f.record = err == nil, rowRecordID(r.DedupeKey)
	}
	if c.rows == nil {
		c.rows = map[uint64]rowFacts{}
	}
	c.rows[r.Seq] = f
	return f
}

// waits reports that a message row in inbox names turnID: that turn has not
// started and is not queued yet.
func (c *rowCache) waits(inbox []journal.InboxRow, turnID string) bool {
	if c.turns == nil {
		c.turns = map[string]int{}
		for i := range inbox {
			if r := &inbox[i]; r.Kind == RowMessage {
				if f := c.facts(r); f.ok {
					c.turns[f.turnID]++
				}
			}
		}
	}
	return c.turns[turnID] > 0
}

// consumed forgets the row at seq, which the inbox no longer holds.
func (c *rowCache) consumed(seq uint64) {
	if f := c.rows[seq]; f.ok && f.record == "" && c.turns != nil {
		c.turns[f.turnID]--
	}
	delete(c.rows, seq)
}

// read forgets each row of was that now, read after it, does not hold with
// the same bytes: an erase empties the rows that wait, and a session deleted
// and begun again under its key counts its rows from the start.
func (c *rowCache) read(was, now []journal.InboxRow) {
	c.turns = nil
	for i := range was {
		r := &was[i]
		for len(now) > 0 && now[0].Seq < r.Seq {
			now = now[1:]
		}
		if len(now) == 0 || now[0].Seq != r.Seq || now[0].Kind != r.Kind || now[0].DedupeKey != r.DedupeKey ||
			!bytes.Equal(now[0].Head, r.Head) || !bytes.Equal(now[0].Payload, r.Payload) {
			delete(c.rows, r.Seq)
		}
	}
}

// StopVerdict is what Worker.Stop answered for model step Step: Met when
// a condition holds; Err, an error object, when one panicked.
type StopVerdict struct {
	Step string
	Met  bool
	Err  []byte
}

// PushBudget is the time budget of a push invocation: a step starts
// only if its timeout fits the time left. One step is one round with no
// tool in flight: a model call, or a batch of calls, which takes as long
// as dispatch in call order under Parallelism and Sequential takes with
// each call taking its timeout (batchTime). A step that does not fit is not started:
// Plan releases, before the batch's intents are written, so the next
// invocation starts it afresh and nothing is left maybe started. Tools
// already in flight finish and are recorded.
type PushBudget struct {
	// Remaining is the time left in the invocation (Worker.Budget).
	Remaining time.Duration
	// Model is a model call's timeout.
	Model time.Duration
	// Tools holds each tool's timeout by name. A call to a tool not in it
	// counts as no time: it is not run (its result is an error).
	Tools map[string]time.Duration
	// Rules holds, by tool name, the bound of each tool's approval rule
	// (Tool.Rule, Tool.RuleTimeout): a batch reserves it before its own
	// time when a call of it is asked (chainBound).
	Rules map[string]time.Duration
	// Parallelism and Sequential are the dispatch rules a batch runs
	// under (Worker.Parallelism, Tool.Sequential by name).
	Parallelism int
	Sequential  map[string]bool
}

// fitsModel reports whether a model call starts under the budget; with
// no budget, always.
func (b *PushBudget) fitsModel() bool { return b == nil || b.Model <= b.Remaining }

// fitsBatch reports whether a batch starts under the budget: the time
// its approval rules take (ruleTime) and then its dispatch
// (batchTime); with no budget, always. A batch that does not fit is
// released for the next invocation, before any rule is asked.
func (b *PushBudget) fitsBatch(specs []IntentSpec) bool {
	return b == nil || b.needs(specs) <= b.Remaining
}

// needs is the time a batch takes at most: its approval rules, then its
// dispatch.
func (b *PushBudget) needs(specs []IntentSpec) time.Duration {
	return b.ruleTime(specs) + b.batchTime(specs)
}

// unfit names what a batch (specs, of what) needs: its approval rules'
// time, then its dispatch.
func (b *PushBudget) unfit(what string, specs []IntentSpec) string {
	r, d := b.ruleTime(specs), b.batchTime(specs)
	if r > 0 {
		return fmt.Sprintf("%s need %v (approval rules %v, then the calls %v)", what, r+d, r, d)
	}
	return fmt.Sprintf("%s need %v", what, d)
}

// fitsDecided reports whether one call no rule is asked about (one a
// person approved, one Reconcile is asked about) starts under the
// budget: its own timeout; with no budget, always.
func (b *PushBudget) fitsDecided(name string) bool {
	return b == nil || b.batchTime([]IntentSpec{{Name: name}}) <= b.Remaining
}

// ruleTime is how long the approval rules of a batch may take: the
// longest bound among the calls a rule is asked about (a first call no
// person decided, chainBound's test on the spec), for the rules of one
// batch are asked at once (askChain); 0 when none is.
func (b *PushBudget) ruleTime(specs []IntentSpec) time.Duration {
	var d time.Duration
	for _, sp := range specs {
		if r, ok := b.Rules[sp.Name]; ok && asksRule(sp) {
			d = max(d, r)
		}
	}
	return d
}

// batchTime is how long specs take dispatched as gate dispatches them,
// each call taking its timeout: the latest end schedule gives. With no
// bound and no Sequential call it is the longest call's timeout.
func (b *PushBudget) batchTime(specs []IntentSpec) time.Duration {
	durs, seq := make([]time.Duration, len(specs)), make([]bool, len(specs))
	for i, sp := range specs {
		durs[i], seq[i] = b.Tools[sp.Name], b.Sequential[sp.Name]
	}
	var end time.Duration
	for _, e := range schedule(durs, seq, b.Parallelism) {
		end = max(end, e)
	}
	return end
}

// schedule is when each call of a batch ends at the latest, from the
// batch's start, each taking its duration in durs, dispatched as gate
// dispatches them: in order, at most par at once (0: no bound), a
// Sequential call (seq) once every earlier one has finished, alone, and
// no call overtaking an earlier one. It is the push budget's measure of
// a batch (batchTime) and each intent's frozen deadline
// (freezeDeadlines), so a call held back never spends its own timeout
// waiting.
func schedule(durs []time.Duration, seq []bool, par int) []time.Duration {
	ends := make([]time.Duration, len(durs))
	var now, end time.Duration // the latest start so far; the batch's end
	var running []time.Duration
	for i, d := range durs {
		switch {
		case seq[i]:
			now = end // every earlier call has finished
			running = running[:0]
			end = now + d
			now = end // nothing after it starts before it finishes
			ends[i] = end
			continue
		case par > 0 && len(running) >= par:
			slices.Sort(running)
			now = max(now, running[0]) // the first slot to free
			running = running[1:]
		}
		running = append(running, now+d)
		end = max(end, now+d)
		ends[i] = now + d
	}
	return ends
}

// canceledPayload is the result payload Plan writes for a call
// canceled before it ran.
var canceledPayload = []byte(`{"error":"canceled before it ran"}`)

// notStartedPayload is the result of a call that never started (no
// `started` record) and whose frozen deadline passed before
// recovery could dispatch it again.
var notStartedPayload = []byte(`{"error":"not started: its deadline passed before it could be dispatched"}`)

// neverStartedPayload is the result of a call none of whose n attempts
// started: it was dispatched again MaxAutoRetries times without
// starting. n counts only never-started attempts: a call one of whose
// attempts may have started recovers by its class instead (neverRan).
func neverStartedPayload(n int) []byte {
	return errorPayload(fmt.Errorf("not started: dispatched %d times and it never started", n))
}

// maxStepsPayload is the end payload of a turn that spent its model-step
// budget (EndMaxSteps): core.ErrMaxSteps's text.
var maxStepsPayload = errorPayload(core.ErrMaxSteps)

// retriesSpentPayload is the `unknown` payload of a call Reconcile
// answered "not found" once it could no longer land, after MaxAutoRetries
// re-runs.
var retriesSpentPayload = unknownPayload(fmt.Sprintf("reconcile: not found; the %d automatic retries are spent", MaxAutoRetries))

// rerunsSpentPayload is the `unknown` payload of a Safe or a Keyed
// call found started with no answer after
// MaxAutoRetries automatic re-runs.
var rerunsSpentPayload = unknownPayload(fmt.Sprintf("the call gave no answer and its %d automatic re-runs are spent", MaxAutoRetries))

// notRerunPayload is the `unknown` payload of a call that may have started
// and is not run again (its class forbids it, or a cancel came).
var notRerunPayload = unknownPayload("it was not run again; a person must decide")

// childCancelPayload is the `unknown` payload of a child step canceled
// while its child session may run: the child's answer replaces it.
var childCancelPayload = unknownPayload("canceled while its child session ran; if it still answers, you will be told")

// Plan returns the next actions for one session. It is pure: no store, no
// clock, no randomness; now is the store's clock (J6). The executor runs
// the actions in order, then plans again. Ids are minted by the executor;
// the only ids Plan derives are tool step ids (ToolStepID, minted once
// when the intent is written), and a step id ToolStepID refuses is
// returned as an error.
//
// An open turn stamped above LoopProto, or held by its on_change policy
// for another agent_rev, is yielded before anything is written;
// one stamped otherwise than x.Stamp is adopted first, so no record is written under a stamp that is not the turn's
// current one. Inbox rows come next, one per plan, so each is judged
// against a journal that holds the one before it (J10: a writer drains
// the inbox before it dispatches): answers first, so a known outcome is
// never overwritten by `canceled`; then rows that apply to nothing,
// grants and revocations, and session records (planSessionRow), in row
// order; then a cancel of the open turn,
// before decisions, so a canceled wait is never approved; then
// decisions; then messages, but before decisions while one of them
// interrupts the open turn, for the same reason. With no open turn, a
// queued input starts the next turn before any message row.
func Plan(s State, x Exec, inbox []journal.InboxRow, now time.Time) ([]Action, error) {
	if x.rows == nil {
		x.rows = &rowCache{}
	}
	t := s.open()
	text, err := needsText(&s, x, t, inbox, now)
	if err != nil {
		return nil, err
	}
	if t != nil && (t.Stamp.LoopProto > LoopProto || held(t, x.Stamp, text)) {
		return []Action{{Kind: ActYield}}, nil
	}
	if text {
		// The text may fail and close the calls: an answer that waits is
		// recorded first, as under a cancel.
		if acts := planAnswers(&s, x, t, inbox); acts != nil {
			return acts, nil
		}
	}
	if t != nil && (text || t.Stamp != x.Stamp) {
		a, err := planAdopt(&s, x, t)
		if err != nil {
			return nil, err
		}
		a.Text = text
		return []Action{a}, nil
	}
	acts, err := planInbox(&s, x, t, inbox)
	if err != nil || acts != nil {
		return acts, err
	}
	if acts := planDeferred(&s, x); len(acts) > 0 {
		return acts, nil
	}
	if t == nil {
		if len(s.Queued) > 0 {
			q := s.Queued[0]
			return []Action{{Kind: ActStartTurn, Input: &q, TurnID: q.TurnID}}, nil
		}
		return []Action{{Kind: ActRelease}}, nil
	}
	return planTurn(&s, x, t, now)
}

// needsText reports the open turn t of a program without a prompt that
// goes on: under a worker with one (Exec.Prompt) it is adopted with a
// text of its own first. Not a turn that is canceled, or that a row in
// inbox is about to end, nor one with only its end left to write (its
// answer is recorded, or a guard ends it).
func needsText(s *State, x Exec, t *Turn, inbox []journal.InboxRow, now time.Time) (bool, error) {
	if !x.Prompt || t == nil || t.Prompt != nil || s.Canceled[t.ID] {
		return false, nil
	}
	for i := range inbox {
		if r := &inbox[i]; r.Kind == RowCancel && r.Target == t.ID || r.Kind == RowMessage && x.rows.facts(r).interrupts {
			return false, nil
		}
	}
	acts, err := planTurn(s, x, t, now)
	return len(acts) != 1 || acts[0].Kind != ActEndTurn, err
}

// held reports a turn whose on_change policy holds it for its agent_rev
// while the worker's differs, as it does when the turn has to get a text
// (text, needsText): the worker yields without writing.
// "" and adopt never hold, and an engine or build change alone (same
// agent_rev) is always adopted. A policy this engine does not know holds:
// the safe side.
func held(t *Turn, worker journal.Stamp, text bool) bool {
	return t.OnChange != "" && t.OnChange != journal.OnChangeAdopt && (text || t.Stamp.AgentRev != worker.AgentRev)
}

// planInbox returns the action for the first row by priority (tool
// answers and what goes before one, planAnswers; cancel, decision, steer, message), or nil when no row needs one
// now (messages wait for the turn to close). A steer waits for its turn,
// as a cancel does: for the open turn or a queued one it is
// recorded (a queued turn is shown it when it starts); for a turn whose
// message is still in the inbox it stays there until that message is
// consumed; for a turn that ended other than `canceled` it is a
// follow-up, planned as a message of its own (followUp), unless the
// session is a child session (Exec.Child: a follow-up there is a turn
// whose answer no parent reads) or the steer comes from a reserved-kind
// sender (a follow-up would be a turn under that sender whose answer
// nobody reads);
// for any other turn it is evidence. A message whose turn
// the records already hold (started or queued) is evidence. A message that meets an open turn gets its busy
// policy (planBusy).
func planInbox(s *State, x Exec, t *Turn, inbox []journal.InboxRow) ([]Action, error) {
	if acts := planAnswers(s, x, t, inbox); acts != nil {
		return acts, nil
	}
	var cancel, decision, steer, message *journal.InboxRow
	interrupted := false // a message in the inbox cancels the open turn
	for i := range inbox {
		r := &inbox[i]
		switch {
		case r.Kind == RowToolResult:
		case r.Kind == RowCancel && r.Target == "":
			return []Action{{Kind: ActEvidence, Row: *r}}, nil
		case r.Kind == RowCancel && t != nil && r.Target == t.ID:
			cancel = first(cancel, r)
		case r.Kind == RowCancel:
			return []Action{{Kind: ActNoteCancel, Row: *r}}, nil
		case r.Kind == RowDecision:
			decision = first(decision, r)
		case r.Kind == RowGrant:
			return []Action{planGrantRow(s, *r, x.SignedOnly)}, nil
		case r.Kind == RowRevoke:
			return []Action{planRevokeRow(s, *r)}, nil
		case r.Kind == RowSteer && s.held(x.rows.facts(r).record):
			return []Action{{Kind: ActEvidence, Row: *r}}, nil
		case r.Kind == RowResolve:
			a := planResolve(s, x, *r)
			if a.Resolved == journal.ResolvedNotDone {
				if d, ok := waitingDone(s, x, a.Step, a.Attempt, inbox); ok {
					a = d
				}
			}
			return []Action{a}, nil
		case sessionRow(r.Kind):
			return []Action{planSessionRow(s, t, *r, message != nil)}, nil
		case r.Kind == RowSteer && r.Target != "" && x.rows.waits(inbox, r.Target):
			// Its turn's message is still in the inbox: it waits.
		case r.Kind == RowSteer && r.Target != "" && (t != nil && r.Target == t.ID || s.queued(r.Target)):
			if !x.rows.facts(r).ok {
				return []Action{{Kind: ActEvidence, Row: *r}}, nil
			}
			steer = first(steer, r)
		case r.Kind == RowSteer && r.Target != "" && s.ended(r.Target) && !reservedFrom(*r) && !x.Child, r.Kind == RowMessage:
			message = first(message, r)
			interrupted = interrupted || t != nil && r.Kind == RowMessage && x.rows.facts(r).interrupts
		default:
			return []Action{{Kind: ActEvidence, Row: *r}}, nil
		}
	}
	switch {
	case cancel != nil:
		return planCancel(s, x, t, *cancel)
	case t != nil && t.ID != "" && s.Canceled[t.ID]:
		acts, err := planCancel(s, x, t, journal.InboxRow{}) // canceled before it started
		return abandon(s, t, acts), err
	case decision != nil && !interrupted:
		// Not before a message that cancels the turn: as under a cancel, a
		// call that will not run is never approved.
		return []Action{planDecision(s, x, *decision)}, nil
	case steer != nil:
		return []Action{{Kind: ActSteer, Row: *steer, TurnID: steer.Target}}, nil
	case message == nil:
		return nil, nil
	}
	m := x.rows.facts(message)
	if message.Kind != RowMessage { // a steer as a follow-up
		m.turnID, m.busy, m.ok = decodeMessage(*message)
	}
	turnID, busy := m.turnID, m.busy
	switch {
	case !m.ok:
		return []Action{{Kind: ActEvidence, Row: *message, Note: journal.NoteInput}}, nil
	case s.started(turnID) || s.queued(turnID) || s.Settled[turnID] != 0:
		// The records hold its turn already, or the record that settled
		// it into none (refused, steered), yet its first row is gone (a
		// retry after an export and import, which carries no inbox; a
		// racing process): the row is evidence, with no reason, and its
		// sender's handle settles from that turn or record (J3: one id,
		// one outcome).
		return []Action{{Kind: ActEvidence, Row: *message}}, nil
	case t != nil:
		return planBusy(s, x, t, *message, turnID, busy)
	case len(s.Queued) > 0:
		return nil, nil // queued inputs arrived first
	}
	return []Action{{Kind: ActStartTurn, Row: *message, TurnID: turnID}}, nil
}

// reservedFrom reports a row from a reserved-kind sender (sessionSender):
// a parent session, never a host-verified caller.
func reservedFrom(r journal.InboxRow) bool {
	return ReservedSender(r.From)
}

// FromSession reports a decision, a grant or a resolve row offered by a
// reserved-kind sender: a session the engine speaks for, so anything a
// model's tool could cause (a child answering, a parent steering its
// child): approval is never a model's. Such a row is evidence only
// in every path that reads one (planDecision, and so Inbox.Decided;
// planGrantRow and Inbox.HoldsGrant; planResolve; thread's read of a
// parked turn, which counts no such row as one that changes it): it never approves, denies or edits a call and grants
// nothing. It is kept as a plain inbox note, no reason: no engine path
// offers one, so a reader meets it only as a forgery. A delivered
// child's answer (deliver) is a session's input too: its notice is a
// steer or a turn start under the child's reserved sender, which no
// decision or grant path reads, and its row is a tool answer, never a
// decision or grant row.
func FromSession(r journal.InboxRow) bool {
	return (r.Kind == RowDecision || r.Kind == RowGrant || r.Kind == RowResolve) && reservedFrom(r)
}

func first(cur, r *journal.InboxRow) *journal.InboxRow {
	if cur != nil {
		return cur
	}
	return r
}

// decodeMessage reads a message row's turn id and busy policy and checks
// its input; a row that fails any is evidence and starts nothing (J10). A
// steer row that reaches it is a follow-up (followUp): its own turn,
// under BusyQueue.
func decodeMessage(r journal.InboxRow) (turnID string, busy Busy, ok bool) {
	if _, err := decodeInput(r.Payload); err != nil {
		return "", 0, false
	}
	if r.Kind == RowSteer {
		return followUp(r), BusyQueue, true
	}
	var h messageHead
	if err := decodeHead(r.Head, &h); err != nil {
		return "", 0, false
	}
	busy, ok = parseBusy(h.Busy)
	return h.TurnID, busy, ok
}

// planAnswers is the action for the first tool answer of inbox; nil when
// none waits. Of the answers to one call that wait together, one that says
// it took effect goes first, and between equal ones the first stored (for
// two persons' see planInbox): a tool that says the call failed
// waits for a person's "done" of that attempt, and is then judged as an
// answer after it (planAnswered). Else the model would read a failure and
// could pay again.
func planAnswers(s *State, x Exec, t *Turn, inbox []journal.InboxRow) []Action {
	var done []Action
	for _, r := range inbox {
		if r.Kind != RowToolResult {
			continue
		}
		a := planAnswer(s, t, r)
		if d, ok := doneBefore(s, x, a, inbox); ok {
			if done == nil {
				done = []Action{d}
			}
			continue
		}
		return []Action{a}
	}
	return done
}

// doneBefore is the person's "done" among inbox that goes before a, a
// tool's answer that the attempt did not take effect.
func doneBefore(s *State, x Exec, a Action, inbox []journal.InboxRow) (Action, bool) {
	if a.Kind != ActLateResult || a.Status == journal.ToolOK {
		return Action{}, false
	}
	return waitingDone(s, x, a.Step, a.Attempt, inbox)
}

// waitingDone is the first person's "done" of step's attempt among inbox
// that applies.
func waitingDone(s *State, x Exec, step string, attempt uint32, inbox []journal.InboxRow) (Action, bool) {
	for _, r := range inbox {
		if r.Kind != RowResolve || r.Target != step || r.Attempt != attempt {
			continue
		}
		if d := planResolve(s, x, r); d.Kind == ActResolve && d.Resolved == journal.ResolvedDone {
			return d, true
		}
	}
	return Action{}, false
}

// planAnswer judges a tool_result row (J9, J10). It applies only if From
// is the holder of the attempt it names: for the current attempt with no
// result it is the normal result; over an `unknown` result it is a late
// result that replaces it. An older attempt's answer is stored late and
// never applied. A handed-off `unknown` for the current attempt is no
// answer: applied, it would settle the step before recovery by
// class could run a Safe or Keyed call again. Anything else is evidence;
// on a child step, the holder's row that is evidence is the child's
// answer meeting the step settled (an Async call's receipt), kept under
// NoteChild so the step's child is never created again (planDeferred).
// A child erased or deleted answers with an `error` too (kickParent), so
// a step that awaits it settles once, on that row. Such an answer to an
// Async step whose intent asks delivery is delivered (planDeliver); t is
// the open turn, nil for none.
func planAnswer(s *State, t *Turn, r journal.InboxRow) Action {
	evidence := Action{Kind: ActEvidence, Row: r}
	ts := s.Steps[r.Target]
	if ts == nil || r.From == "" {
		return evidence
	}
	holder := ""
	for _, in := range ts.Intents {
		if in.Attempt == r.Attempt {
			holder = in.Head.Holder
		}
	}
	if holder == "" || r.From != holder {
		return evidence
	}
	if ts.Current().Child != "" {
		evidence.Note = NoteChild
	}
	var h ResultRowHead
	if err := decodeHead(r.Head, &h); err != nil {
		return evidence
	}
	if h.Status == "" {
		h.Status = journal.ToolOK
	}
	a := Action{Kind: ActLateResult, Row: r, Step: r.Target, Attempt: r.Attempt, Status: h.Status, Payload: r.Payload}
	cur := ts.Current().Attempt
	res, settled := ts.Settled()
	if res.Resolved != "" {
		return planAnswered(r, h.Status, res)
	}
	switch {
	case r.Attempt < cur:
		a.Late = true
	case h.Status == journal.ToolUnknown:
		return evidence
	case !settled:
	case res.Status == journal.ToolUnknown && !res.Late:
		a.Late = true
	default:
		return planDeliver(s, t, ts, evidence)
	}
	return a
}

// planDecision judges a decision row against the journal: it applies if
// its target step has an open wait (first deciding decision wins: it
// closed the wait) and it binds the same wait id and commitment (J3),
// names an outcome this engine applies, and was offered before the
// wait's deadline and before its signed not_after, both by the
// row's store-set At. Under a quorum above one only a signed decision
// applies, deny excepted: an unsigned approve, edit, resolve or
// resolve_error there is evidence; an unsigned deny still decides (J14,
// counts). A quorum counts only the approvals still in force at that
// At. An approve asking Always on such a wait is evidence: its grant
// could never apply (ErrAlwaysUnderQuorum). An edit needs a JSON object (the corrected
// arguments, as Decide offers them: EditArgs), a resolve a JSON payload (the
// result), a deny none or its reason as Decide offers it. Under a
// quorum an approval from an approver already counted for the
// wait does not apply; one that leaves the quorum unmet is a Tally, as
// is an edit whose new wait needs more than its editor; deny, resolve and resolve_error decide at
// once. The rev is bound by the signature, which the executor verifies
// against the wait's rev (J14). A head that does not decode, or a
// target that is not a valid step id (no record could name it, Suite
// row 20), is evidence, and so is a decision from a session
// (FromSession).
func planDecision(s *State, x Exec, r journal.InboxRow) Action {
	var rh decisionRow
	if err := decodeHead(r.Head, &rh); err != nil || journal.ValidStepID(r.Target) != nil || FromSession(r) {
		return Action{Kind: ActEvidence, Row: r}
	}
	h := rh.DecisionHead
	a := Action{Kind: ActDecide, Row: r, Step: r.Target, Decision: &h, Always: rh.Always && h.Outcome == OutcomeApprove, By: rh.ApprovedBy}
	ts := s.Steps[r.Target]
	if ts == nil || !ts.Open() {
		a.Refused = RefusedClosed
		return a
	}
	w := ts.Wait
	a.Attempt = w.Attempt
	quorum := w.Head.Approvals()
	who := approverOf(h, &journal.Actor{ID: r.From})
	h.Always = a.Always
	a.Refused = fit(h, r.Payload, w.Head, w.At, who, ts.counted(who, r.At), r.At)
	ok := a.Refused == ""
	switch h.Outcome {
	case OutcomeApprove:
		a.Tally = ts.approvers(r.At)+1 < quorum
	case OutcomeEdit:
		a.Tally = quorum > 1
	}
	a.Apply, a.Tally = ok, ok && a.Tally
	runs := h.Outcome == OutcomeApprove || h.Outcome == OutcomeEdit
	a.Deferred = a.Apply && runs && !a.Tally && !x.Push.fitsDecided(w.Name)
	return a
}

// planTurn plans the open turn's own work: its open tool steps first
// (record answers, dispatch, recover, expire), then the next model step.
// A final answer — a text answer, or an `ok` call to a Tool.Answer tool
// or a met Worker.Stop condition once the step's calls are settled — ends
// the turn unless a steer was recorded after it: the model is asked
// again, so a steer always reaches a model call.
func planTurn(s *State, x Exec, t *Turn, now time.Time) ([]Action, error) {
	var acts, fresh []Action
	var recover []IntentSpec
	running, parked, held := false, false, false
	inflight, barrier := 0, false // calls running in this wake; one of them Sequential
	var late time.Duration        // the most time a Reconcile held back by the push budget needs
	for _, id := range s.Pending() {
		ts := s.Steps[id]
		if s.disputedStep(ts) {
			acts = append(acts, Action{Kind: ActRecordResult, Step: id, Attempt: ts.Current().Attempt, Status: journal.ToolDenied, Payload: deniedPayload(id, disputedText)})
			continue
		}
		if ts.awaitsIntent() {
			// Approved under push when it did not fit: its intent is
			// written once it does, and not past the decision's
			// signed not_after (the earliest of the approvals that met
			// the quorum), which closes the wait as expired.
			w := ts.Wait
			if na := ts.ApprovedNotAfter; !na.IsZero() && now.After(na) {
				acts = append(acts, Action{Kind: ActExpire, Step: id, Attempt: w.Attempt})
				continue
			}
			recover = append(recover, IntentSpec{Step: id, Rev: w.Head.Rev, Approvals: ts.authz(ts.approvedAt), Attempt: w.Attempt,
				Model: w.Model, Call: w.Call, Name: w.Name, Args: w.Args})
			continue
		}
		if ts.Open() {
			if journal.Expired(ts.Wait.At, ts.Wait.Head.DeadlineMs, now) {
				acts = append(acts, Action{Kind: ActExpire, Step: id, Attempt: ts.Wait.Attempt})
			} else {
				parked = true
			}
			continue
		}
		cur := ts.Current()
		if cur.Child != "" {
			// A child step waits for its child's answer, never re-run: a
			// wake finds its child once, then parks on it, until its
			// deadline, when it ends `unknown`.
			lc, found := x.Local[id]
			switch {
			case journal.Expired(cur.At, cur.DeadlineMs, now):
				acts = append(acts, Action{Kind: ActExpire, Step: id, Attempt: cur.Attempt})
			case found && lc.Attempt == cur.Attempt && (lc.Phase == LocalChild || lc.Phase == LocalChildWaits):
				parked = true
			default:
				acts = append(acts, Action{Kind: ActChild, Step: id, Attempt: cur.Attempt})
			}
			continue
		}
		if l, ok := x.Local[id]; ok && l.Attempt == cur.Attempt {
			switch l.Phase {
			case LocalFresh:
				fresh = append(fresh, Action{Kind: ActDispatch, Step: id, Attempt: cur.Attempt})
			case LocalRunning:
				running = true
				inflight++
				barrier = barrier || x.Tools[cur.Name].Sequential
			case LocalDone:
				acts = append(acts, Action{Kind: ActRecordResult, Step: id, Attempt: cur.Attempt, Status: l.Status, Payload: l.Payload, Handled: true})
			}
			continue
		}
		// Found on resume: a call none of whose attempts started — no
		// `started` record names any of its intents — never ran.
		// Whatever its class, it is dispatched again under a
		// new attempt within the deadline it froze, or ends `canceled`
		// once that deadline has passed; its automatic re-runs are
		// bounded as any (MaxAutoRetries), and a call that never started
		// ends `canceled` past them too. A latest attempt that never
		// started after an earlier one that may have (a mark) recovers
		// by its class below: that earlier
		// attempt may have taken effect.
		if ts.neverRan() {
			switch {
			case journal.Expired(cur.At, cur.Head.TTLMs, now):
				acts = append(acts, Action{Kind: ActRecordResult, Step: id, Attempt: cur.Attempt, Status: journal.ToolCanceled, Payload: notStartedPayload})
			case withdrawn(s, x, ts):
				acts = append(acts, Action{Kind: ActRecordResult, Step: id, Attempt: cur.Attempt, Status: journal.ToolDenied, Payload: deniedPayload(id, withdrawnReason(cur.Name))})
			case len(ts.Intents)-1 >= MaxAutoRetries:
				acts = append(acts, Action{Kind: ActRecordResult, Step: id, Attempt: cur.Attempt, Status: journal.ToolCanceled, Payload: neverStartedPayload(len(ts.Intents))})
			default:
				frozen := cur.Head
				sp := IntentSpec{Step: id, Attempt: cur.Attempt + 1, Model: cur.Model, Call: cur.Call, Name: cur.Name,
					Args: cur.Args, Rev: cur.Rev, Frozen: &frozen, Until: cur.At.Add(time.Duration(cur.Head.TTLMs) * time.Millisecond)}
				recover = append(recover, sp)
			}
			continue
		}
		// Found on resume: an intent with no result may have started. The
		// class frozen in the intent decides (J9), never the current tool.
		// One that is not re-run is asked of its tool's Reconcile first,
		// an ask that starts only if the tool's timeout fits the
		// push budget. A "not found" asked once the attempt could no
		// longer land runs the call again, a new attempt under the same
		// key, while the automatic retries last (MaxAutoRetries); asked
		// before, the step waits for that moment (nextWake) and is asked
		// again then.
		m, asked := x.Missing[id]
		asked = asked && m.Attempt == cur.Attempt
		again := rerun(ts)
		if again && len(ts.Intents)-1 >= MaxAutoRetries {
			// Every automatic re-run counts against MaxAutoRetries, not
			// only Reconcile's: a handler that takes the worker
			// down each time it runs ends `unknown`.
			acts = append(acts, Action{Kind: ActRecordResult, Step: id, Attempt: cur.Attempt, Status: journal.ToolUnknown, Payload: rerunsSpentPayload})
			continue
		}
		if !again {
			switch {
			case !x.Tools[cur.Name].Reconcile:
				acts = append(acts, Action{Kind: ActRecordResult, Step: id, Attempt: cur.Attempt, Status: journal.ToolUnknown, Payload: notRerunPayload})
				continue
			case asked && !m.held(cur.Attempt) && len(ts.Intents)-1 >= MaxAutoRetries:
				acts = append(acts, Action{Kind: ActRecordResult, Step: id, Attempt: cur.Attempt, Status: journal.ToolUnknown, Payload: retriesSpentPayload})
				continue
			case asked && !m.held(cur.Attempt): // not found, past landing: run again
			case asked && !now.After(m.Landing):
				held = true
				continue
			case x.Push.fitsDecided(cur.Name):
				acts = append(acts, Action{Kind: ActReconcile, Step: id, Attempt: cur.Attempt})
				continue
			default:
				held = true
				late = max(late, x.Push.batchTime([]IntentSpec{{Name: cur.Name}}))
				continue
			}
		}
		frozen := cur.Head
		recover = append(recover, IntentSpec{Step: id, Attempt: cur.Attempt + 1, Model: cur.Model, Call: cur.Call,
			Name: cur.Name, Args: cur.Args, Rev: cur.Rev, Frozen: &frozen})
	}
	acts = append(acts, gate(s, x, fresh, inflight, barrier)...)
	deferred := len(recover) > 0 && !x.Push.fitsBatch(recover)
	if len(recover) > 0 && !deferred {
		acts = append(acts, Action{Kind: ActAppendIntents, Intents: recover})
	}
	switch {
	case len(acts) > 0:
		return acts, nil
	case running:
		return []Action{{Kind: ActWait}}, nil
	case deferred:
		return []Action{{Kind: ActRelease, Unfit: x.Push.unfit("the recovered calls of model step "+recover[0].Model, recover), Need: x.Push.needs(recover)}}, nil
	case parked, held:
		rel := Action{Kind: ActRelease, Need: late} // hold no worker while parked
		if late > 0 {
			rel.Unfit = fmt.Sprintf("a tool's Reconcile needs %v", late)
		}
		return []Action{rel}, nil
	}
	if n := len(t.Models); n > 0 {
		last := t.Models[n-1]
		calls := len(last.Response.Calls())
		stop := x.Stop.Step != "" && x.Stop.Step == last.Step
		switch {
		case stop && x.Stop.Err != nil:
			return []Action{{Kind: ActEndTurn, Status: EndModelError, Payload: x.Stop.Err, Causes: causeCodes(core.ErrRunPanicked)}}, nil
		case (calls == 0 || answered(s, x, last) || stop && x.Stop.Met) && !t.steeredSince():
			return []Action{{Kind: ActEndTurn}}, nil
		case calls == 0: // steered since: ask again
		case last.Tools == nil:
			in, err := firstIntents(last)
			if err != nil {
				return nil, err
			}
			if last.cut() {
				// A 0.27.0 worker could record such a step and stop
				// before its calls; callModel writes both at once.
				return []Action{{Kind: ActAppendIntents, Intents: in, Settle: cutCalls(in)}}, nil
			}
			run, over := capCalls(s, x, in, now)
			if !x.Push.fitsBatch(run) {
				return []Action{{Kind: ActRelease, Unfit: x.Push.unfit("the tool calls of model step "+last.Step, run), Need: x.Push.needs(run)}}, nil
			}
			return []Action{{Kind: ActAppendIntents, Intents: in, Settle: over}}, nil
		}
	}
	if end, ok := guard(s, x, t); ok {
		return []Action{end}, nil
	}
	if !x.Push.fitsModel() {
		return []Action{{Kind: ActRelease, Unfit: fmt.Sprintf("a model call needs %v", x.Push.Model), Need: x.Push.Model}}, nil
	}
	return []Action{{Kind: ActCallModel}}, nil
}

// guard is the turn's continuation check, judged from its records before
// the model is asked again, in core's loop order (core's guard, then its
// step budget): the retry bound, the usage limit, the loop detector, the
// model-step budget. The first breach ends the turn with core's reason
// token and error text; among tools past the retry bound, the first by
// name, as core names it. Last comes weft's own restart bound
// (EndRestartLimit), which core has no counterpart of: model
// intents since the last model result, less overflow re-asks
// (Turn.Asks), past MaxRestarts.
// It counts what the others never see (calls with no recorded answer),
// so it cannot hide one of core's.
func guard(s *State, x Exec, t *Turn) (Action, bool) {
	if x.MaxModelRetries > 0 {
		n := retries(s, t)
		for _, name := range slices.Sorted(maps.Keys(n)) {
			if n[name] > x.MaxModelRetries {
				return Action{Kind: ActEndTurn, Status: EndModelRetries, Payload: errorPayload(fmt.Errorf("%w: tool %q retried %d times, past MaxModelRetries(%d)",
					core.ErrModelRetriesExceeded, name, n[name], x.MaxModelRetries))}, true
			}
		}
	}
	if l := x.limitOf(t); l.InputTokens > 0 || l.OutputTokens > 0 {
		u := limitUsage(s, t)
		if l.InputTokens > 0 && u.InputTokens > l.InputTokens || l.OutputTokens > 0 && u.OutputTokens > l.OutputTokens {
			return Action{Kind: ActEndTurn, Status: EndUsageLimit, Payload: errorPayload(fmt.Errorf("%w (input %d/%d, output %d/%d)",
				core.ErrUsageLimit, u.InputTokens, l.InputTokens, u.OutputTokens, l.OutputTokens))}, true
		}
	}
	if n := loopStreak(t); x.DetectLoops > 0 && n >= x.DetectLoops {
		return Action{Kind: ActEndTurn, Status: EndLoopDetected, Payload: errorPayload(fmt.Errorf("%w: %d identical steps in a row", core.ErrLoopDetected, n))}, true
	}
	if x.MaxSteps > 0 && len(t.Models) >= x.MaxSteps {
		return Action{Kind: ActEndTurn, Status: EndMaxSteps, Payload: maxStepsPayload}, true
	}
	if x.MaxRestarts > 0 && t.Asks > x.MaxRestarts {
		return Action{Kind: ActEndTurn, Status: EndRestartLimit, Payload: errorPayload(fmt.Errorf("%w: %d model calls in a row left no recorded answer, past MaxRestarts(%d)",
			ErrRestartLimit, t.Asks, x.MaxRestarts))}, true
	}
	return Action{}, false
}

// retries is each tool's count of consecutive RETRY results (Result.Retry)
// over the turn's settled results, as core's loop counts them per run: in
// model-step order, each RETRY result counts one for its tool, then a
// successful result of the tool in the same step resets its count; an
// unsettled call, or any other error, neither counts nor resets.
func retries(s *State, t *Turn) map[string]int {
	n := map[string]int{}
	for _, m := range t.Models {
		var ok []string
		for _, id := range m.Tools {
			ts := s.Steps[id]
			if ts == nil {
				continue
			}
			res, settled := ts.Settled()
			switch {
			case !settled:
			case res.Retry:
				n[ts.Current().Name]++
			case res.Status == journal.ToolOK:
				ok = append(ok, ts.Current().Name)
			}
		}
		for _, name := range ok {
			delete(n, name)
		}
	}
	return n
}

// loopStreak is how many of the turn's last model steps in a row asked
// for the same set of tool calls (names and arguments as recorded, in any
// order; a step with no calls asks for the empty set), as core's loop
// detector counts them.
func loopStreak(t *Turn) int {
	sig := func(m ModelStep) []string {
		var out []string
		for _, c := range m.Response.Calls() {
			out = append(out, c.Name+"\x00"+string(c.Args))
		}
		slices.Sort(out)
		return out
	}
	if len(t.Models) == 0 {
		return 0
	}
	last, n := sig(t.Models[len(t.Models)-1]), 1
	for i := len(t.Models) - 2; i >= 0 && slices.Equal(sig(t.Models[i]), last); i-- {
		n++
	}
	return n
}

// gate returns the dispatches among fresh (calls whose intents this wake
// committed and has not started) that may start now, as core's loop
// starts a step's calls: in the order of their intents (call order
// within one append; a later append's calls after an earlier one's, as
// their frozen deadlines assume, freezeDeadlines), while fewer than
// x.Parallelism calls run (0: no bound), a call to a Sequential tool
// only when no call runs, and nothing while a Sequential call runs.
// inflight is the number of calls running, barrier that one of them is
// Sequential. The first call that cannot start ends the walk, so no later
// call overtakes it; it starts at a later plan, once a running call has
// answered. Some call always starts when none runs, so a wake never
// waits on calls it holds back. A child session is not a call the wake
// runs: its steps are neither gated nor counted.
func gate(s *State, x Exec, fresh []Action, inflight int, barrier bool) []Action {
	var out []Action
	slices.SortStableFunc(fresh, func(a, b Action) int {
		return cmp.Compare(s.Steps[a.Step].Current().Seq, s.Steps[b.Step].Current().Seq)
	})
	for _, a := range fresh {
		seq := x.Tools[s.Steps[a.Step].Current().Name].Sequential
		if barrier || seq && inflight > 0 || x.Parallelism > 0 && inflight >= x.Parallelism {
			break
		}
		out = append(out, a)
		inflight++
		barrier = seq
	}
	return out
}

// answered reports a model step whose calls were written and one of
// them, to a Tool.Answer tool, is settled `ok`: the turn's answer. It is
// asked once every open step is settled, so the step's other calls have
// their results too.
func answered(s *State, x Exec, m ModelStep) bool {
	for _, id := range m.Tools {
		ts := s.Steps[id]
		if ts == nil || !x.Tools[ts.Current().Name].Answer {
			continue
		}
		if r, ok := ts.Settled(); ok && r.Status == journal.ToolOK && r.Resolved == "" { // a person's words are not the tool's answer
			return true
		}
	}
	return false
}

// capCalls applies the session's grants and the count caps of J16 to a
// model step's first records, in call order. A call past
// MaxParallelCalls is not run, nor is one whose arguments its tool
// refuses before anything judges them (ToolShape.Refuse). Otherwise a call is matched against the
// session's grants first (grantCall), so the caps count what the call
// will open: a deny grant refuses a call to any tool, and opens nothing (one whose
// arguments are no JSON the tool can decode reads that error instead, and
// spends no use);
// an allow grant decides only a call to a tool that needs approval and
// permits it as the worker has it now (ToolShape.standing), and
// opens an intent; such a call no grant decides opens a wait. A call a Park rule parks
// (Exec.Parks) opens a wait too. Under a quorum above one an
// approval grant does not match: it is unsigned and cannot count toward
// the quorum (J14), so the call parks for signed approvers; a refusal
// still decides. A call whose wait would leave more than MaxOpenWaits
// open waits in the session, whose intent would leave more than
// MaxOpenIntents open intents, or, a child call, more than
// MaxOpenChildren child steps with no result, is not run, and spends no
// grant use. It
// returns the calls that may run and one result per call that does not:
// a `denied` one for a grant's refusal, an `error` naming the cap
// otherwise, so the model sees why and the store never refuses the
// batch.
func capCalls(s *State, x Exec, in []IntentSpec, now time.Time) (run []IntentSpec, over []Action) {
	waits, intents, children := 0, 0, 0
	for _, ts := range s.Steps {
		switch {
		case ts.Open():
			waits++
		case ts.awaitsChild():
			children++
		case len(ts.Intents) > 0:
			if _, ok := ts.Settled(); !ok {
				intents++
			}
		}
	}
	pending := map[string]int{} // grant uses spent in this step, by grant id
	for i := range in {
		sp := &in[i]
		c, n := journal.CapParallelCalls, int64(i+1)
		var g *GrantState
		if n <= c.Limit() {
			shape := x.Tools[sp.Name]
			if shape.Refuse != nil {
				if err := shape.Refuse(sp.Args); err != nil {
					sp.Cut = true // its intent only carries the refusal: no approval, no child
					over = append(over, Action{Kind: ActRecordResult, Step: sp.Step, Attempt: sp.Attempt, Status: journal.ToolError, Payload: errorPayload(err)})
					continue
				}
			}
			g = sessionGrant(s, shape, sp.Name, sp.Args, now, pending)
			if g != nil && !g.Grant.Deny && !shape.standing() {
				// An allow grant decides only a call that would ask one
				// person, of a tool that permits it: the call runs, or
				// parks, as without it. Unsigned, it cannot count toward
				// a quorum (J14).
				g = nil
			}
			var allowed []uint64
			if g != nil && !g.Grant.Deny {
				allowed = []uint64{g.Seq}
			}
			if s.disputedCall(sp.Name, sp.Args, sp.Model, allowed) {
				sp.Cut = true
				over = append(over, Action{Kind: ActRecordResult, Step: sp.Step, Attempt: sp.Attempt, Status: journal.ToolDenied, Payload: deniedPayload(sp.Step, disputedText)})
				continue
			}
			switch {
			case g != nil && g.Grant.Deny && shape.unreadable(sp.Args) != nil:
				sp.Cut = true
				over = append(over, Action{Kind: ActRecordResult, Step: sp.Step, Attempt: sp.Attempt, Status: journal.ToolError, Payload: errorPayload(shape.unreadable(sp.Args))})
				continue
			case g != nil && g.Grant.Deny:
				pending[g.ID]++
				sp.Approvals = []uint64{g.Seq}
				over = append(over, Action{Kind: ActRecordResult, Step: sp.Step, Attempt: sp.Attempt, Status: journal.ToolDenied,
					Payload: deniedPayload(sp.Step, grantDenyReason(g.Grant))})
				continue
			case shape.Approval && g == nil, !shape.Approval && x.Parks[sp.Name] != "":
				waits++
				c, n = journal.CapOpenWaits, int64(waits)
			case shape.Approval && shape.Rule:
				// An allow grant decides it only once its rule asked for a
				// person; a rule that fails leaves it waiting: it counts
				// as both, and must fit both caps.
				waits++
				intents++
				c, n = journal.CapOpenWaits, int64(waits)
				if journal.CapOpenIntents.Check(int64(intents)) != nil {
					c, n = journal.CapOpenIntents, int64(intents)
				}
			case shape.Child:
				children++
				c, n = journal.CapOpenChildren, int64(children)
			default:
				intents++
				c, n = journal.CapOpenIntents, int64(intents)
			}
		}
		if c.Check(n) == nil {
			grantCall(sp, g, pending)
			run = append(run, *sp)
			continue
		}
		over = append(over, Action{Kind: ActRecordResult, Step: sp.Step, Attempt: sp.Attempt, Status: journal.ToolError,
			Payload: errorPayload(fmt.Errorf("call %d of this step is over the %d %s cap; it was not run", i+1, c.Limit(), c))})
	}
	return run, over
}

// cut reports a model step the output-token limit ended while it wrote
// tool calls. None of them runs: an intact-looking call may be the first
// of several the model never finished (core's rule 11).
func (m ModelStep) cut() bool {
	return m.Response.StopReason == core.StopMaxTokens && len(m.Response.Calls()) > 0
}

// cutCalls marks in, the first records of a cut step's calls, Cut and
// returns the result of each, in the text core's loop answers such a call
// with. The step, these intents and these results are written in one
// append (callModel), so no reader, a 0.27.0 worker included, ever finds
// a call of the step without its result, which it would run.
func cutCalls(in []IntentSpec) []Action {
	out := make([]Action, len(in))
	for i := range in {
		in[i].Cut = true
		out[i] = Action{Kind: ActRecordResult, Step: in[i].Step, Attempt: in[i].Attempt, Status: journal.ToolError,
			Payload: errorPayload(fmt.Errorf("tool call %s was not executed: the response hit the output token limit", in[i].Name))}
	}
	return out
}

// rerun reports whether a step found on resume runs again under a new
// attempt: Safe and Keyed, each while MaxAutoRetries lasts (planTurn).
// Never, a missing class and any class this engine does not know end
// `unknown`. A Keyed key never expires.
func rerun(ts *ToolStep) bool {
	switch ts.Current().Head.Class {
	case journal.ClassSafe, journal.ClassKeyed:
		return true
	}
	return false
}

// planCancel applies the push rule: answers this wake
// holds are recorded and running tools finish first; then one ActCancel
// settles every open step. Open waits and intents not yet dispatched in
// this wake end `canceled` (a re-run not yet dispatched only when no
// earlier attempt may have started, ranBefore); a child step ends `unknown`, or `canceled`
// when the executor finds its child was never created (cancelChildren);
// an intent found on resume ends `canceled` if it never started
// (neverRan) or is Safe (no effect), and `unknown` otherwise: under a
// cancel no call is run again, a Keyed one included.
// Calls of the last model step that have no record yet were never
// dispatched: the cancel writes their first records and ends them
// `canceled`, so every call in the transcript has a result (J9). That
// batch fits the segment: the answer was recorded only with room for it
// (journal.CloseRecords).
func planCancel(s *State, x Exec, t *Turn, r journal.InboxRow) ([]Action, error) {
	var acts, settle []Action
	running := false
	for _, id := range s.Pending() {
		ts := s.Steps[id]
		cur := ts.Current()
		l, local := x.Local[id]
		local = local && l.Attempt == cur.Attempt
		switch {
		case local && l.Phase == LocalDone:
			acts = append(acts, Action{Kind: ActRecordResult, Step: id, Attempt: cur.Attempt, Status: l.Status, Payload: l.Payload, Handled: true})
		case local && l.Phase == LocalRunning:
			running = true
		case cur.Child != "" && !ts.Open() && !ts.awaitsIntent():
			// A child step is `unknown` while its child may run; the
			// executor asks the store for a child not found in this
			// wake, and one that does not exist ends `canceled`
			// (cancelChildren).
			settle = append(settle, Action{Kind: ActRecordResult, Step: id, Attempt: cur.Attempt, Status: journal.ToolUnknown, Payload: childCancelPayload})
		case ts.Open(), ts.awaitsIntent(), local && l.Phase == LocalFresh && !ts.ranBefore(), cur.Head.Class == journal.ClassSafe, !local && ts.neverRan():
			settle = append(settle, Action{Kind: ActRecordResult, Step: id, Attempt: cur.Attempt, Status: journal.ToolCanceled, Payload: canceledPayload})
		default:
			settle = append(settle, Action{Kind: ActRecordResult, Step: id, Attempt: cur.Attempt, Status: journal.ToolUnknown, Payload: notRerunPayload})
		}
	}
	if running {
		acts = append(acts, Action{Kind: ActWait})
	}
	if len(acts) > 0 {
		return acts, nil
	}
	var fresh []IntentSpec
	if n := len(t.Models); n > 0 && t.Models[n-1].Tools == nil {
		in, err := firstIntents(t.Models[n-1])
		if err != nil {
			return nil, err
		}
		fresh = in
		for _, sp := range in {
			settle = append(settle, Action{Kind: ActRecordResult, Step: sp.Step, Attempt: sp.Attempt, Status: journal.ToolCanceled, Payload: canceledPayload})
		}
	}
	return []Action{{Kind: ActCancel, Row: r, Intents: fresh, Settle: settle}}, nil
}

// firstIntents builds the intent batch for a model step's calls. A call id
// repeated inside the response gets its ordinal (J2). An empty call id is
// named by its position, through the same ordinal, so the call still gets
// an intent: model output is never rejected. A step id ToolStepID refuses
// is an error naming the model step and the call.
func firstIntents(m ModelStep) ([]IntentSpec, error) {
	seen := map[string]int{}
	calls := m.Response.Calls()
	out := make([]IntentSpec, 0, len(calls))
	for i, c := range calls {
		cid := c.ID
		if cid == "" {
			cid = "_" + strconv.Itoa(i+1)
		}
		seen[cid]++
		id, err := journal.ToolStepID(m.Step, cid, seen[cid])
		if err != nil {
			return nil, fmt.Errorf("model step %q call %d: %w", m.Step, i+1, err)
		}
		out = append(out, IntentSpec{Step: id, Attempt: 1, Model: m.Step, Call: c.ID, Name: c.Name, Args: c.Args})
	}
	return out, nil
}

package engine

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
	"go.opentelemetry.io/otel/trace"
)

// The write actions of a wake. Each builds its records, consumes the rows
// Plan named in the same append (J10), and updates the wake's own
// knowledge (Exec.Local) only once the append committed.

// record builds a writer-side record with its commit over payload.
func (x *wake) record(id, kind, phase, step string, attempt uint32, critical bool, head any, payload []byte) (journal.Record, error) {
	h, err := journal.CanonicalHead(head)
	if err != nil {
		return journal.Record{}, err
	}
	cm, err := journal.Commit(x.salt, payload)
	if err != nil {
		return journal.Record{}, err
	}
	r := journal.Record{ID: id, Kind: kind, V: recordV, Step: step, Phase: phase, Attempt: attempt, Commit: cm, Head: h,
		Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(payload)), Inline: payload}}
	if critical {
		r.Flags = journal.FlagCritical
	}
	return r, nil
}

// randomRecord builds a record under a random id: turn records, notes,
// decisions, cancels, and results after an attempt's first (W8).
func (x *wake) randomRecord(kind, phase, step string, attempt uint32, critical bool, head any, payload []byte) (journal.Record, error) {
	id, err := journal.NewRecordID(x.w.Rand)
	if err != nil {
		return journal.Record{}, err
	}
	return x.record(id, kind, phase, step, attempt, critical, head, payload)
}

func inputID(row journal.InboxRow) string { return strconv.FormatUint(row.Seq, 10) }

// rowActor is the actor of the records a Send, steer or cancel row
// becomes: its sender, the write's Actor (a session the engine speaks
// for is its reserved id, ReservedSenderPrefix and the session id); nil
// for a row with none. The host verified the sender; weft authenticates
// nothing: only a signed decision is.
func rowActor(row journal.InboxRow) *journal.Actor {
	if row.From == "" {
		return nil
	}
	return actorOf(row.From, "")
}

// messageTurnID is the turn id a message row's head names (minted at
// ingress); "" for any other row and for a head that names none.
func messageTurnID(row journal.InboxRow) string {
	var h messageHead
	if row.Kind != RowMessage || decodeHead(row.Head, &h) != nil {
		return ""
	}
	return h.TurnID
}

// consumeMessage consumes a message row into a turn record of phase start
// or queued (critical: it is user input). Both carry the ingress turn id
// and the row's input id; a start carries the worker's stamp (J13). Plan
// checked that the row decodes. Either fits: the row held room for its
// queued record and its turn's start and close (journal.OfferRoom).
func (x *wake) consumeMessage(row journal.InboxRow, turnID, phase string) error {
	if x.w.hit(Boundary{Kind: BInboxRead}) {
		return ErrKilled
	}
	q := Queued{TurnID: turnID, InputID: inputID(row), Input: row.Payload, Actor: rowActor(row)}
	var recs []journal.Record
	var err error
	if phase == journal.PhaseStart {
		recs, err = x.startRecords(q, x.st.Leaf)
	} else {
		recs = make([]journal.Record, 1)
		recs[0], err = x.randomRecord(journal.KindTurn, phase, "", 0, true, journal.TurnStartHead{TurnID: turnID, InputID: q.InputID}, q.Input)
		recs[0].Actor = q.Actor
	}
	if err != nil {
		return err
	}
	return x.append(journal.Batch{Records: recs, Consume: []uint64{row.Seq}}, "")
}

// startQueued starts a turn from a queued input, under the worker's
// stamp. Its input_id names the queued record's, so the fold drops it
// from the queue: a queued input starts at most one turn. No row is
// consumed. It fits: the reserve held journal.TurnRecords for it
// (queuedRoom), the start and the close it now holds.
func (x *wake) startQueued(q Queued) error {
	recs, err := x.startRecords(q, x.st.Leaf)
	if err != nil {
		return err
	}
	return x.append(journal.Batch{Records: recs}, "")
}

// startRecord is the turn start of q with payload, its actor q's sender,
// under the worker's stamp for ref, the prompt the turn runs under (nil:
// none). Only startRecords writes one.
func (x *wake) startRecord(q Queued, ref *journal.PromptRef, payload []byte) (journal.Record, error) {
	head := journal.TurnStartHead{TurnID: q.TurnID, InputID: q.InputID, Stamp: x.stamp(ref), Prompt: ref}
	r, err := x.randomRecord(journal.KindTurn, journal.PhaseStart, "", 0, true, head, payload)
	r.Actor = q.Actor
	return r, err
}

// noteActor is the actor of the note a command row that applies to
// nothing becomes: the write's sender (rowActor), under the approval
// class a grant, revocation or decision row offered before weft 0.27
// names, as the record it would have become names it. A row that is no
// command (a tool answer, a kind this build does not know) gives none.
func noteActor(row journal.InboxRow) *journal.Actor {
	switch row.Kind {
	case RowMessage, RowSteer, RowCancel, RowBranch, RowLabel, RowInfo, RowCustom, RowCustomMessage, RowPin, RowCompaction, RowResolve:
		return rowActor(row)
	case RowGrant, RowRevoke, RowDecision:
		if row.From == "" {
			return nil
		}
		var h classHead
		if decodeHead(row.Head, &h) != nil {
			h = classHead{}
		}
		return actorOf(row.From, h.ApprovedBy)
	}
	return nil
}

// evidence consumes a row that applies to nothing into a non-critical
// inbox note (J10: stored, never applied), with reason (a message row's:
// journal.NoteHead). The note of a command row carries the write's
// sender (noteActor); a note of any other row carries no actor. A note
// with a reason names the turn id minted for
// a message row (journal.NoteHead.MessageTurnID). The note names the row's
// target as its step, with the row's attempt, only when the target is a
// valid step id: a turn id or junk would make the record invalid, and an
// unusable row never makes the writer fail.
func (x *wake) evidence(row journal.InboxRow, reason string) error {
	if x.w.hit(Boundary{Kind: BInboxRead}) {
		return ErrKilled
	}
	step, attempt := row.Target, row.Attempt
	if journal.ValidStepID(step) != nil {
		step, attempt = "", 0
	}
	h := journal.NoteHead{InputID: inputID(row), Reason: reason}
	if reason != "" {
		h.MessageTurnID = messageTurnID(row)
	}
	if childNote(reason) {
		h.ChildUsage = childReport(row)
	}
	r, err := x.randomRecord(journal.KindInbox, journal.PhaseNote, step, attempt, false, h, row.Payload)
	if err != nil {
		return err
	}
	r.Actor = noteActor(row) // what the write became: a refused message, grant, label, …
	if childNote(reason) {
		x.noteChild(row)
	}
	return x.append(journal.Batch{Records: []journal.Record{r}, Consume: []uint64{row.Seq}}, step)
}

// callModel asks the model under a fresh step id, once the lease is kept,
// and appends its answer with the provider stamp and the hashes of what
// the model was shown (J13). Before the call it appends the step's
// model intent (modelIntent), so a call that leaves no answer is on the
// records: a re-ask after a crash gets another step id and is a restart
// (Worker.MaxRestarts).
//
// An answer is recorded only if everything it leads to can be appended
// (J16), so no later wake fails on it: the result and its calls' first
// records (as appendIntents writes them, an `error` result beside each
// call over a count cap) each within the record caps, and the result plus
// the turn's close within the segment's room. Otherwise the turn ends
// EndModelError with the reason and the answer is not recorded; asking
// again would fail the same way. The answer of a cut step (ModelStep.cut)
// is appended with its calls' intents and "not executed" results, in one
// batch (cutCalls). An answer whose append the store
// refuses for room (errRoomRace) is judged once more after the inbox is
// read again; refused a second time, the turn ends EndModelError and the
// model is not asked again. A step is not asked for at all when the
// segment has no room for its intent, a result and a close (journal.CloseRecords). A step
// that fails with core.ErrContextOverflow is asked again once, after
// a compaction (reRun). Before a step that is not such a re-ask, the
// compaction trigger runs (autoCompact), after the step's intent: a wake
// cut off in the summary call counts as a restart, and the step whose
// asks were cut off twice in a row is asked with no compaction, so a host
// that ends each invocation too early pays for two summaries at most and
// goes on. A stop stored while a compaction ran is applied before the
// call (stopCompacted).
func (x *wake) callModel() error { return x.ask(nil) }

// ask is callModel; overflow is the core.ErrContextOverflow failure of
// the ask before this one (nil: this is the first), joined into the turn
// end's cause if this one fails too.
func (x *wake) ask(overflow error) error {
	if room, need := x.growRoom(), journal.StepRecords(); room < need {
		return x.failTurn(fmt.Errorf(
			"the session has room for %d more records, under the %d a model step needs (the %d-record %s cap); the model was not asked",
			room, need, journal.CapSegmentRecords.Limit(), journal.CapSegmentRecords))
	}
	step, err := journal.NewModelStepID(x.w.Rand)
	if err != nil {
		return err
	}
	cut := x.st.open().Asks // asks of this step that left no answer
	if err := x.modelIntent(step); err != nil {
		return err
	}
	if overflow == nil && cut <= 1 {
		if err := x.autoCompact(); err != nil {
			return err
		}
		if x.stopCompacted() {
			return nil // the next plan reads the inbox again and applies the stop
		}
	}
	req := x.w.request(step, Transcript(x.st))
	t := x.st.open()
	if t.Prompt != nil {
		req.System, req.Prompt, req.InstructionsID = t.System, t.Prompt, SystemID(t.Prompt.Version, t.ID, nil)
	}
	if x.w.hit(Boundary{Kind: BModelBefore, Step: step}) {
		return ErrKilled
	}
	if err := x.lease.keep(); err != nil {
		return err
	}
	var end func()
	req.Live, end = x.live(step)
	req.Index = len(x.st.Turn().Models)
	resp, err := func() (Response, error) {
		defer end()
		return x.respond(req)
	}()
	if errors.Is(err, errModelTimeout) {
		return x.failTurn(fmt.Errorf("the model did not answer within %v", x.w.ModelTimeout))
	}
	if errors.Is(err, errModelStopped) {
		return nil // the next plan reads the inbox again and applies the row that ends the turn
	}
	var me modelError
	switch {
	case errors.As(err, &me) && overflow != nil:
		return x.failTurn(errors.Join(modelCause(overflow), modelCause(me.err)))
	case errors.As(err, &me) && errors.Is(me.err, core.ErrContextOverflow) && x.w.Compact != nil && !x.w.Compact.NoOverflowReRun:
		return x.reRun(me.err)
	case errors.As(err, &me):
		return x.failTurn(modelCause(me.err))
	}
	if err != nil {
		return err
	}
	if resp.Span.IsValid() {
		if x.spans == nil {
			x.spans = map[string]trace.SpanContext{}
		}
		x.spans[step] = resp.Span
	}
	if x.w.hit(Boundary{Kind: BModelAfter, Step: step}) {
		return ErrKilled
	}
	resp.Message = storableArgs(resp.Message)
	payload, err := journal.Marshal(resp)
	if err != nil {
		return err
	}
	if journal.CapInlineBytes.Check(int64(len(payload))) != nil {
		return x.endTurn(EndModelError, overCapPayload("the model", len(payload)))
	}
	id, err := journal.StepRecordID(step, journal.PhaseResult, 0, 1)
	if err != nil {
		return err
	}
	hs := reqHashes(req)
	if t.Prompt != nil {
		hs.Sys = x.w.systemID(t) // never a hash of the text, which holds the run's values
	} else if resp.SystemHash != "" {
		hs.Sys = resp.SystemHash
	}
	head := journal.ModelResultHead{Provider: resp.Provider.Provider, API: resp.Provider.API, Model: resp.Provider.Model, Usage: headUsage(resp.Usage), Req: &hs}
	r, err := x.record(id, journal.KindModel, journal.PhaseResult, step, 1, true, head, payload)
	if err != nil {
		return err
	}
	m := ModelStep{Step: step, Response: resp}
	if !m.cut() {
		x.exec.Parks = x.readParks(resp.Calls())
	}
	if err := x.readInbox(); err != nil { // rows that landed while the model ran hold room
		return err
	}
	for try := 0; ; try++ {
		calls, why, err := x.usable(m, r)
		if err != nil {
			return err
		}
		if why != nil {
			return x.failTurn(fmt.Errorf("the model's answer was not recorded: %w", why))
		}
		recs := []journal.Record{r}
		if m.cut() {
			recs = append(recs, calls...)
		}
		err = x.append(journal.Batch{Records: recs}, step)
		if !errors.Is(err, errRoomRace) {
			return err
		}
		if try > 0 {
			// Refused again after it was judged to fit: the turn ends
			// rather than ask, and pay for, the model again.
			return x.failTurn(fmt.Errorf("the model's answer was not recorded: rows offered while it was recorded took its room: %w", err))
		}
		// A row landed after the read above and took the room: judge the
		// paid answer once more with it counted (errRoomRace).
		if err := x.readInbox(); err != nil {
			return err
		}
	}
}

// storableArgs is an answer with the arguments of its calls as the
// journal can hold them. This is the one place a model's arguments enter
// the records: every intent, wait and transcript copies them from here.
// Empty ones are the empty object, as core decodes them. Ones that are
// not JSON (cut short, badly quoted) are kept as a JSON string of what
// the model wrote: the call's decode refuses a string as it refuses the
// text itself, and the model reads INVALID_INPUT and repairs its call.
func storableArgs(msg core.Message) core.Message {
	parts := slices.Clone(msg.Content)
	for i, p := range parts {
		c, ok := p.(core.ToolCallPart)
		if !ok || json.Valid(c.Args) {
			continue
		}
		if len(bytes.TrimSpace(c.Args)) == 0 {
			c.Args = json.RawMessage(`{}`)
		} else {
			c.Args, _ = journal.Marshal(string(c.Args)) // a string always marshals
		}
		parts[i] = c
	}
	msg.Content = parts
	return msg
}

// modelIntent appends the model intent of step: a
// non-critical `model` intent, attempt 1, under the step's deterministic
// record id, with an empty head and payload. A reader that predates it
// skips it (J8); this one counts it toward the turn's restarts
// (Turn.Asks, Worker.MaxRestarts) until the step's model result lands.
func (x *wake) modelIntent(step string) error {
	id, err := journal.StepRecordID(step, journal.PhaseIntent, 0, 1)
	if err != nil {
		return err
	}
	r, err := x.record(id, journal.KindModel, journal.PhaseIntent, step, 1, false, struct{}{}, modelIntentPayload)
	if err != nil {
		return err
	}
	return x.append(journal.Batch{Records: []journal.Record{r}}, step)
}

// modelIntentPayload is a model intent's payload: none, as an empty object.
var modelIntentPayload = []byte(`{}`)

// reRun shrinks the context after the overflow cause with a compaction
// (reason overflow, no window check: the provider just proved the
// request exceeded it) and asks the model again. A failed compaction
// ends the turn EndModelError with both causes; the wake's own errors
// end the wake. Under push, what no longer fits the time left is the next
// invocation's: the model call after the compaction, or the compaction
// itself, when the time left cut it short of its ModelTimeout. That one
// asks the step again, which counts as a restart. A stop stored while the
// compaction ran comes before all of that (stopCompacted).
func (x *wake) reRun(cause error) error {
	by, ok := x.compactTime(0)
	if !ok {
		return nil
	}
	short := x.exec.Push != nil && x.remaining() < x.w.ModelTimeout
	err := x.compactNow(journal.CompactOverflow, true, by)
	var f compactFailure
	if (err == nil || errors.As(err, &f)) && x.stopCompacted() {
		return nil // the next plan reads the inbox again and applies the stop
	}
	switch {
	case short && errors.Is(err, errCompactLate):
		return nil
	case errors.As(err, &f):
		return x.failTurn(errors.Join(modelCause(cause), f.err))
	case err != nil:
		return err
	}
	if p := x.exec.Push; p != nil {
		if p.Remaining = x.remaining(); !p.fitsModel() {
			return nil // the compaction is recorded: the next invocation asks
		}
	}
	return x.ask(cause)
}

// remaining is the time left in a push invocation (Worker.Budget).
func (x *wake) remaining() time.Duration { return x.w.Budget - x.lease.elapsed(x.start) }

// headUsage is a result head's usage (a model step's, a summary's, a
// call's child runs'), the plain numbers that survive erasure of the
// payload; nil when none was reported.
func headUsage(u core.Usage) *journal.Usage {
	if u == (core.Usage{}) {
		return nil
	}
	return &journal.Usage{InputTokens: u.InputTokens, OutputTokens: u.OutputTokens, CacheReadTokens: u.CachedInputTokens,
		CacheWriteTokens: u.CacheWriteTokens, ReasoningTokens: u.ReasoningTokens}
}

// chainRoom is the room an answer holds for each call it has not written
// yet beyond journal.CloseRecords, which counts a first record and a
// result per call, whatever the worker, so the reserve is the same under
// any worker (reserveOf). The reserve is stored (format 8, ADR 0034), so
// the value is fixed: 4. The decision chain (chainRecords) writes at most
// three first records for a call, the wait, a decision over it and the
// intent it approves (a refusal's `denied` result is the result
// CloseRecords counts; a rule's silence leaves one evidence record in
// place of the two): two beyond the first, which it covers.
func chainRoom() int64 { return 4 }

// room is the records the session's segment still takes (J16: the head
// seq plus a batch is capped by the segment_records cap, whose limit is
// MaxSegmentRecords).
func (x *wake) room() int64 { return journal.CapSegmentRecords.Limit() - int64(x.after) }

// queuedRoom is the room the queued inputs hold: journal.TurnRecords
// each, so the turn each starts can start and close. The store held more
// for each message row while it waited in the inbox (journal.OfferRoom:
// its queued record too); queuing it moves the hold into the reserve.
func (x *wake) queuedRoom() int64 { return queuedRoom(&x.st) }

func queuedRoom(s *State) int64 { return int64(len(s.Queued)) * journal.TurnRecords() }

// held is the room the inbox rows as last read hold
// (journal.OfferRoom), as the store counts it: room no append of the
// writer's may take (journal.CheckBatchRoom). A row consumed since the
// read still counts: the safe side.
func (x *wake) held() int64 {
	var n int64
	for _, r := range x.inbox {
		n += journal.OfferRoom(r.Kind)
	}
	return n
}

// reserve is the records the session holds beyond its head for what its
// journal started (journal.Batch.Reserve): reserveOf the wake's state,
// under the worker's decision chain.
func (x *wake) reserve() int64 { return reserveOf(&x.st) }

// free is the room the segment has left for the open turn to grow by: its
// room less the reserve, the inbox rows' hold and the record kept for a
// cancel (journal.CancelRoom). A batch that grows the reserve and the
// head together by more than free is refused by the store
// (journal.CheckBatchRoom).
func (x *wake) free() int64 { return x.room() - x.reserve() - x.held() - journal.CancelRoom }

// growRoom is the room the open turn may grow into with a model step, a
// compaction or an answer, once its calls are settled: the segment's room
// less queuedRoom, the inbox rows' hold and the record kept for a cancel
// (journal.CancelRoom). The turn's own close (journal.CloseRecords) is
// in it, and in what each of those steps needs. What closes a turn (a
// cancel, a call's result, the end) needs no room: the reserve holds it.
func (x *wake) growRoom() int64 {
	return x.room() - x.queuedRoom() - x.held() - journal.CancelRoom
}

// openTurnOf is the id of s's open turn, "" for none
// (journal.Batch.OpenTurn): a cancel naming it closes the turn in the
// room the store keeps for a cancel (journal.CancelRoom).
func openTurnOf(s *State) string {
	if t := s.open(); t != nil {
		return t.ID
	}
	return ""
}

// reserveOf is the records state s holds beyond its head for what its
// journal started and has not finished (journal.Batch.Reserve):
// journal.TurnRecords for each queued input, and the most records
// closing the open turn takes from where it stands, whatever row comes:
// a cancel record and the end (journal.CloseRecords(0)); the result of a
// model intent with none yet (Turn.Asks); for each call of its last model
// step with no record yet, its first record, a started mark and a result
// (journal.CloseRecords, journal.StartRecords) and what the decision
// chain may add (chainRoom); and for each pending step what
// settling it takes (stepRoom). Each record that closes the turn spends
// it; a row's consumption adds to it no more than the row's
// journal.OfferRoom held; anything else that grows it is judged against
// the room left first (free, growRoom).
func reserveOf(s *State) int64 {
	n := queuedRoom(s)
	t := s.open()
	if t == nil {
		return n
	}
	n += journal.CloseRecords(0)
	if t.Asks > 0 {
		n++
	}
	for _, id := range s.Pending() {
		n += stepRoom(s.Steps[id])
	}
	if k := len(t.Models); k > 0 && t.Models[k-1].Tools == nil {
		calls := len(t.Models[k-1].Response.Calls())
		n += journal.CloseRecords(calls) - journal.CloseRecords(0) + journal.StartRecords(calls) + int64(calls)*chainRoom()
	}
	return n
}

// stepRoom is the most records settling pending step ts takes: an
// approval with no intent yet, its intent, a started mark and a result;
// an open wait, a decision and a result (an expiry writes both); a tool
// intent with no started mark (notStarted), the mark and a result; any
// other (a child intent, a fork's copy, an intent with its mark), a
// result.
func stepRoom(ts *ToolStep) int64 {
	switch {
	case ts.awaitsIntent():
		return 3
	case ts.Open(), notStarted(ts.Current()):
		return 2
	}
	return 1
}

// usable checks a model step's answer before it is recorded (callModel)
// and returns why it is not usable, or nil: its result record r and its
// calls' first records, built as appendIntents builds them, each pass the
// record caps (Validate; a record that does cannot break the envelope
// cap, four times the head cap), and the result plus journal.CloseRecords,
// journal.StartRecords and chainRoom for its calls fits the room the
// turn may grow into (growRoom). A call id no step id can carry is not
// usable either. err is a failure to build the records that is not the
// answer's (the worker's configuration, the random source). recs are the
// built records: those of a cut step (cutCalls), its results among them,
// are appended with the answer; any other step's are dropped, and built
// again when they are appended (appendIntents).
func (x *wake) usable(m ModelStep, r journal.Record) (recs []journal.Record, why, err error) {
	if err := r.Validate(); err != nil {
		return nil, err, nil
	}
	in, err := firstIntents(m)
	if err != nil {
		return nil, err, nil
	}
	var over []Action
	if m.cut() {
		over = cutCalls(in)
	} else {
		_, over = capCalls(&x.st, x.exec, in, x.lease.now)
	}
	recs, _, err = x.settleRecords(in, over, false)
	if err != nil {
		return nil, nil, err
	}
	for _, rec := range recs {
		if err := rec.Validate(); err != nil {
			return nil, err, nil
		}
	}
	need := 1 + journal.CloseRecords(len(in)) + journal.StartRecords(len(in)) + int64(len(in))*chainRoom()
	if err := journal.CapSegmentRecords.Check(int64(x.after) + x.queuedRoom() + x.held() + journal.CancelRoom + need); err != nil {
		return nil, fmt.Errorf("%d calls need %d records with the turn's close, the session has room for %d: %w", len(in), need, x.growRoom(), err), nil
	}
	return recs, nil, nil
}

// errModelStopped is respond's error when a row offered during the call
// ends the open turn (endsOpenTurn): the call was canceled.
var errModelStopped = errors.New("model call stopped: the turn is canceled")

// endsOpenTurn reads the inbox and reports whether a row in it ends the
// open turn once applied: a cancel of it, or a message that interrupts
// it (Interrupts).
func (x *wake) endsOpenTurn() (bool, error) {
	t := x.st.open()
	if t == nil {
		return false, nil
	}
	rows, err := x.w.Store.Inbox(x.ctx, x.k, 0)
	if err != nil {
		return false, x.lease.fenced(err)
	}
	for _, r := range rows {
		if r.Kind == RowCancel && r.Target == t.ID || Interrupts(r) {
			return true, nil
		}
	}
	return false, nil
}

// errModelTimeout is respond's error once Worker.ModelTimeout passed.
var errModelTimeout = errors.New("model call timed out")

// modelError is respond's error when Model.Respond failed while the wake
// went on: the turn ends EndModelError with err's text. It never leaves
// the wake.
// modelCause is the cause a model failure ends a turn with: a core
// run's *core.RunError unwrapped to its own cause, since the step it
// names counts the steps of that run (corebridge.Model makes each model
// step one run), not the turn's; the turn's steps are counted from the
// records (thread's RunError, a child's SUBAGENT_FAILED).
func modelCause(err error) error {
	var re *core.RunError
	if errors.As(err, &re) && re.Err != nil {
		return re.Err
	}
	return err
}

type modelError struct{ err error }

func (e modelError) Error() string { return e.err.Error() }
func (e modelError) Unwrap() error { return e.err }

// respond runs the model call of req, whose Transcript becomes the
// model's, in its own goroutine while the wake keeps
// the lease in the background. When the lease is lost, the wake is
// killed or its context ends, the call's context is canceled and the
// call is waited for: it does not outlive the wake. Worker.ModelTimeout,
// when set, bounds the call on the worker's clock from its send: past it
// the call is canceled and waited for, its answer (partial or not) is
// dropped, and respond returns errModelTimeout. A model error while the
// wake's context is live is a modelError; once that context ended (the
// host's, or the lease lost), respond returns its cause instead.
func (x *wake) respond(req Request) (Response, error) {
	type reply struct {
		r       Response
		err     error
		timeout bool
	}
	mctx, cancel := context.WithCancel(x.ctx)
	defer cancel()
	c := make(chan reply, 2)
	if d := x.w.ModelTimeout; d > 0 {
		t := x.lease.clock.TimerAt(x.lease.clock.Now().Add(d))
		defer t.Stop()
		go func() {
			select {
			case <-t.C():
				c <- reply{timeout: true}
			case <-mctx.Done():
			}
		}()
	}
	rctx := x.runCtx(mctx, len(x.st.Turns)-1)
	ownContent(req.Transcript) // the state shares it (Transcript), and the model may write to what it is given
	go func() {
		rp := reply{err: fmt.Errorf("the model call: %w", errGoexit)} // unless it returns
		defer func() { c <- rp }()
		rp.r, rp.err = x.w.Model.Respond(rctx, req)
	}()
	// stop cancels the call and waits for the model's own reply.
	stop := func() {
		cancel()
		for rp := range c {
			if !rp.timeout {
				return
			}
		}
	}
	var rows <-chan struct{}
	if x.w.Offers != nil {
		var unsubscribe func()
		rows, unsubscribe = x.w.Offers(x.k)
		defer unsubscribe()
	}
	var rp reply
	var err error
	for {
		var poked bool
		rp, poked, err = awaitOrRows(x.lease, c, rows)
		if !poked {
			break
		}
		ends, rerr := x.endsOpenTurn()
		if rerr != nil {
			err = rerr
			break
		}
		if ends {
			// A cancel or an interrupt of the turn was offered: the call
			// is stopped and nothing it answered is recorded; the row
			// ends the turn when the wake applies it.
			stop()
			x.inboxStale = true
			return Response{}, errModelStopped
		}
	}
	switch {
	case err != nil:
		stop()
		return Response{}, err
	case rp.timeout:
		stop()
		return Response{}, errModelTimeout
	case rp.err != nil && x.ctx.Err() != nil:
		return Response{}, context.Cause(x.ctx)
	case rp.err != nil:
		return Response{}, modelError{rp.err}
	}
	return rp.r, nil
}

// appendIntents writes one intent per spec in one append (J9), then marks
// each fresh: only now may it be dispatched. A first call to a tool that
// needs approval, that no deny grant refused (Plan), goes through the
// rest of the decision chain (chainRecords): it gets a wait record in the
// same append instead of an intent (J3), and its intent only if its
// tool's approval rule or a session allow grant approves it. A call named in settle (over a
// count cap, or refused by a deny grant) gets its result in the same
// append and is never dispatched. A re-run the segment has no room for
// is settled instead (reRunRoom).
func (x *wake) appendIntents(specs []IntentSpec, settle []Action) error {
	specs, settle = x.reRunRoom(specs, settle)
	recs, fresh, err := x.settleRecords(specs, settle, true)
	if err != nil {
		return err
	}
	done := make(map[string]bool, len(settle))
	for _, s := range settle {
		done[s.Step] = true
	}
	var calls []IntentSpec // the tool calls this append makes dispatchable
	x.fixed = map[string]bool{}
	for _, sp := range fresh {
		if !done[sp.Step] && !x.childCall(sp.Name) {
			calls = append(calls, sp)
			x.fixed[sp.Step] = !sp.Until.IsZero()
		}
	}
	defer func() { x.fixed = nil }()
	if x.startsAtOnce(calls) {
		r, err := x.startedRecord(calls)
		if err != nil {
			return err
		}
		recs = append(recs, r)
	}
	if err := x.append(journal.Batch{Records: recs}, ""); err != nil {
		return err
	}
	x.exec.Parks = nil // read again for the next model step (readParks)
	for _, sp := range fresh {
		if done[sp.Step] {
			continue
		}
		x.exec.Local[sp.Step] = Local{Attempt: sp.Attempt, Phase: LocalFresh}
		x.intentSent[sp.Step] = x.sent
	}
	return nil
}

// reRunRoom keeps, in order, the re-runs among specs (IntentSpec.Frozen:
// a call found on resume, run again under a new attempt) that the room
// left (free) takes, and the other specs. A re-run grows the open turn's
// reserve: its intent, then the started mark and the result of its new
// attempt in place of what settling the current one took (stepRoom).
// Each re-run past the room is settled in the same append as recovery
// settles a call it does not run again: `canceled` for a call that never
// started, `unknown` for one that may have.
func (x *wake) reRunRoom(specs []IntentSpec, settle []Action) ([]IntentSpec, []Action) {
	free := x.free()
	keep := make([]IntentSpec, 0, len(specs))
	for _, sp := range specs {
		if sp.Frozen == nil {
			keep = append(keep, sp)
			continue
		}
		ts := x.st.Steps[sp.Step]
		if grow := 1 + journal.StartRecords(1) + 1 - stepRoom(ts); grow <= free {
			free -= grow
			keep = append(keep, sp)
			continue
		}
		a := Action{Kind: ActRecordResult, Step: sp.Step, Attempt: ts.Current().Attempt, Status: journal.ToolUnknown, Payload: noRoomRerunPayload}
		if ts.neverRan() {
			a.Status, a.Payload = journal.ToolCanceled, noRoomStartPayload
		}
		settle = append(settle, a)
	}
	return keep, settle
}

// noRoomRerunPayload is the `unknown` payload of a call found started
// with no answer that recovery would run again, but the session has no
// room left for another attempt.
var noRoomRerunPayload = unknownPayload("the session has no room left to run it again (the segment_records cap); a person must decide")

// noRoomStartPayload is the result of a call that never started that
// recovery would dispatch again, but the session has no room left for
// another attempt.
var noRoomStartPayload = []byte(`{"error":"not started: the session has no room left to dispatch it again (the segment_records cap)"}`)

// startsAtOnce reports whether gate starts every call of calls, tool
// calls whose intents an append is about to write, at the plan right
// after that append, with no store call between: no call of this wake is
// running, held back or answered and unrecorded, and gate releases them
// together (one call; or no Sequential tool among them and no more than
// Parallelism). Their `started` record then rides in the intents' own
// append: it is durable before any of them runs, and nothing but
// a crash comes between it and their dispatch, as with a mark of its own.
// Otherwise each release writes its mark when it dispatches
// (markStarted).
func (x *wake) startsAtOnce(calls []IntentSpec) bool {
	if len(calls) == 0 {
		return false
	}
	for step, l := range x.exec.Local {
		if ts := x.st.Steps[step]; ts != nil && ts.Current().Child != "" {
			continue
		}
		switch l.Phase {
		case LocalFresh, LocalRunning, LocalDone:
			return false
		}
	}
	if len(calls) == 1 {
		return true
	}
	if x.exec.Parallelism > 0 && len(calls) > x.exec.Parallelism {
		return false
	}
	for _, sp := range calls {
		if x.exec.Tools[sp.Name].Sequential {
			return false
		}
	}
	return true
}

// startedRecord builds the `started` record naming calls, a dispatch
// group, in order: non-critical, no step, payload {}.
func (x *wake) startedRecord(calls []IntentSpec) (journal.Record, error) {
	h := journal.StartedHead{Calls: make([]journal.StepAttempt, 0, len(calls))}
	for _, sp := range calls {
		h.Calls = append(h.Calls, journal.StepAttempt{Step: sp.Step, Attempt: sp.Attempt})
	}
	return x.randomRecord(journal.KindStarted, "", "", 0, false, h, []byte(`{}`))
}

// markStarted writes, in one append, the `started` record of the
// dispatch group that starts at acts[0]: every ActDispatch in
// acts whose intent promised a mark and has none, but for one whose
// deadline already passed (dispatch ends it `canceled` unrun). It runs
// before the group's first dispatch, so the mark is durable before any
// of their handlers starts; an append that fails starts none of them.
func (x *wake) markStarted(acts []Action) error {
	var calls []IntentSpec
	now := x.lease.clock.Now()
	for _, a := range acts {
		if a.Kind != ActDispatch {
			continue
		}
		cur := x.st.Steps[a.Step].Current()
		deadline := x.intentSent[a.Step].Add(time.Duration(cur.Head.TTLMs) * time.Millisecond)
		if cur.Attempt != a.Attempt || !notStarted(cur) || !now.Before(deadline) {
			continue
		}
		calls = append(calls, IntentSpec{Step: a.Step, Attempt: a.Attempt})
	}
	if len(calls) == 0 {
		return nil
	}
	r, err := x.startedRecord(calls)
	if err != nil {
		return err
	}
	return x.append(journal.Batch{Records: []journal.Record{r}}, calls[0].Step)
}

// firstRecords builds a call's record per spec: an intent, or the wait of
// a first call that needs approval (its tool's Approval or Park rule)
// and has none yet. With ask, a call to a tool with an approval rule not
// in settled that no person decided goes to its rule first (askChain,
// all such calls at once; chainRecords), and the specs start the batch,
// so its records' seqs follow the head; a call only a Park rule (a
// breakpoint) names always waits for a person. fresh lists the specs
// that got an intent.
func (x *wake) firstRecords(specs []IntentSpec, settled map[string]bool, ask bool) (recs []journal.Record, fresh []IntentSpec, err error) {
	var answers map[string]asked
	if ask {
		var bound []IntentSpec
		for _, sp := range specs {
			if t, ok := x.w.tool(sp.Name); ok && !settled[sp.Step] && t.Approval && chainBound(t, sp) {
				bound = append(bound, sp)
			}
		}
		answers = x.askChain(bound)
	}
	for _, sp := range specs {
		var r journal.Record
		a, ruled := answers[sp.Step]
		if src := x.parkSource(sp); src != "" || ruled {
			if ruled || src == journal.ParkApproval && ask && !settled[sp.Step] {
				rs, ran, err := x.chainRecords(sp, x.after+uint64(len(recs))+1, a, ruled, journal.ParkApproval)
				if err != nil {
					return nil, nil, err
				}
				recs = append(recs, rs...)
				if ran {
					fresh = append(fresh, sp)
				}
				continue
			}
			r, err = x.waitRecord(sp, x.exec.Tools[sp.Name].Quorum, src)
		} else {
			r, err = x.intentRecord(sp)
			fresh = append(fresh, sp)
		}
		if err != nil {
			return nil, nil, err
		}
		recs = append(recs, r)
	}
	return recs, fresh, nil
}

// parkSource names why a first call waits for a decision, "" when it
// does not: its tool's Approval, else its Park rule's answer
// (Exec.Parks; a tool missing there is read once into it). A call
// already approved or frozen, or of a cut step, never waits.
func (x *wake) parkSource(sp IntentSpec) string {
	t, ok := x.w.tool(sp.Name)
	switch {
	case !ok || sp.Cut || sp.Frozen != nil || len(sp.Approvals) > 0:
		return ""
	case t.Approval:
		return journal.ParkApproval
	case t.Park == nil:
		return ""
	}
	src, read := x.exec.Parks[t.Name]
	if !read {
		src = x.park(t)
		if x.exec.Parks == nil {
			x.exec.Parks = map[string]string{}
		}
		x.exec.Parks[t.Name] = src
	}
	return src
}

// park is t's Park rule answer. A panic in it (an agent's ParkSource) is
// contained and reported (Worker.Panicked): the source's set is unknown,
// so the call parks, failing closed as a core run does; the agent's
// Output submission (t.Answer) does not, as there: it is the turn's
// answer, no side effect.
func (x *wake) park(t Tool) (src string) {
	defer func() {
		if p := recover(); p != nil {
			x.w.panicked("ParkSource", p)
			if !t.Answer {
				src = journal.ParkSource
			}
		}
	}()
	return t.Park(x.ctx)
}

// readParks reads, once per tool, the Park rule of each tool calls name
// (Exec.Parks): the answers for one model step's first records.
func (x *wake) readParks(calls []Call) map[string]string {
	out := map[string]string{}
	for _, c := range calls {
		if _, read := out[c.Name]; read {
			continue
		}
		if t, ok := x.w.tool(c.Name); ok && !t.Approval && t.Park != nil {
			out[c.Name] = x.park(t)
		}
	}
	return out
}

// pendingParks is readParks for the open turn's last model step when its
// calls have no records yet (a wake that resumes it), else no answers.
func (x *wake) pendingParks() map[string]string {
	if t := x.st.open(); t != nil && len(t.Models) > 0 {
		if m := t.Models[len(t.Models)-1]; m.Tools == nil {
			return x.readParks(m.Response.Calls())
		}
	}
	return map[string]string{}
}

// settleRecords builds a call's first records per spec (firstRecords,
// asking the chain with ask), then one result per settle entry: the
// records of an append that writes calls and settles steps together (an
// intent batch over a count cap or with a deny grant, a cancel, an
// adopt).
func (x *wake) settleRecords(specs []IntentSpec, settle []Action, ask bool) (recs []journal.Record, fresh []IntentSpec, err error) {
	settled := make(map[string]bool, len(settle))
	for _, s := range settle {
		settled[s.Step] = true
	}
	for _, sp := range specs {
		if settled[sp.Step] {
			continue // it does not run
		}
		if err := x.asStored(sp); err != nil {
			return nil, nil, err
		}
	}
	recs, fresh, err = x.firstRecords(specs, settled, ask)
	if err != nil {
		return nil, nil, err
	}
	children := map[string]bool{}
	for _, r := range recs {
		children[r.Step] = r.Kind == journal.KindChild
	}
	for _, s := range settle {
		r, err := x.resultRecord(s.Step, s.Attempt, journal.ToolResultHead{Status: s.Status}, s.Payload, false)
		if err != nil {
			return nil, nil, err
		}
		if children[s.Step] {
			r.Kind = journal.KindChild // its child intent is in this batch
		}
		recs = append(recs, r)
	}
	return recs, fresh, nil
}

// ceilMillis is d in whole milliseconds, rounded up: a declared timeout
// is never frozen as ttl_ms 0, which no intent may carry
// (journal.Record.Validate).
func ceilMillis(d time.Duration) int64 { return int64((d + time.Millisecond - 1) / time.Millisecond) }

// schemaHash is the h1 hash of a tool's schema bytes; "" for no schema.
func schemaHash(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return journal.ChainHash(b)
}

// assignmentID mints a holder id for one (step, attempt).
func (x *wake) assignmentID() (string, error) {
	var b [16]byte
	if _, err := io.ReadFull(x.w.Rand, b[:]); err != nil {
		return "", err
	}
	return "a" + hex.EncodeToString(b[:]), nil
}

// asStored checks the stored call that sp runs, or runs again, before an
// intent is written for it: for a first run the model's answer, for one
// approved in an earlier append its wait (intact), for one found on resume
// its intent (asIntended), against commitments only a holder of the
// session's secret computes; then, for the two that somebody allowed, that
// they were (allowed). A changed call fails the wake with ErrDamaged.
func (x *wake) asStored(sp IntentSpec) error {
	ts := x.st.Steps[sp.Step]
	switch {
	case sp.Frozen != nil:
		if err := x.asIntended(sp.Step); err != nil {
			return err
		}
	case ts != nil && ts.awaitsIntent():
		if !x.intact(ts.Wait) {
			return fmt.Errorf("%w: the stored call of tool %q (step %s) is not the one its approval was asked for: it was not run", ErrDamaged, sp.Name, sp.Step)
		}
	default:
		if at, ok := x.st.models[sp.Model]; ok && x.changed[x.st.Turns[at[0]].Models[at[1]].Seq] {
			return fmt.Errorf("%w: the stored model answer of step %s changed after it was recorded: its call of tool %q was not run", ErrDamaged, sp.Model, sp.Name)
		}
		return nil
	}
	return x.allowed(sp.Step)
}

// asIntended checks the latest intent of step, found on resume, before its
// call is run again, asked of Reconcile or given a child session: the
// intent and the model's answer match their commitments, the call is the
// one the answer makes at that step, and the key and the child session's id
// are the ones the session's secret gives. The class, the times and the
// other head fields have no commitment. A fork runs none of its origin's calls
// (Fork settles each), so there it is as anywhere.
func (x *wake) asIntended(step string) error {
	cur := x.st.Steps[step].Current()
	sp, ok := x.callOf(cur.Model, step)
	key, err := journal.MintKey(x.salt, step, cur.Rev)
	child := ""
	if err == nil && cur.Child != "" {
		child, err = ChildSessionID(x.salt, x.k.ID, step)
	}
	if err != nil || !ok || child != cur.Child || x.changed[cur.Seq] || key != cur.Head.Key || sp.Name != cur.Name ||
		cur.Rev == 0 && !bytes.Equal(argBytes(sp.Args), argBytes(cur.Args)) {
		return fmt.Errorf("%w: the stored call of tool %q (step %s) is not the one that was recorded: it was not run again", ErrDamaged, cur.Name, step)
	}
	return nil
}

// changedRecords is the seqs of v's records that a wake may run a call
// from without a wait (the last model answer while its calls have no
// record, the latest intent of each call without a result or that reads
// `unknown`, and of each Async subagent call, with the answer that made the
// call) and whose payload does not match its commitment.
func changedRecords(v *View, salt []byte) map[uint64]bool {
	var seqs []uint64
	intent := func(step string) {
		if ts := v.State.Steps[step]; ts != nil && len(ts.Intents) > 0 {
			in := ts.Intents[len(ts.Intents)-1]
			seqs = append(seqs, in.Seq)
			if at, ok := v.State.models[in.Model]; ok {
				seqs = append(seqs, v.State.Turns[at[0]].Models[at[1]].Seq)
			}
		}
	}
	for _, step := range v.State.Pending() {
		intent(step)
	}
	for _, step := range v.State.async {
		intent(step)
	}
	for step, ts := range v.State.Steps {
		// A call a person may answer (planResolve).
		if r, ok := ts.Settled(); ok && r.Status == journal.ToolUnknown && ts.Current().Child == "" {
			intent(step)
			if at, ok := v.State.models[ts.Current().Model]; ok {
				seqs = append(seqs, v.State.Turns[at[0]].Models[at[1]].Seq)
			}
		}
	}
	if t := v.State.open(); t != nil && len(t.Models) > 0 {
		if m := t.Models[len(t.Models)-1]; m.Tools == nil {
			seqs = append(seqs, m.Seq)
		}
	}
	changed := map[uint64]bool{}
	for _, seq := range seqs {
		r := v.Records[seq-1]
		if cm, err := journal.Commit(salt, r.Payload.Inline); err != nil || cm != r.Commit {
			changed[seq] = true
		}
	}
	return changed
}

// intact reports whether w's stored call is its step's and matches its
// commitments: the record's own, over the whole payload, and the one its
// decisions and their signatures bind, over the arguments.
func (x *wake) intact(w *Wait) bool {
	all, err := journal.Commit(x.salt, w.payload)
	return err == nil && all == w.commit && x.ofStep(w) && x.commits(w, w.Head.Commitment)
}

// commits reports whether commitment is the one this session's secret makes
// of w's arguments. A secret is one session's, for its life: a session
// deleted and created again under its id has another, a fork has its own,
// and an import keeps it. So a signed commitment tells which session the
// decision was signed for, whatever the store says.
func (x *wake) commits(w *Wait, commitment string) bool {
	return slices.ContainsFunc(x.committed(w), func(args []byte) bool {
		cm, err := journal.Commit(x.salt, args)
		return err == nil && cm == commitment
	})
}

// ofStep reports whether w's payload is of the call its step names in the
// model's answer, not one put there from another wait: the head's
// commitment covers the arguments alone.
func (x *wake) ofStep(w *Wait) bool {
	sp, ok := x.callOf(w.Model, w.Head.Step)
	return ok && sp.Name == w.Name
}

// callOf is the call of step in the answer of model step model; false when
// the answer makes none there, or was changed since (changedRecords).
func (x *wake) callOf(model, step string) (IntentSpec, bool) {
	at, ok := x.st.models[model]
	if !ok || x.changed[x.st.Turns[at[0]].Models[at[1]].Seq] {
		return IntentSpec{}, false
	}
	calls, err := firstIntents(x.st.Turns[at[0]].Models[at[1]])
	i := slices.IndexFunc(calls, func(sp IntentSpec) bool { return sp.Step == step })
	if err != nil || i < 0 {
		return IntentSpec{}, false
	}
	return calls[i], true
}

// committed is the forms w's arguments may have been committed in, each
// the same JSON as the stored ones: the stored bytes, and, before weft
// 0.28.1, the bytes waitRecord was given, which the encoder may then have
// stored otherwise (argBytes): the model's own, or an edit's, always
// canonical.
func (x *wake) committed(w *Wait) [][]byte {
	forms := [][]byte{w.Args}
	if at, ok := x.st.models[w.Model]; ok {
		for _, c := range x.st.Turns[at[0]].Models[at[1]].Response.Calls() {
			if c.ID == w.Call && bytes.Equal(argBytes(c.Args), argBytes(w.Args)) {
				forms = append(forms, c.Args)
			}
		}
	}
	if c, err := journal.Canonicalize(w.Args); err == nil {
		forms = append(forms, c)
	}
	return forms
}

// argBytes is args with U+2028 and U+2029 escaped. encoding/json writes the
// two literally or escaped by the Go release that built the worker (1.26
// and 1.27 differ), and nothing else of embedded JSON, so the same
// arguments compare equal in this form whoever stored them.
func argBytes(args []byte) []byte {
	return bytes.ReplaceAll(bytes.ReplaceAll(args, []byte("\u2028"), []byte(`\u2028`)), []byte("\u2029"), []byte(`\u2029`))
}

// intentRecord builds one intent. A first intent takes class and schema
// from the tool definition (an unknown tool or no class is
// Never: nobody vouched for it), mints the key, and names the decisions
// that approved it (sp.Approvals) in authz. A recovery attempt copies the
// frozen head and mints only a new holder. Either takes, as ttl_ms, the
// current tool's timeout (DefaultToolTimeout when it declares none), the
// value the push budget judged the batch by; the append then freezes
// there the call's deadline, which also covers the calls dispatched
// ahead of it (freezeDeadlines). A recovery attempt of a call that never
// started (sp.Until) takes instead what is left of the deadline its
// first intent froze. Every tool intent gets its `started` mark before
// its handler runs. A call to a Child tool gets a `child` intent instead
// (childIntentRecord), but for a Cut one, which creates no child.
func (x *wake) intentRecord(sp IntentSpec) (journal.Record, error) {
	if !sp.Cut && x.childCall(sp.Name) {
		return x.childIntentRecord(sp)
	}
	t, _ := x.w.tool(sp.Name)
	if t.Timeout <= 0 {
		t.Timeout = DefaultToolTimeout
	}
	var h journal.ToolIntentHead
	if f := sp.Frozen; f != nil {
		h = journal.ToolIntentHead{Key: f.Key, KeyScheme: f.KeyScheme, Class: f.Class,
			Schema: f.Schema, TTLMs: ceilMillis(t.Timeout), Authz: f.Authz, N: f.N}
	} else {
		if t.Class == "" {
			t.Class = journal.ClassNever
		}
		var authz []journal.Ref
		for _, seq := range sp.Approvals {
			authz = append(authz, journal.Ref{Journal: x.k.ID, Seq: seq})
		}
		key, err := journal.MintKey(x.salt, sp.Step, sp.Rev)
		if err != nil {
			return journal.Record{}, err
		}
		h = journal.ToolIntentHead{Key: key, KeyScheme: journal.KeySchemeK1, Class: t.Class,
			Schema: schemaHash(t.Schema), TTLMs: ceilMillis(t.Timeout), Authz: authz}
	}
	if !sp.Until.IsZero() {
		// A call that never started keeps the deadline its first intent
		// froze: ttl_ms is what is left of it from the store's
		// now as the wake knows it (its last known now plus the local
		// time since), so the new intent's At plus ttl_ms is past it by
		// no more than the append's own latency.
		now := x.lease.now.Add(x.lease.elapsed(x.lease.now))
		h.TTLMs = max(1, int64(sp.Until.Sub(now)/time.Millisecond))
	}
	holder, err := x.assignmentID()
	if err != nil {
		return journal.Record{}, err
	}
	h.Holder = holder
	payload, err := journal.Marshal(intentPayload{Model: sp.Model, Call: sp.Call, Name: sp.Name, Args: sp.Args})
	if err != nil {
		return journal.Record{}, err
	}
	id, err := journal.StepRecordID(sp.Step, journal.PhaseIntent, sp.Rev, sp.Attempt)
	if err != nil {
		return journal.Record{}, err
	}
	r, err := x.record(id, journal.KindTool, journal.PhaseIntent, sp.Step, sp.Attempt, true, h, payload)
	r.Rev = sp.Rev
	return r, err
}

// waitRecord builds the approval wait for a call: a wait id minted for
// this request (J3), the target step and rev, the commitment of the args
// as the payload stores them,
// deadline_ms from the record's At (Worker.RequestExpiry), the
// tool's class and schema hash for the narrow check at adopt, the
// quorum (written only above 1), whether the tool as it is now permits a
// standing approval, and why the call parked (source). Its
// payload is the call, as an intent's would be: the wait is the call's
// first record, or, at a later rev, an edit's new request.
func (x *wake) waitRecord(sp IntentSpec, quorum uint32, source string) (journal.Record, error) {
	wid, err := journal.NewWaitID(x.w.Rand)
	if err != nil {
		return journal.Record{}, err
	}
	stored, err := journal.Marshal(json.RawMessage(sp.Args))
	if err != nil {
		return journal.Record{}, err
	}
	cm, err := journal.Commit(x.salt, stored)
	if err != nil {
		return journal.Record{}, err
	}
	d := x.w.RequestExpiry
	if d <= 0 {
		d = DefaultRequestExpiry
	}
	if quorum <= 1 {
		quorum = 0
	}
	t, _ := x.w.tool(sp.Name)
	h := journal.WaitHead{WaitID: wid, DeadlineMs: d.Milliseconds(), Step: sp.Step, Rev: sp.Rev, Commitment: cm,
		Class: classOf(t.Class), Schema: schemaHash(t.Schema), Quorum: quorum, Source: source,
		Always: quorum == 0 && x.exec.Tools[sp.Name].standing()}
	if err := h.Validate(); err != nil {
		return journal.Record{}, err
	}
	payload, err := journal.Marshal(intentPayload{Model: sp.Model, Call: sp.Call, Name: sp.Name, Args: sp.Args})
	if err != nil {
		return journal.Record{}, err
	}
	r, err := x.randomRecord(journal.KindWait, "", sp.Step, sp.Attempt, true, h, payload)
	r.Rev = sp.Rev
	return r, err
}

// resultRecord builds a tool result under the call's rev, of kind
// `child` for a child step (resultKind). The first
// result of an attempt has the deterministic id; a later one (a late
// answer replacing `unknown`, an older attempt's answer) gets a random id
// (W8). The rev is the journal's for the call; a call with no record yet
// (its first record is in this same batch) is a first call, rev 0. The
// head carries what the attempt's child runs spent in this wake
// (Local.Usage).
func (x *wake) resultRecord(step string, attempt uint32, h journal.ToolResultHead, payload []byte, later bool) (journal.Record, error) {
	var rev uint32
	if ts := x.st.Steps[step]; ts != nil {
		rev = ts.Current().Rev
	}
	if l := x.exec.Local[step]; l.Attempt == attempt {
		h.Usage = headUsage(l.Usage)
	}
	var r journal.Record
	var err error
	kind := x.resultKind(step)
	if later {
		r, err = x.randomRecord(kind, journal.PhaseResult, step, attempt, true, h, orNull(payload))
	} else {
		var id string
		if id, err = journal.StepRecordID(step, journal.PhaseResult, rev, attempt); err != nil {
			return journal.Record{}, err
		}
		r, err = x.record(id, kind, journal.PhaseResult, step, attempt, true, h, orNull(payload))
	}
	r.Rev = rev
	return r, err
}

// recordResult appends one tool result: a handler's answer, or an outcome
// Plan decided (`unknown` for a maybe-started call recovery cannot re-run).
func (x *wake) recordResult(a Action) error {
	if a.Handled && x.w.hit(Boundary{Kind: BToolAfter, Step: a.Step}) {
		return ErrKilled
	}
	r, err := x.resultRecord(a.Step, a.Attempt, journal.ToolResultHead{Status: a.Status}, a.Payload, false)
	if err != nil {
		return err
	}
	if err := x.append(journal.Batch{Records: []journal.Record{r}}, a.Step); err != nil {
		return err
	}
	delete(x.exec.Local, a.Step)
	return nil
}

// endRecord builds a turn's end with head h (TurnID "": the open turn's)
// and payload (nil: `{}`).
func (x *wake) endRecord(h journal.TurnEndHead, payload []byte) (journal.Record, error) {
	if h.TurnID == "" {
		h.TurnID = x.st.Turn().ID
	}
	if payload == nil {
		payload = []byte(`{}`)
	}
	return x.randomRecord(journal.KindTurn, journal.PhaseEnd, "", 0, true, h, payload)
}

// endTurn appends the turn end: reason "" when the model answered with
// text; EndModelError, with the cause (an error object) as payload, when
// no model result could be written (the model failed or timed out, its
// answer cannot be recorded or carried through within the caps, or the
// segment has no room for another step; asking again is the Model's
// business, or would fail the same way).
func (x *wake) endTurn(reason string, payload []byte, codes ...string) error {
	r, err := x.endRecord(journal.TurnEndHead{Reason: reason, Causes: codes}, payload)
	if err != nil {
		return err
	}
	return x.append(journal.Batch{Records: []journal.Record{r}}, "")
}

// failTurn ends the turn EndModelError with err: its text as the payload,
// and the codes of the listed errors it matches (causes).
func (x *wake) failTurn(err error) error {
	return x.endTurn(EndModelError, errorPayload(err), causeCodes(err)...)
}

// decide consumes a decision row into a decision record, keeping its sig
// (J14). It applies only if Plan matched it to the open wait and its
// signature verifies for the wait's step and rev, and then writes, in
// the same append (J3): for approve, the call's intent with authz naming
// every approval of the wait; for deny, a `denied` result showing its
// reason, "DENIED: <reason>", or "DENIED" without one; for edit, the
// new wait at rev+1 over the corrected arguments (the payload), with the
// wait's quorum and source, and its intent at rev+1 naming the edit;
// an edit whose corrected arguments the tool does not take (editFits)
// is evidence, its wait left open, and the model never reads them;
// an edit whose corrected arguments a session deny grant refuses is
// evidence beside a `denied` result (editDenied); for resolve
// and resolve_error, nothing (the fold settles the call from the
// decision). A Tally or Deferred decision writes no intent: a
// counted approval and an edit are critical and alone (the fold counts
// them), a deferred approval is recorded under journal.PhaseApproved; a
// later plan writes the intent. An applied approval that meets the
// quorum and asks Always also writes the exact-args grant (ApproveAlways)
// in the same append, where the wait and the worker's own tool both permit
// it (else the decision is evidence and the approval stays open), under the decision row's grant id (RowGrantID). The record's Actor is the row's sender, of the
// row's approval class (approved_by, on rows offered before weft 0.27)
// or ViaUser (J14). A decision that does not apply
// is stored as evidence. One that would apply to a wait whose stored call
// changed (intact) fails the wake with ErrDamaged, whatever its outcome,
// and nothing is written.
func (x *wake) decide(a Action) error {
	row := a.Row
	if x.w.hit(Boundary{Kind: BInboxRead, Step: row.Target}) {
		return ErrKilled
	}
	h := *a.Decision
	h.Always = a.Always
	ts := x.st.Steps[row.Target]
	// Why, in RefusalOf's order: a close, then the signature, then the
	// plan's judgment (fit), then the tool's check of an edit; so a note
	// and the reason a reader derives without one name the same cause.
	why := a.Refused
	switch {
	case why == RefusedClosed:
	case a.Apply && !x.intact(ts.Wait):
		// Before the signature, which holds the call as shown: the row
		// stays in the inbox, and applies once the right record is back.
		return fmt.Errorf("%w: the stored call of tool %q (step %s) is not the one its approval was asked for: the decision was not applied; cancel the turn, or fork the session again if an older weft made this fork", ErrDamaged, ts.Wait.Name, row.Target)
	case h.Sig != nil && h.Sig.Alg == SigAlgScheme1:
		why = RefusedOldSignature
	case h.Sig != nil && !signedOK(x.w.DecisionKeys, x.k, a, ts.Wait):
		why = RefusedBadSignature
	case h.Sig == nil && x.signedOnly:
		why = RefusedSignatureRequired
	case why != "":
	case !x.enough(ts, a):
		why = RefusedQuorum
		if w := ts.Wait; h.Sig != nil && h.Outcome == OutcomeApprove && x.approvalsNeeded(w.Name, w) == w.Head.Approvals() {
			why = RefusedQuorumUnverified
		}
	case a.Always && (!ts.Wait.Head.Always || !x.exec.Tools[ts.Wait.Name].standing()):
		why = RefusedAlwaysNotAllowed // the wait alone could be changed in the store
	case h.Outcome == OutcomeEdit && !x.editFits(ts.Wait.Name, row.Payload):
		why = RefusedEditArgs // arguments the tool does not take: evidence, the wait stays open
	}
	apply := a.Apply && why == ""
	h.InputID = inputID(row)
	payload := row.Payload
	if len(payload) == 0 {
		payload = []byte(`{}`)
	}
	editDenied := ""
	if apply && h.Outcome == OutcomeEdit {
		editDenied = x.editDenied(ts.Wait.Name, row.Payload)
	}
	critical, phase := false, ""
	switch {
	case !apply, h.Outcome == OutcomeDeny, editDenied != "":
	case h.Outcome == OutcomeApprove && a.Deferred:
		critical, phase = true, journal.PhaseApproved
	case h.Outcome == OutcomeApprove:
		critical = a.Tally
	default: // edit, resolve, resolve_error: applied on the fold
		critical = true
	}
	dec, err := x.randomRecord(journal.KindDecision, phase, row.Target, 0, critical, h, payload)
	if err != nil {
		return err
	}
	dec.Actor = actorOf(row.From, a.By)
	if ts != nil && ts.Wait != nil {
		dec.Rev = ts.Wait.Head.Rev // the target rev is the record's (DecisionHead)
	}
	recs := []journal.Record{dec}
	if !apply {
		// Kept as evidence: the inbox note of the same row right after
		// it says why (refusalNoted), a fixed code. The row held room
		// for an applied decision (journal.DecisionRecords, 7): the
		// evidence and its note take 2 of it.
		x.refused[dec.ID] = why // the approval.decision record says why too
		n, err := x.randomRecord(journal.KindInbox, journal.PhaseNote, "", 0, false,
			journal.NoteHead{InputID: h.InputID, Reason: string(why)}, []byte(`{}`))
		if err != nil {
			return err
		}
		recs = append(recs, n)
	}
	var approved *IntentSpec
	if apply {
		w, seq := ts.Wait, x.after+1
		sp := IntentSpec{Step: row.Target, Rev: w.Head.Rev, Approvals: append(ts.authz(row.At), seq), Attempt: w.Attempt,
			Model: w.Model, Call: w.Call, Name: w.Name, Args: w.Args}
		var more []journal.Record
		switch h.Outcome {
		case OutcomeApprove:
			if !a.Tally && !a.Deferred {
				approved = &sp
			}
		case OutcomeDeny:
			why := core.CodeDenied // core's texts for a denied call
			if reason, _ := denyReason(row.Payload); reason != "" {
				why += ": " + reason
			}
			r, err := x.resultRecord(sp.Step, sp.Attempt, journal.ToolResultHead{Status: journal.ToolDenied}, deniedPayload(sp.Step, why), false)
			if err != nil {
				return err
			}
			more = append(more, r)
		case OutcomeEdit:
			if editDenied != "" {
				r, err := x.resultRecord(sp.Step, sp.Attempt, journal.ToolResultHead{Status: journal.ToolDenied}, deniedPayload(sp.Step, editDenied), false)
				if err != nil {
					return err
				}
				more = append(more, r)
				break
			}
			sp.Rev, sp.Args, sp.Approvals = w.Head.Rev+1, row.Payload, []uint64{seq}
			r, err := x.waitRecord(sp, w.Head.Quorum, w.Head.Source)
			if err != nil {
				return err
			}
			more = append(more, r)
			if !a.Tally && !a.Deferred {
				approved = &sp
			}
		}
		if approved != nil {
			r, err := x.intentRecord(*approved)
			if err != nil {
				return err
			}
			more = append(more, r)
		}
		if h.Outcome == OutcomeApprove && !a.Tally && a.Always {
			g, err := x.grantRecord(RowGrantID(row), alwaysGrant(w.Name, w.Args), dec.Actor, ViaUser, "")
			if err != nil {
				return err
			}
			more = append(more, g)
		}
		recs = append(recs, more...)
	}
	if err := x.append(journal.Batch{Records: recs, Consume: []uint64{row.Seq}}, row.Target); err != nil {
		return err
	}
	if !apply && why != RefusedClosed {
		x.logRefused(h, ts.Wait, why)
	}
	if approved != nil {
		x.exec.Local[approved.Step] = Local{Attempt: approved.Attempt, Phase: LocalFresh}
		x.intentSent[approved.Step] = x.sent
	}
	return nil
}

// logRefused warns that a click was not applied, once per row the worker
// took, when the person who clicked could not know and nobody else sees it:
// a signature this worker cannot verify, a quorum it cannot reach, or an
// "always" its tool does not take. It names the approval, the reason and the key, and nothing of the
// call or the decision.
func (x *wake) logRefused(h journal.DecisionHead, w *Wait, why Refusal) {
	msg, key := "", []any(nil)
	if h.Sig != nil {
		key = []any{"key", h.Sig.KeyID}
	}
	switch {
	case why == RefusedOldSignature:
		msg = "it was signed by a weft before 0.29; sign the approval again"
	case why == RefusedAlwaysNotAllowed:
		msg = "it asked for \"always\", which the approval or this Worker's tool does not allow; answer with Approve, or build the tool with weft.AllowAlways"
	case why == RefusedQuorum:
		msg = "the tool needs more approvers now than the approval asked for; deny it or cancel the turn"
	case why == RefusedQuorumUnverified:
		msg = "an approval counted before it does not verify under the approver keys this Worker holds; submit it again once every Worker holds the keys of all approvers"
	case why == RefusedBadSignature && x.w.DecisionKeys[h.Sig.KeyID] == nil:
		msg = "this Worker does not hold the approver key; add it to the ApproverKeys of every Worker, then submit the decision again"
	case why == RefusedBadSignature:
		msg = "its signature does not verify under the approver key this Worker holds; submit it again once every Worker runs with the same keys and weft version"
	default:
		return
	}
	slog.Default().Warn("weft: an answer to an approval was not applied, the approval stays open: "+msg,
		append([]any{"session", x.k.String(), "approval", RefOf(x.k, w.Head).ID(), "reason", string(why)}, key...)...)
}

// editFits reports whether tool, as the wake runs it, takes args, an
// edit's corrected arguments (Tool.Check): the call would run on them
// under the tool as it is now, so a tool changed since the call parked
// is checked as it is now. A tool the wake does not have takes any:
// its call is answered as the model's own call to it would be.
func (x *wake) editFits(tool string, args json.RawMessage) bool {
	t, ok := x.w.tool(tool)
	return !ok || t.Check == nil || t.Check(args) == nil
}

// editDenied is the refusal of an edit's corrected arguments args to
// tool, "" when none: the session's deny grants, the refusal a first
// call meets. An edit they refuse is recorded as evidence beside a
// `denied` result showing "DENIED: <reason>".
func (x *wake) editDenied(tool string, args json.RawMessage) string {
	if g := sessionGrant(&x.st, x.exec.Tools[tool], tool, args, x.lease.now, nil); g != nil && g.Grant.Deny {
		return grantDenyReason(g.Grant)
	}
	return ""
}

// signedOK reports whether the signature of decision a in session k
// verifies with keys (the worker's DecisionKeys) over the wait w it
// answers and the call w shows (J14): the wait's step and rev, the
// decision's payload, always and approved_by.
func signedOK(keys Keyring, k journal.SessionKey, a Action, w *Wait) bool {
	h := a.Decision
	return VerifyDecision(keys, SignedDecision{Namespace: k.Namespace, Session: k.ID, Step: a.Row.Target,
		WaitID: h.WaitID, Rev: w.Head.Rev, Commitment: h.Commitment, Outcome: h.Outcome, NotAfter: h.NotAfter,
		Always: a.Always, ApprovedBy: a.By, Payload: a.Row.Payload, Sig: h.Sig, Shown: shownOf(w, w.Head.Approvals())})
}

// enough reports whether an approve or edit a that is about to apply to
// ts's wait, and to start its call, brings the signed approvals the call
// needs (approvalsNeeded): with those counted before it that still verify;
// an edit starts a call that nobody else has seen, and an unsigned approve
// (the tool asks for more approvers since) brings none.
func (x *wake) enough(ts *ToolStep, a Action) bool {
	w := ts.Wait
	need := x.approvalsNeeded(w.Name, w)
	switch {
	case a.Tally || need == 1:
		return true
	case a.Decision.Outcome != OutcomeApprove:
		return a.Decision.Outcome != OutcomeEdit
	}
	keys := x.signers(w.Head.Step, w.Head.Rev, shownOf(w, need))
	if sig := a.Decision.Sig; sig != nil {
		keys[sig.KeyID] = true
	}
	return len(keys) >= need
}

// deniedPayload is the payload of a `denied` result: reason as the error,
// and the step.
func deniedPayload(step, reason string) []byte {
	b, _ := journal.Marshal(map[string]string{"error": reason, "step": step})
	return b
}

// notApprovedInTime is what the model reads of the call of ts, whose
// approval expired: nobody decided before the request's deadline, or the
// approval's own signed limit passed before the call could start.
func notApprovedInTime(ts *ToolStep) string {
	if ts.awaitsIntent() {
		return "DENIED: " + OutcomeExpired + ": the approval was valid until " + ts.ApprovedNotAfter.UTC().Format(time.RFC3339) + " and the call had not started"
	}
	by := ts.Wait.At.Add(time.Duration(ts.Wait.Head.DeadlineMs) * time.Millisecond)
	return "DENIED: " + OutcomeExpired + ": no decision before " + by.UTC().Format(time.RFC3339)
}

// expire records an `expired` decision for a wait and treats it as deny,
// in one append: an open wait past its deadline, or an approval
// recorded alone whose not_after passed before its intent was written. A
// child step past its deadline ends `unknown` instead (expireChild).
func (x *wake) expire(step string) error {
	if x.st.Steps[step].awaitsChild() {
		return x.expireChild(step)
	}
	w := x.st.Steps[step].Wait
	dec, err := x.randomRecord(journal.KindDecision, "", step, 0, false,
		journal.DecisionHead{WaitID: w.Head.WaitID, Outcome: OutcomeExpired, Via: ViaDeadline}, []byte(`{}`))
	if err != nil {
		return err
	}
	dec.Rev = w.Head.Rev
	res, err := x.resultRecord(step, w.Attempt, journal.ToolResultHead{Status: journal.ToolDenied}, deniedPayload(step, notApprovedInTime(x.st.Steps[step])), false)
	if err != nil {
		return err
	}
	return x.append(journal.Batch{Records: []journal.Record{dec, res}}, step)
}

// cancelRecord builds the record of a consumed cancel row, critical:
// a cancel noted before its turn starts has nothing beside it.
// It keeps the row's drop mark (Inbox.Drop).
func (x *wake) cancelRecord(row journal.InboxRow) (journal.Record, error) {
	var rh cancelRow
	_ = decodeHead(row.Head, &rh) // a head that does not decode drops nothing
	r, err := x.randomRecord(journal.KindCancel, "", "", 0, true, journal.CancelHead{TurnID: row.Target, InputID: inputID(row), Drop: rh.Drop}, []byte(`{}`))
	r.Actor = rowActor(row)
	return r, err
}

// noteCancel consumes a cancel row whose turn is not open into a cancel
// record and nothing else. The fold remembers the turn id; if that turn
// starts later (its message still in the inbox, or queued), Plan ends it
// `canceled` before its first model call.
func (x *wake) noteCancel(row journal.InboxRow) error {
	if x.w.hit(Boundary{Kind: BInboxRead}) {
		return ErrKilled
	}
	c, err := x.cancelRecord(row)
	if err != nil {
		return err
	}
	return x.append(journal.Batch{Records: []journal.Record{c}, Consume: []uint64{row.Seq}}, "")
}

// steer consumes a row into a steer record for the turn turnID, the open
// turn or a queued one (critical: the model is shown it): a steer row, or
// a BusySteer message, whose minted turn id the record names beside
// turnID (journal.SteerHead.MessageTurnID). Plan checked that the row
// decodes.
func (x *wake) steer(row journal.InboxRow, turnID string) error {
	if x.w.hit(Boundary{Kind: BInboxRead}) {
		return ErrKilled
	}
	h := journal.SteerHead{TurnID: turnID, InputID: inputID(row), MessageTurnID: messageTurnID(row)}
	r, err := x.record(rowRecordID(row.DedupeKey), journal.KindSteer, "", "", 0, true, h, row.Payload)
	if err != nil {
		return err
	}
	r.Actor = rowActor(row)
	return x.append(journal.Batch{Records: []journal.Record{r}, Consume: []uint64{row.Seq}}, "")
}

// cancel settles every open step as Plan decided and ends the turn with
// reason `canceled`, in one append. Calls that had no record yet get
// their first record (intent or wait) before their `canceled` result.
// With a row, it consumes the row into a cancel record in the same
// append; with none (Row.Seq 0), the cancel is already in the journal
// (noteCancel) and the turn it names has just started. With Leaf, a leaf
// record follows the end (BusyRollback). With Input, the row is a
// BusyInterrupt or BusyRollback message: it is consumed into the next
// turn's start, written after the end (and the leaf) in the same append,
// and no cancel record (the start names the row). All of it fits: the
// close writes into the reserve (reserveOf), and a message row held room
// for the leaf in the cancel record's place and for the next start and
// its close (journal.OfferRoom). With Adopt (adopt, short of room for the
// adopt record beside the open turn), the adopt record takes the cancel
// record's place. With Status (adopt), the turn ends for that reason, with
// Payload and Causes, not canceled.
func (x *wake) cancel(a Action) error {
	var recs []journal.Record
	var consume []uint64
	if a.Row.Seq != 0 {
		if x.w.hit(Boundary{Kind: BInboxRead}) {
			return ErrKilled
		}
		consume = []uint64{a.Row.Seq}
	}
	if a.Adopt != nil {
		r, err := x.randomRecord(journal.KindTurn, journal.PhaseAdopt, "", 0, true, *a.Adopt, []byte(`{}`))
		if err != nil {
			return err
		}
		recs = append(recs, r)
	}
	if a.Row.Seq != 0 && a.Input == nil {
		c, err := x.cancelRecord(a.Row)
		if err != nil {
			return err
		}
		recs = append(recs, c)
	}
	settle, err := x.cancelChildren(a.Settle)
	if err != nil {
		return err
	}
	settled, _, err := x.settleRecords(a.Intents, settle, false)
	if err != nil {
		return err
	}
	recs = append(recs, settled...)
	reason := EndCanceled
	if a.Status != "" {
		reason = a.Status
	}
	end, err := x.endRecord(journal.TurnEndHead{Reason: reason, Causes: a.Causes, Prompt: a.Prompt}, a.Payload)
	if err != nil {
		return err
	}
	recs = append(recs, end)
	if a.Leaf != nil {
		l, err := x.leafRecord(*a.Leaf)
		if err != nil {
			return err
		}
		recs = append(recs, l)
	}
	if a.Input != nil {
		leaf := x.st.Leaf // the canceled turn's: its values stay set
		if a.Leaf != nil {
			leaf = a.Leaf.Target
		}
		start, err := x.startRecords(*a.Input, leaf)
		if err != nil {
			return err
		}
		recs = append(recs, start...)
	}
	if err := x.append(journal.Batch{Records: recs, Consume: consume}, ""); err != nil {
		return err
	}
	for _, s := range a.Settle {
		delete(x.exec.Local, s.Step)
	}
	return nil
}

// lateResult consumes a tool_result row into the result Plan judged (J9,
// J10): the attempt's normal result, or a late one (random id, W8) that
// answers an older attempt or replaces `unknown`.
func (x *wake) lateResult(a Action) error {
	if x.w.hit(Boundary{Kind: BInboxRead, Step: a.Step}) {
		return ErrKilled
	}
	payload := a.Payload
	h := journal.ToolResultHead{Status: a.Status, Late: a.Late, InputID: inputID(a.Row)}
	if cur := x.st.Steps[a.Step].Current(); cur.Child != "" {
		h.ChildUsage = childReport(a.Row)
		if a.Status == journal.ToolError {
			payload = childErrorPayload(cur.Name, payload)
		}
	}
	r, err := x.resultRecord(a.Step, a.Attempt, h, payload, a.Late)
	if err != nil {
		return err
	}
	if err := x.append(journal.Batch{Records: []journal.Record{r}, Consume: []uint64{a.Row.Seq}}, a.Step); err != nil {
		return err
	}
	if !a.Late {
		delete(x.exec.Local, a.Step)
	}
	return nil
}

// readStop reads Worker.Stop for the open turn's last model step once
// every call of that step has its result (Exec.Stop), once per step: the
// turn's steps so far are shown as core's loop shows them to a StopWhen
// condition. A panic in the condition is its verdict's Err, reported to
// Worker.Panicked.
func (x *wake) readStop() {
	t := x.st.open()
	if x.w.Stop == nil || t == nil || len(t.Models) == 0 {
		return
	}
	last := t.Models[len(t.Models)-1]
	if len(last.Tools) == 0 || x.exec.Stop.Step == last.Step {
		return
	}
	for _, id := range last.Tools {
		if _, ok := x.st.Steps[id].Settled(); !ok {
			return
		}
	}
	v := StopVerdict{Step: last.Step}
	func() {
		defer func() {
			if p := recover(); p != nil {
				x.w.panicked("StopWhen", p)
				v.Met, v.Err = false, errorPayload(fmt.Errorf("the stop condition panicked: %v", p))
			}
		}()
		v.Met = x.w.Stop(StepRecords(&x.st, t))
	}()
	x.exec.Stop = v
}

// StepRecords are turn t's model steps as core's loop records them
// (core.StepRecord), each with its calls' results so far, in call order:
// what a StopWhen condition is shown and a turn's RunResult.Steps holds.
// Answered is the provider stamp of the step's record (J13), and
// SubagentUsage what each call's results record of its child runs. One
// field stays empty, as the records do not hold it: RawStopReason (the
// recorded stop reason is the mapped one).
func StepRecords(s *State, t *Turn) []core.StepRecord {
	out := make([]core.StepRecord, len(t.Models))
	for i, m := range t.Models {
		var calls []core.ToolCallPart
		for _, p := range m.Response.Message.Content {
			if c, ok := p.(core.ToolCallPart); ok {
				c.Args = bytes.Clone(c.Args)
				calls = append(calls, c)
			}
		}
		out[i] = core.StepRecord{Index: i, StopReason: m.Response.StopReason, Usage: m.Response.Usage,
			Text: m.Response.Message.Text(), ToolCalls: calls, Results: slices.Collect(s.results(m, nil)),
			Answered: core.ModelInfo{Provider: m.Response.Provider.Provider, Name: m.Response.Provider.Model}}
		for _, id := range m.Tools {
			ts := s.Steps[id]
			if u := ts.usage(0); u != (core.Usage{}) {
				if out[i].SubagentUsage == nil {
					out[i].SubagentUsage = map[string]core.Usage{}
				}
				call := ts.Current().Call
				out[i].SubagentUsage[call] = out[i].SubagentUsage[call].Add(u)
			}
		}
	}
	return out
}

// TurnUsage is what turn t spent, as core counts a run's
// (core.RunResult.Usage): its model steps, and the child runs its tool
// calls started, every attempt's that recorded any.
func TurnUsage(s *State, t *Turn) core.Usage { return turnUsage(s, t, 0) }

// turnUsage is TurnUsage of the records after seq copied (a fork's copied
// records; 0: none).
func turnUsage(s *State, t *Turn, copied uint64) core.Usage {
	var u core.Usage
	for _, m := range t.Models {
		if m.Seq > copied {
			u = u.Add(m.Response.Usage)
		}
		for _, id := range m.Tools {
			u = u.Add(s.Steps[id].usage(copied))
		}
	}
	return u
}

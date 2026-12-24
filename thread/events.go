package thread

import (
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"strings"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// TurnEvent is one event of a turn (Turn.Events): a core event rebuilt
// from the turn's records, or a live event the model streamed, and its
// place in the turn's stream.
//
// Seq orders the recorded events of one turn and identifies each: it is
// above 0, strictly increasing, and the same for the same event in every
// process and every read, so a reader that saw Seq s resumes with
// After(s) with no gap and no repeat (an SSE id). It encodes the
// position of the record the event is rebuilt from and the event's index
// within that record; callers treat it as opaque and only pass it back
// to After. A live event, and a StepStart a read yields again, have
// Seq 0: never replayed, no place to resume from (an SSE event with no
// id). Seq is a different
// number from the per-run Seq inside a core event (ToolStart,
// ToolFinish, Steered, Nested), which counts within the turn's run.
type TurnEvent struct {
	Seq   uint64     `json:"seq"`
	Event core.Event `json:"event"`
}

// UnmarshalJSON decodes a TurnEvent, restoring its Event through
// core.UnmarshalEvent. An event of an unknown or missing type is an
// error.
func (e *TurnEvent) UnmarshalJSON(b []byte) error {
	var w struct {
		Seq   uint64          `json:"seq"`
		Event json.RawMessage `json:"event"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return errorf("thread: turn event: %w", err)
	}
	ev, err := core.UnmarshalEvent(w.Event)
	if err != nil {
		return errorf("thread: turn event: %w", err)
	}
	e.Seq, e.Event = w.Seq, ev
	return nil
}

// ReadOption configures a read that yields in order (Session.Entries,
// Session.Watch, Turn.Events): After. The set is closed: only this
// package implements it.
type ReadOption interface {
	applyRead(*readConfig)
}

type readConfig struct {
	after uint64
}

// readOptions is the configuration opts set, nil options skipped; an
// option thread does not declare is ErrBadInput (each).
func readOptions(opts []ReadOption) (readConfig, error) {
	var rc readConfig
	err := each(opts, func(o ReadOption) { o.applyRead(&rc) })
	return rc, err
}

// after is the ReadOption After returns.
type after uint64

func (a after) applyRead(c *readConfig) { c.after = uint64(a) }

// After returns the ReadOption that resumes a read after seq, the Seq
// of the last item this kind of iterator yielded: it yields only what
// comes after that item. After(0), like no After, reads from the start.
// Of two in one read the last wins.
func After(seq uint64) ReadOption { return after(seq) }

// eventShift is the bits of a TurnEvent.Seq that number the events of
// one record. A record yields far fewer: at most a turn start's steers
// recorded before it, fewer than the records of a segment (journal's
// cap, 50,000).
const eventShift = 20

// Events yields the turn's events, rebuilt from its records, from the
// turn's first record (or after After(seq), the Seq of the last event
// above 0 an earlier Events yielded), then follows the turn as records
// are appended, until the turn ends; in the process whose Worker runs
// the turn it also yields, among them, what the model streams. The
// recorded events are the same in any process that holds the Storage,
// whichever process runs the turn, and Events keeps nothing between
// calls: a handle from Session.Turn on a fresh Storage yields the
// recorded events the Send's handle yields, with the same Seqs, and the
// iterator ranged again starts a new read with the same options. It
// reads the turn's records alone, from its first: replaying a turn costs
// the turn's records, however long the session before it.
//
// The turn is one run whose RunID is the turn's id:
//
//   - RunStart, at the turn's start, naming the agent the session's
//     header records (no Model and no InstructionsHash: the turn's
//     steps may each run another model); then a Steered for each steer
//     recorded before the turn started.
//   - StepStart for each model call (a call asked again after a
//     restart starts its step again, under the same Index).
//   - For each model step answered: the step's whole text as one
//     TextDelta (when it has text, and unless this read got it as it
//     streamed, below), then StepFinish with its stop reason and usage.
//     A step's tool calls run after its answer is recorded, so their
//     events follow its StepFinish: the other order from core's own run
//     stream (Agent.Stream), whose StepFinish follows the step's tool
//     events.
//   - ToolApprovalRequested when a call waits for a person (each
//     approval wait: an edit opens a new one, with a new ID), with the
//     approval's ID, the call, Approvers and ExpiresAt; and
//     ToolApprovalDecided when that approval closes, with its Outcome and
//     the Actor whose answer closed it (empty for an expiry; Outcome
//     canceled when the turn's cancel closed it, before the call's
//     ToolFinish). Quorum approvals that leave the approval open yield
//     nothing. The same order core's run stream has.
//   - ToolStart when a call starts (its intent: after its approval, if
//     it had one; never for a call denied, resolved or canceled while
//     waiting), and ToolFinish at the call's first result, with the
//     content the model reads of it. A late result that follows an unknown one (a
//     subagent that answered past its deadline) changes what the model
//     is shown next, not the event. A call to a sync subagent whose turn
//     ended, answered, failed or canceled, yields before its ToolFinish a
//     Nested holding the subagent's RunFinish: its RunID is the id of the
//     subagent's turn in its child session, and it carries no usage and
//     no steps (read those from the child session).
//   - Steered for each steer recorded during the turn.
//   - RunFinish when the turn ends, however it ended (Wait and State
//     say how), with its model steps and their usage.
//
// Each of these has a Seq above 0. A client shows a turn's text by one
// rule: on a StepStart it drops what it showed for that step (its
// Index); a step's text is the TextDeltas after its last StepStart,
// whatever their Seq. A read keeps the rule true wherever it starts or
// resumes: whenever it is about to yield text of a step whose StepStart
// it did not yield in this read, or after text of that step it yielded
// and that is now void, it first yields that StepStart again, with Seq 0
// and the step's Index. A reader that resumes with After inside a step,
// or reads again on another Storage or in another process, is so never
// shown a step's text twice.
//
// Live events have Seq 0, are never stored or replayed, and come from
// the Storage whose Worker (Run or Wake) runs the turn's model call,
// through the Storage's in-process hub: TextDelta per token,
// ReasoningDelta and ToolArgsDelta, as the model streams them, after the
// call's StepStart and before its answer's events. On a Storage with a
// Worker every model call streams, whether or not anyone reads. A read
// that is listening when the call starts gets all of its live events; a
// read that joins while the call is under way (it began late, or resumed
// with After) gets the call's text and reasoning so far as one TextDelta
// and one ReasoningDelta, after a StepStart, then the rest as it
// streams; either way not the whole text again. The tool-argument deltas
// streamed before a read joined are not repeated: the call's ToolStart
// carries its arguments. A tool call's progress (core.ReportProgress) is
// a live event too: a ToolProgress, after the call's ToolStart and
// before its ToolFinish, to the reads listening at the moment of each
// report and to no other (not repeated to a read that joins later or
// resumes with After, nor on resync); its Data past the call's result
// cap arrives dropped and counted (DroppedBytes). The progress of a
// Subagent (this package's) is its own turn's, in its child session. The events of the run a
// weft.Subagent call starts are live events too, each in a Nested, under
// the same rules as a ToolProgress: they are nowhere in the session's
// records, which hold the call and its result. A call cut off and asked again
// by a later wake yields its new recorded StepStart, which voids what the
// step streamed before it. A read on another Storage, in this process or
// another, yields the recorded events alone, with no error: each step's
// text whole, as one TextDelta before its StepFinish, and no reasoning
// (reasoning is live only, to readers on the Worker's Storage). Not
// yielded: a subagent's own steps (only its RunFinish, nested).
//
// A read never holds a model call back and is never held back by it: a
// read that leaves more than 1,024 live events unread drops them, and
// once it reads again it is given the call's output so far (or, once the
// call is answered, the step's whole text), after a StepStart, and goes
// on. So the hub holds, per process, one copy of the text and reasoning
// of each model call in flight, freed when the call returns, plus at
// most 1,024 unread live events per read.
//
// A turn awaiting approval has not ended: Events keeps following it
// through the decision until it ends. A turn queued yields nothing until
// it starts. A turn dropped from the queue (canceled before it
// started), and a message the BusySteer or BusyReject policy consumed
// into no turn of its own, yield nothing and end. Breaking out of the
// loop stops it at once and leaves nothing behind.
//
// After takes the Seq of one of this turn's events. One whose record
// lies outside the turn's records (before its first record, past its
// last, or past the session's last record) ends the loop with an error
// wrapping ErrBadInput; one inside the turn's records that names no
// event resumes after the position it names. A Seq is this build's
// reading of the records: weft 0.27 rebuilds a turn's approval events
// (ToolApprovalRequested, ToolApprovalDecided) into the stream, so the
// Seq of a recorded event, the TurnEvent's and the core event's own,
// differs from what an older build read for the same session; a cursor
// an older build saved is not valid here: read from the start.
//
// It reads the storage at each change of the session's records or
// inbox, as Wait does, and at each live event, on the
// caller's goroutine. While parked, the read costs the Storage's poll of the session: one
// Stat, shared by every read of the session on the Storage, 100 ms
// after it parks or after a change, the interval doubling to one second
// while nothing changes, so about one Stat per second per followed
// session at rest (1,000 parked reads of 1,000 sessions: about 1,000
// Stats a second). The poll runs on every Storage, a Worker's included:
// there a write through the Storage wakes the read at once, and the
// poll costs the same while the session rests (docs/limits.md L20a).
// It follows one life of the session
// (Stat.Incarnation): the one it finds when it begins. It ends without
// an error only at the turn's end or a break; every other end is one
// error, yielded as its last element: one wrapping ErrNotFound for a
// turn the session holds neither in its records nor in its inbox, for a
// session deleted, and for one deleted and created or imported again
// (another life, even of the same Gen), so no event of another life,
// live or recorded, is ever yielded; ErrErased for a session erased;
// ErrClosed for a closed Storage; ctx's error once ctx ends; and a
// failed read's error as it is: call Events again with After(the last
// Seq above 0 seen) to go on.
func (t *Turn) Events(ctx context.Context, opts ...ReadOption) iter.Seq2[TurnEvent, error] {
	rc, bad := readOptions(opts)
	return func(yield func(TurnEvent, error) bool) {
		if bad != nil {
			yield(TurnEvent{}, t.fail("events", bad))
			return
		}
		stopped := false
		err := t.follow(ctx, rc.after, func(ev TurnEvent, err error) bool {
			stopped = !yield(ev, err)
			return !stopped
		})
		if err != nil && !stopped {
			yield(TurnEvent{}, t.fail("events", err))
		}
	}
}

// follow yields the turn's events after seq after to yield until the
// turn ends or yield stops, both nil; an error is the cause, unprefixed.
// It follows the life of the session it finds first (engine.Views.Follow,
// pinned): records of another life are never read into the events.
func (t *Turn) follow(ctx context.Context, after uint64, yield func(TurnEvent, error) bool) error {
	s := t.s
	if err := validKey(s.key); err != nil {
		return err
	}
	sc := eventScan{turn: t.id, session: s.key.ID, after: after}
	kick := make(chan struct{}, 1)
	var lm liveMerge
	defer func() {
		if lm.sub != nil {
			s.st.hub.leave(lm.sub)
		}
	}()
	return s.st.followKicked(ctx, []journal.SessionKey{s.key}, true, kick, func(sts []journal.Stat) (bool, error) {
		if lm.sub == nil {
			lm.listen(&s.st.hub, liveKey{key: s.key, life: sts[0].Incarnation, turn: t.id}, kick)
		}
		evs, ended, err := t.scan(ctx, sts[0], &sc)
		if err != nil {
			return false, err
		}
		// What was read before the session was erased or deleted, and not
		// yielded yet, is not yielded any more.
		gone := false
		stop := lm.merge(evs, func(ev TurnEvent, err error) bool {
			if gone = lm.sub.over(); gone {
				return false
			}
			return yield(ev, err)
		})
		if gone {
			_, _, err := t.scan(ctx, sts[0], &sc)
			return false, err
		}
		if stop {
			return true, nil
		}
		if !ended {
			s.waiting()
		}
		return ended, nil
	})
}

// liveMerge puts a turn's live events (the Storage's hub) between the
// events its records yield, for one Turn.Events read, so that one client
// rule holds for every reader: a StepStart drops what was shown for its
// step, and a step's text is the TextDeltas after its last StepStart.
//
// A model call's live events follow its StepStart and come before its
// answer's events. A read that joins a call in flight is given the
// call's output so far (one ReasoningDelta, one TextDelta), then the
// rest as it streams, and not the whole text again. Whenever a read is
// about to yield output of a step whose StepStart it did not yield, or
// after output of that step it yielded and that is now void, it first
// yields a StepStart with Seq 0 and the step's Index.
type liveMerge struct {
	turn  string
	hub   *hub
	sub   *liveSub
	known func(liveItem) bool // whether the read passed the item's StepStart (a tool call's: its ToolStart)
	asked map[string]bool     // the model steps whose StepStart the read passed
	// calls are the tool calls whose ToolStart the read passed: true
	// while it has not passed their ToolFinish (their progress is
	// yielded), false after.
	calls map[string]bool
	open  string // the model step asked and not answered yet
	index int    // open's step Index
	// started: the read yielded a StepStart for open since it last
	// showed output of it; shown: it showed output of open since.
	started, shown bool
	// streamed: the read receives open's call's events, after its output
	// so far.
	streamed bool
	buf      []liveItem
}

// listen joins the read to the hub's readers of turn k.
func (m *liveMerge) listen(h *hub, k liveKey, kick chan struct{}) {
	m.turn, m.hub = k.turn, h
	m.asked, m.calls = map[string]bool{}, map[string]bool{}
	m.known = func(it liveItem) bool {
		if it.call != "" {
			_, ok := m.calls[it.call]
			return ok
		}
		return m.asked[it.step]
	}
	m.sub = h.join(k, kick)
}

// merge yields evs, the events a scan of the records found (those at or
// below After only update what the read knows), with the live events
// that belong among them. stop: yield stopped the read.
func (m *liveMerge) merge(evs []scanned, yield func(TurnEvent, error) bool) (stop bool) {
	for _, e := range evs {
		switch e.mark {
		case markCallStart:
			// The call's progress follows its ToolStart.
			m.calls[e.call] = true
			if e.shown && !yield(e.TurnEvent, nil) {
				return true
			}
			if m.flush(yield) {
				return true
			}
			continue
		case markCallEnd:
			// The call's progress so far comes before its ToolFinish;
			// none after it.
			if m.flush(yield) {
				return true
			}
			m.calls[e.call] = false
		case markAsk:
			m.asked[e.step] = true
			m.open, m.index, m.started, m.shown, m.streamed = e.step, e.Event.(core.StepStart).Index, e.shown, false, false
			if e.shown && !yield(e.TurnEvent, nil) {
				return true
			}
			if m.flush(yield) {
				return true
			}
			continue
		case markText, markAnswer:
			if m.flush(yield) {
				return true
			}
			if e.step == m.open && e.mark == markText {
				if m.streamed {
					continue // the read got this text as it streamed
				}
				if e.shown && !m.restart(yield) {
					return true
				}
			}
			if e.mark == markAnswer && e.step == m.open {
				m.open = ""
			}
		}
		if e.shown && !yield(e.TurnEvent, nil) {
			return true
		}
	}
	return m.flush(yield)
}

// restart yields a StepStart of the open step, with Seq 0, unless the
// read yielded one since it last showed output of the step: what follows
// is the step's output from its start.
func (m *liveMerge) restart(yield func(TurnEvent, error) bool) bool {
	if m.started && !m.shown {
		return true
	}
	m.started, m.shown = true, false
	return yield(TurnEvent{Event: core.StepStart{RunID: m.turn, Index: m.index}}, nil)
}

// out yields ev, output of the open step.
func (m *liveMerge) out(ev core.Event, yield func(TurnEvent, error) bool) bool {
	m.shown = true
	return yield(TurnEvent{Event: ev}, nil)
}

// flush yields the live events of the open model call the hub holds for
// the read, dropping those of calls voided or answered; it leaves queued
// those of a call whose StepStart the read has not passed yet. A read
// that fell behind is given the call's output so far again.
func (m *liveMerge) flush(yield func(TurnEvent, error) bool) (stop bool) {
	for {
		var behind bool
		m.buf, behind = m.sub.take(m.buf[:0], m.known)
		for _, it := range m.buf {
			if it.call != "" {
				// A tool call's progress or its child run's event, while the read is between its
				// ToolStart and its ToolFinish; dropped otherwise.
				if m.calls[it.call] && !yield(TurnEvent{Event: it.ev}, nil) {
					return true
				}
				continue
			}
			if it.step != m.open {
				continue
			}
			switch {
			case it.begin:
				m.streamed = true
				if it.text != "" || it.reasoning != "" || !m.started || m.shown {
					if !m.restart(yield) {
						return true
					}
				}
				if it.reasoning != "" && !m.out(core.ReasoningDelta{RunID: m.turn, Text: it.reasoning}, yield) {
					return true
				}
				if it.text != "" && !m.out(core.TextDelta{RunID: m.turn, Text: it.text}, yield) {
					return true
				}
			case !m.streamed:
			default:
				if !m.out(it.ev, yield) {
					return true
				}
			}
		}
		if !behind {
			return false
		}
		m.streamed = false
		m.hub.resync(m.sub)
	}
}

// scan reads the session at stat at, in life at.Incarnation, and returns
// the turn's events in the records sc has not read yet, and whether the
// turn has ended. A turn the records hold needs no inbox read; else, like
// read, it reads the inbox and then the records again, so a message row
// a wake consumes between the two is in the records. A fold of another
// life is the session gone: ErrNotFound, as Follow pinned reports it.
func (t *Turn) scan(ctx context.Context, at journal.Stat, sc *eventScan) (evs []scanned, ended bool, err error) {
	s := t.s
	if err := s.use(); err != nil {
		return nil, false, err
	}
	var (
		rows  []journal.InboxRow
		known bool // the records hold the turn
		found = true
		head  uint64
	)
	read := func(v *engine.View) error {
		if err := engine.InLife(s.key, journal.Stat{Incarnation: v.Incarnation}, at.Incarnation); err != nil {
			return err
		}
		head = v.Head
		if tr := findTurn(v.State, t.id); tr != nil {
			known = true
			evs = sc.read(v, tr)
			ended = tr.Ended
			return nil
		}
		if rows == nil {
			return nil
		}
		var r turnRead
		r, found, _ = judge(s.key, v, rows, t.id, false)
		ended = found && r.state.Final()
		return nil
	}
	if err := s.viewAt(ctx, at, read); err != nil {
		return nil, false, err
	}
	if !known {
		if rows, err = s.st.views.Inbox(ctx, s.key, 0); err != nil {
			return nil, false, err
		}
		if rows == nil {
			rows = []journal.InboxRow{}
		}
		if err := s.view(ctx, read); err != nil {
			return nil, false, err
		}
	}
	if !found {
		return nil, false, errNoSuchTurn
	}
	if err := sc.check(head); err != nil {
		return nil, false, err
	}
	return evs, ended, nil
}

// check refuses, at the first scan, an After whose record lies outside
// the turn's records as the scan read them up to head: before the
// turn's first record, past its last, or past head.
func (sc *eventScan) check(head uint64) error {
	if sc.checked || sc.after == 0 {
		sc.checked = true
		return nil
	}
	sc.checked = true
	p := sc.after >> eventShift
	var why string
	switch {
	case p > head:
		why = fmt.Sprintf("past the session's last record %d", head)
	case !sc.started || p < sc.start:
		why = "before the turn's first record"
	case sc.ended && p > sc.end:
		why = fmt.Sprintf("past the turn's last record %d", sc.end)
	default:
		return nil
	}
	return recordedError{fmt.Sprintf("bad input: After(%d) names record %d, %s: pass the Seq of one of this turn's events", sc.after, p, why), ErrBadInput}
}

// eventScan rebuilds one turn's events from the session's records, in
// record order, as Events reads them: what it keeps is what the records
// up to next say, so every read of the same records yields the same
// events.
type eventScan struct {
	turn    string               // the turn's id: its run's RunID
	session string               // the session's id, for its subagents' turn ids
	after   uint64               // events at or below this Seq are not returned
	next    uint64               // the position of the next record to read; 0 before the first
	started bool                 // the turn's start is read
	ended   bool                 // the turn's end is read
	start   uint64               // the position of the turn's start, once read
	end     uint64               // the position of the turn's end, once read
	checked bool                 // After was checked against the records
	steps   int                  // model steps answered
	n       int64                // the run's Seq counter
	calls   map[string]*callScan // by tool step id
}

// callScan is one tool call of the turn as the scan has read it.
type callScan struct {
	call, name string
	started    bool // its ToolStart is yielded
	finished   bool
	// open is the approval the call waits on, its ToolApprovalRequested
	// yielded and no ToolApprovalDecided yet; zero: none.
	open engine.ApprovalRef
}

// scanned is one event a scan found: shown when it lies above After
// (yielded), and for a model call's events the call's model step id and
// the event's place in the step (a model call's events at or below After
// are kept, not shown, so the live events can be placed).
type scanned struct {
	TurnEvent
	shown bool
	step  string
	call  string // a ToolStart's or ToolFinish's call id
	mark  eventMark
}

// eventMark is a scanned event's place in a model step.
type eventMark uint8

const (
	markNone      eventMark = iota
	markAsk                 // the StepStart of a model call
	markText                // the whole text of the step's answer
	markAnswer              // the step's StepFinish
	markCallStart           // a tool call's ToolStart
	markCallEnd             // a tool call's ToolFinish
)

// read returns the events of v's records sc has not read, for turn tr:
// those above sc.after shown, and a model call's events and a tool
// call's ToolStart and ToolFinish at or below it too. The first read starts at the turn's first record
// (engine.Turn.StartSeq): no record before it is read.
func (sc *eventScan) read(v *engine.View, tr *engine.Turn) []scanned {
	if sc.next == 0 {
		sc.next = tr.StartSeq
	}
	var out []scanned
	for ; !sc.ended && sc.next <= v.Head && int(sc.next) <= len(v.Records); sc.next++ {
		r := v.Records[sc.next-1]
		for i, ev := range sc.record(v, tr, r) {
			seq := r.Seq<<eventShift | uint64(i)
			e := scanned{TurnEvent: TurnEvent{Seq: seq, Event: ev}, shown: seq > sc.after}
			if r.Kind == journal.KindModel {
				e.step = r.Step
				switch ev.(type) {
				case core.StepStart:
					e.mark = markAsk
				case core.TextDelta:
					e.mark = markText
				case core.StepFinish:
					e.mark = markAnswer
				}
			}
			switch c := ev.(type) {
			case core.ToolStart:
				e.call, e.mark = c.CallID, markCallStart
			case core.ToolFinish:
				e.call, e.mark = c.CallID, markCallEnd
			}
			if e.shown || e.mark != markNone {
				out = append(out, e)
			}
		}
	}
	return out
}

// record returns the events record r yields, in order.
func (sc *eventScan) record(v *engine.View, tr *engine.Turn, r journal.StoredRecord) []core.Event {
	if !sc.started {
		if r.Seq != tr.StartSeq {
			return nil
		}
		sc.started, sc.start = true, r.Seq
		if tr.Dropped {
			return nil
		}
		evs := []core.Event{core.RunStart{ID: sc.turn, Agent: engine.HeaderAgent(v.Header)}}
		for _, st := range tr.Steers {
			if st.Seq == r.Seq {
				evs = append(evs, sc.steered(st))
			}
		}
		return evs
	}
	end := r.Kind == journal.KindTurn && r.Phase == journal.PhaseEnd && headTurn(r) == sc.turn
	if end {
		sc.ended, sc.end = true, r.Seq
	}
	switch {
	case tr.Dropped:
		return nil
	case end:
		return []core.Event{core.RunFinish{RunID: sc.turn, Usage: engine.TurnUsage(v.State, tr), Steps: sc.steps}}
	case r.Kind == journal.KindModel && r.Phase == journal.PhaseIntent:
		return []core.Event{core.StepStart{RunID: sc.turn, Index: sc.steps}}
	case r.Kind == journal.KindModel && r.Phase == journal.PhaseResult:
		return sc.answered(tr, r)
	case r.Kind == journal.KindSteer && headTurn(r) == sc.turn:
		for _, st := range tr.Steers {
			if st.Seq == r.Seq {
				return []core.Event{sc.steered(st)}
			}
		}
		return nil
	case r.Step == "":
		return nil
	}
	evs := sc.decided(v, r)
	switch {
	case r.Kind == journal.KindWait:
		return append(evs, sc.requested(v, r)...)
	case r.Kind == journal.KindTool && r.Phase == journal.PhaseIntent, r.Kind == journal.KindChild && r.Phase == journal.PhaseIntent:
		return append(evs, sc.toolStart(r)...)
	}
	return append(evs, sc.toolFinish(v, r)...)
}

// answered is the events of model result r: the step's text, then its
// StepFinish.
func (sc *eventScan) answered(tr *engine.Turn, r journal.StoredRecord) []core.Event {
	for _, m := range tr.Models {
		if m.Seq != r.Seq {
			continue
		}
		var evs []core.Event
		if text := m.Response.Message.Text(); text != "" {
			evs = append(evs, core.TextDelta{RunID: sc.turn, Text: text})
		}
		evs = append(evs, core.StepFinish{RunID: sc.turn, Index: sc.steps, Reason: m.Response.StopReason, Usage: m.Response.Usage})
		sc.steps++
		return evs
	}
	return nil
}

// steered is the Steered event of steer st.
func (sc *eventScan) steered(st engine.Steer) core.Event {
	sc.n++
	return core.Steered{RunID: sc.turn, Seq: sc.n, Step: st.After, Messages: []core.Message{st.Input}}
}

// call is the call of the step record r names, from r's payload (a wait
// or an intent's) the first time the scan meets the step; nil when r's
// payload holds no call (an erased one).
func (sc *eventScan) call(r journal.StoredRecord) *callScan {
	if c := sc.calls[r.Step]; c != nil {
		return c
	}
	var p struct {
		Call string `json:"call"`
		Name string `json:"name"`
	}
	if json.Unmarshal(r.Payload.Inline, &p) != nil {
		return nil
	}
	if sc.calls == nil {
		sc.calls = map[string]*callScan{}
	}
	c := &callScan{call: p.Call, name: p.Name}
	sc.calls[r.Step] = c
	return c
}

// requested is the ToolApprovalRequested of the approval wait r opens,
// as core's run stream announces a call held for a person: its id, the
// call as it waits (an edit's new arguments), its quorum and expiry. A
// wait its own append approves at once (an edit where one approval
// suffices: the call's intent at the wait's rev is the next record), or
// one its tool's approval rule decided in the same append (ruleDecided),
// asks nobody and yields nothing, as core's run announces no call a rule
// decided.
func (sc *eventScan) requested(v *engine.View, r journal.StoredRecord) []core.Event {
	c := sc.call(r)
	if c == nil {
		return nil
	}
	if int(r.Seq) < len(v.Records) {
		if n := v.Records[r.Seq]; n.Step == r.Step && n.Phase == journal.PhaseIntent && n.Rev == r.Rev {
			return nil
		}
	}
	if ruleDecided(v, r) {
		return nil
	}
	var h journal.WaitHead
	if decodeHead(r.Head, &h) != nil {
		return nil
	}
	var p struct {
		Args json.RawMessage `json:"args"`
	}
	_ = json.Unmarshal(r.Payload.Inline, &p)
	c.open = engine.RefOf(journal.SessionKey{Namespace: v.Header.Namespace, ID: v.Header.ID}, h)
	sc.n++
	return []core.Event{core.ToolApprovalRequested{RunID: sc.turn, Seq: sc.n, ID: c.open.ID(),
		Call: core.ToolCallPart{ID: c.call, Name: c.name, Args: p.Args}, Approvers: h.Approvals(), AllowAlways: h.Always,
		ExpiresAt: r.At.Add(time.Duration(h.DeadlineMs) * time.Millisecond)}}
}

// ruleDecided reports a wait r that its call's approval rule settled in
// the same append, asking nobody: the rule's decision (Via ViaRule, or
// "approver" for the Approver of records written before weft 0.27)
// follows it and refuses the call, or approves it with the call's intent
// next (under a quorum above one a rule's approval is evidence, and a
// person is asked); or the rule's evidence (it asked for a person)
// follows it with the call's intent next, a session allow grant having
// decided.
func ruleDecided(v *engine.View, r journal.StoredRecord) bool {
	if int(r.Seq) >= len(v.Records) {
		return false
	}
	d := v.Records[r.Seq]
	var h journal.DecisionHead
	if d.Kind != journal.KindDecision || d.Step != r.Step || decodeHead(d.Head, &h) != nil || h.Via != ViaRule && h.Via != "approver" {
		return false
	}
	if h.Outcome == string(core.OutcomeDeny) {
		return true
	}
	if int(d.Seq) < len(v.Records) {
		n := v.Records[d.Seq]
		return n.Step == r.Step && n.Phase == journal.PhaseIntent && n.Rev == r.Rev
	}
	return false
}

// decided is the ToolApprovalDecided of the approval of r's call that r
// closes, read from the records as Info reads it: a decision applied, an
// expiry, the call's intent (an approval met), or the result of a turn's
// cancel. A tally toward a quorum closes nothing and yields nothing.
func (sc *eventScan) decided(v *engine.View, r journal.StoredRecord) []core.Event {
	c := sc.calls[r.Step]
	if c == nil || c.open.WaitID == "" {
		return nil
	}
	a, ok := engine.ApprovalOf(v, c.open)
	if !ok || a.ClosedAt != r.Seq {
		return nil
	}
	c.open = engine.ApprovalRef{}
	sc.n++
	return []core.Event{core.ToolApprovalDecided{RunID: sc.turn, Seq: sc.n, ID: a.Ref.ID(), CallID: c.call,
		Outcome: core.Outcome(a.Outcome), Actor: a.DecidedBy}}
}

// toolStart is the ToolStart of the call whose intent r is, once per
// call: when the call starts running, after its approval if it had one.
func (sc *eventScan) toolStart(r journal.StoredRecord) []core.Event {
	c := sc.call(r)
	if c == nil || c.started {
		return nil
	}
	var p struct {
		Args json.RawMessage `json:"args"`
	}
	if json.Unmarshal(r.Payload.Inline, &p) != nil {
		return nil
	}
	c.started = true
	sc.n++
	return []core.Event{core.ToolStart{RunID: sc.turn, Seq: sc.n, CallID: c.call, Name: c.name, Args: p.Args}}
}

// toolFinish is the ToolFinish of the call record r settles, when r is
// a result the model reads of a call this turn started: preceded by the
// subagent's RunFinish, nested, when r is a sync subagent's answer.
func (sc *eventScan) toolFinish(v *engine.View, r journal.StoredRecord) []core.Event {
	c := sc.calls[r.Step]
	ts := v.State.Steps[r.Step]
	if c == nil || c.finished || ts == nil {
		return nil
	}
	for _, res := range ts.Results {
		if res.Seq != r.Seq || res.Late || res.Status == journal.ToolInputRequired {
			continue
		}
		c.finished = true
		var evs []core.Event
		part := v.State.ResultPart(r.Step, res)
		if r.Kind == journal.KindChild && answeredBy(r) && !strings.HasPrefix(part.Content, engine.CodeSubagentGone) {
			if id, err := engine.ChildTurnID(sc.session, r.Step); err == nil {
				sc.n++
				evs = append(evs, core.Nested{RunID: sc.turn, Seq: sc.n, CallID: c.call, Event: core.RunFinish{RunID: id}})
			}
		}
		sc.n++
		return append(evs, core.ToolFinish{RunID: sc.turn, Seq: sc.n, CallID: c.call, Name: c.name, Content: part.Content, IsError: part.IsError})
	}
	return nil
}

// answeredBy reports a child result record the child's own answer
// made (its head names the inbox row): the child's turn ended, answered,
// failed or canceled. A result the parent wrote itself (a deadline's
// unknown, a child never created) names none.
func answeredBy(r journal.StoredRecord) bool {
	var h journal.ToolResultHead
	return decodeHead(r.Head, &h) == nil && h.InputID != ""
}

// headTurn is the turn id a turn or steer record's head names, "" when
// it names none.
func headTurn(r journal.StoredRecord) string {
	var h struct {
		TurnID string `json:"turn_id"`
	}
	if decodeHead(r.Head, &h) != nil {
		return ""
	}
	return h.TurnID
}

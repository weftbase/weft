package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/sentinel"
	"github.com/weftbase/weft/journal"
)

// Busy is the busy policy: what a message does when it reaches the writer
// while a turn is open (thread's Policy, ADR 0011 §4, ADR 0019). The
// message row carries it, so the writer applies it when it consumes the
// row, whoever sent it and whenever it lands. On a session with no open
// turn every policy starts the message's turn.
type Busy int

const (
	// BusyQueue holds the message for a turn of its own after the open
	// one: a turn queued record (J10). The default.
	BusyQueue Busy = iota
	// BusyReject refuses the message: Send returns ErrBusy and offers
	// nothing while a turn is open or another message waits to start
	// one. A reject row that reaches the writer while a turn is open
	// anyway (it raced the check) is evidence: it never starts a turn.
	BusyReject
	// BusySteer delivers the message into the open turn as a steer
	// record: the turn's next model call is shown it. The message's own
	// turn id then names no turn.
	BusySteer
	// BusyInterrupt cancels the open turn (a durable cancel: running
	// tools finish and are recorded, open waits and calls not started end
	// `canceled`, maybe-started ones `unknown`), then starts the
	// message's turn in the append that ends the canceled one, ahead of
	// any queued input.
	BusyInterrupt
	// BusyRollback is BusyInterrupt that also moves the session's leaf
	// back to before the canceled turn, in the same append (end, leaf,
	// the message's turn start), so the next turn's context leaves it
	// out; the canceled turn keeps its records on its own branch. A
	// rollback never hides an effect: when the turn wrote an intent for a
	// call that is not Safe, it runs as an interrupt, and the canceled
	// turn stays on the line: no leaf between its end and the next start.
	// The leaf, the next start and its close always fit: the message row
	// held their room (journal.OfferRoom).
	BusyRollback
)

var busyNames = [...]string{BusyQueue: "queue", BusyReject: "reject", BusySteer: "steer", BusyInterrupt: "interrupt", BusyRollback: "rollback"}

// String returns the policy's name, as a message row's head stores it.
func (b Busy) String() string {
	if b >= 0 && int(b) < len(busyNames) {
		return busyNames[b]
	}
	return "busy(" + strconv.Itoa(int(b)) + ")"
}

// parseBusy reads a message head's busy field; "" is BusyQueue. ok false:
// a name this engine does not know.
func parseBusy(name string) (b Busy, ok bool) {
	if name == "" {
		return BusyQueue, true
	}
	for i, n := range busyNames {
		if n == name {
			return Busy(i), true
		}
	}
	return 0, false
}

// Interrupts reports whether row is a message row whose busy policy
// cancels the session's open turn when a wake consumes it
// (BusyInterrupt, BusyRollback): until then that turn is about to end.
func Interrupts(row journal.InboxRow) bool {
	var h messageHead
	if row.Kind != RowMessage || decodeHead(row.Head, &h) != nil {
		return false
	}
	b, ok := parseBusy(h.Busy)
	return ok && (b == BusyInterrupt || b == BusyRollback)
}

// ErrBusy is Send's refusal under BusyReject: the session has an open
// turn, a queued input, or a message waiting to start a turn. Nothing is
// offered. Match with errors.Is.
var ErrBusy = sentinel.New("session is busy")

// SendAs is Send under busy for this one message, whatever the Inbox's
// own policy (thread's As). Under BusyReject the session is read and
// folded first, as a decision is (offerDecision): when it is busy, SendAs
// returns ErrBusy and offers nothing, unless the turn is this send's
// own (a repeat, which gets the first row: its turn open, queued, waiting
// as a row, or already started or ended). A repeat of a message the
// records show refused (State.Settled) offers nothing, after an import
// too, and returns its turn id with a zero row: the refusal is its one
// outcome. The same key with another message, or one the records settled
// otherwise (steered into another turn), is journal.ErrConflict. A read
// or fold error is returned as is. A policy outside the Busy constants is
// ErrInboxInput.
func (in Inbox) SendAs(ctx context.Context, k journal.SessionKey, from Sender, key string, msg core.Message, busy Busy) (turnID string, row journal.InboxRow, err error) {
	return in.SendValues(ctx, k, from, key, msg, nil, busy)
}

// SendValues is SendAs with values for the session's prompt, stored
// beside the message: they count from the run the message starts, or,
// steered into an open run, from the next one. nil or empty: none. The
// same key with other values is another message (journal.ErrConflict).
// Values of another type than text, a number, true, false or null, or
// over MaxValuesBytes, are ErrInboxInput and ErrPrompt, and nothing is
// offered.
func (in Inbox) SendValues(ctx context.Context, k journal.SessionKey, from Sender, key string, msg core.Message, values Values, busy Busy) (turnID string, row journal.InboxRow, err error) {
	if _, err := digest(RowMessage, from, key); err != nil {
		return "", journal.InboxRow{}, err // the sender is judged before the message
	}
	p, err := inputPayload(msg)
	if err != nil {
		return "", journal.InboxRow{}, err
	}
	if p, err = valuesPayload(p, values); err != nil {
		return "", journal.InboxRow{}, err
	}
	return in.sendPayload(ctx, k, from, key, p, busy)
}

// sendPayload is SendValues of the message row payload p.
func (in Inbox) sendPayload(ctx context.Context, k journal.SessionKey, from Sender, key string, p []byte, busy Busy) (turnID string, row journal.InboxRow, err error) {
	d, err := digest(RowMessage, from, key)
	if err != nil {
		return "", journal.InboxRow{}, err
	}
	if busy < 0 || int(busy) >= len(busyNames) {
		return "", journal.InboxRow{}, fmt.Errorf("%w: %v", ErrInboxInput, busy)
	}
	turnID = sendTurnID(d)
	if busy == BusyReject {
		refused, err := in.idle(ctx, k, turnID, p)
		if err != nil {
			return "", journal.InboxRow{}, err
		}
		if refused {
			return turnID, journal.InboxRow{}, nil
		}
	}
	h := messageHead{TurnID: turnID}
	if busy != BusyQueue {
		h.Busy = busy.String()
	}
	row, err = in.offer(ctx, k, from, RowMessage, d, "", 0, h, p)
	return turnID, row, err
}

// idle returns ErrBusy when the session has an open turn, a queued input
// or a message row waiting, other than turnID's own. refused reports
// that the records refused turnID's message (payload) already
// (refusedIn): nothing is to be offered.
func (in *Inbox) idle(ctx context.Context, k journal.SessionKey, turnID string, payload []byte) (refused bool, err error) {
	var own bool
	if err := in.view(ctx, k, func(v *View) (err error) {
		if refused, err = refusedIn(v, turnID, payload); refused || err != nil {
			return err
		}
		own, err = busyIn(v.State, turnID)
		return err
	}); err != nil || refused || own {
		return refused, err
	}
	pending, err := in.pending(ctx, k)
	if err != nil {
		return false, err
	}
	return false, busyRows(pending, turnID)
}

// refusedIn reports that the records settled turnID's message into no
// turn (State.Settled) by refusing it as busy (journal.NoteBusy): a
// repeat of that message, whose one outcome is the refusal. The record
// that settled it otherwise (a steer, another reason), or that holds
// another message than payload, is journal.ErrConflict: the key names
// another message.
func refusedIn(v *View, turnID string, payload []byte) (bool, error) {
	seq := v.State.Settled[turnID]
	if seq == 0 {
		return false, nil
	}
	conflict := fmt.Errorf("%w: message %s was settled as another message", journal.ErrConflict, turnID)
	if seq > uint64(len(v.Records)) || v.Records[seq-1].Seq != seq {
		return false, conflict
	}
	r := v.Records[seq-1]
	var h journal.NoteHead
	if r.Kind != journal.KindInbox || r.Phase != journal.PhaseNote || decodeHead(r.Head, &h) != nil ||
		h.Reason != journal.NoteBusy || !bytes.Equal(r.Payload.Inline, payload) {
		return false, conflict
	}
	return true, nil
}

// busyIn is idle's judgement of the fold: own reports a turnID the
// records already hold (a repeat whose row was consumed: its turn
// started, or ended), which is never busy, as the offer returns its
// first row; err is ErrBusy for a turn open or queued other than
// turnID. The message rows waiting are busyRows'.
func busyIn(s *State, turnID string) (own bool, err error) {
	if turnID != "" && s.started(turnID) {
		return true, nil
	}
	if t := s.open(); t != nil && t.ID != turnID {
		return false, fmt.Errorf("%w: turn %s is open", ErrBusy, t.ID)
	}
	return false, busyRows(s.Queued, turnID)
}

// busyRows returns ErrBusy for an input of pending that is not turnID's.
func busyRows(pending []Queued, turnID string) error {
	for _, q := range pending {
		if q.TurnID != turnID {
			return fmt.Errorf("%w: turn %s waits to start", ErrBusy, q.TurnID)
		}
	}
	return nil
}

// Queue returns what the session has accepted and not started, in the
// order it starts: the queued inputs of the fold (turn queued records),
// then the message rows still in the inbox (InputID is the row's seq). A
// steer recorded for a queued turn starts with it and is not listed. An
// erased session is journal.ErrErased; a store or fold error is returned
// as is.
func (in Inbox) Queue(ctx context.Context, k journal.SessionKey) ([]Queued, error) {
	var q []Queued
	if err := in.view(ctx, k, func(v *View) error {
		q = slices.Clone(v.State.Queued)
		for i := range q {
			q[i].Input = bytes.Clone(q[i].Input)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	pending, err := in.pending(ctx, k)
	if err != nil {
		return nil, err
	}
	return append(q, pending...), nil
}

// pending returns the message rows still in the session's inbox that
// decode, as Queued.
func (in Inbox) pending(ctx context.Context, k journal.SessionKey) ([]Queued, error) {
	rows, err := in.Store.Inbox(ctx, k, 0)
	if err != nil {
		return nil, err
	}
	return QueueOf(nil, rows), nil
}

// QueueOf is a session's queue: queued, its fold's queued turns
// (State.Queued, owned by the caller), then the message rows of its
// inbox rows that decode, in inbox order.
func QueueOf(queued []Queued, rows []journal.InboxRow) []Queued {
	for _, r := range rows {
		if r.Kind != RowMessage {
			continue
		}
		if id, _, ok := decodeMessage(r); ok {
			queued = append(queued, Queued{TurnID: id, InputID: inputID(r), Input: r.Payload, Actor: rowActor(r)})
		}
	}
	return queued
}

// view runs fn on the session's view (Views.View) through the Inbox's
// store: the fold under the session's header (FoldSession: in a fork,
// the copied decisions are evidence, as the wake folds them) and the
// records it holds. An erased session is journal.ErrErased (its payloads
// are gone, so it would not fold). fn copies out what the call needs and
// returns: the call decides, and offers, after it.
func (in *Inbox) view(ctx context.Context, k journal.SessionKey, fn func(*View) error) error {
	err := viewsOf(in.Store).viewFrom(ctx, k, in.Stat, fn)
	if err == nil {
		// The view refused a session this build cannot read: the
		// call's offer need not read a Stat for it (CheckReader).
		in.CheckReader = false
	}
	return err
}

// planBusy applies a message row's busy policy while turn t is open.
// turnID is the message's own turn.
func planBusy(s *State, x Exec, t *Turn, r journal.InboxRow, turnID string, b Busy) ([]Action, error) {
	switch b {
	case BusyReject:
		return []Action{{Kind: ActEvidence, Row: r, Note: journal.NoteBusy}}, nil
	case BusySteer:
		return []Action{{Kind: ActSteer, Row: r, TurnID: t.ID}}, nil
	case BusyInterrupt, BusyRollback:
		acts, err := planCancel(s, x, t, journal.InboxRow{})
		if err != nil {
			return nil, err
		}
		if a := &acts[len(acts)-1]; a.Kind == ActCancel {
			a.Row, a.Input = r, &Queued{TurnID: turnID, InputID: inputID(r), Input: r.Payload, Actor: rowActor(r)}
			if b == BusyRollback {
				rollback(s, t, a)
			}
		}
		return acts, nil
	}
	return []Action{{Kind: ActQueueInput, Row: r, TurnID: turnID}}, nil
}

// followUp returns the turn id of the follow-up a steer row starts when
// its turn has already ended (ADR 0019's deferred steer): followUpID of
// the row's dedupe digest and its target, the turn it steered.
func followUp(r journal.InboxRow) string {
	return followUpID(strings.TrimPrefix(r.DedupeKey, RowSteer+":"), r.Target)
}

// followUpID is "t:" and 32 hex of SHA-256 over "weft.followup.v1", a
// steer row's dedupe digest and the turn it steered, each followed by a
// zero byte: no message's turn id can equal it (another domain), and
// it names the steered turn, so a caller holding another turn and the
// same key finds no follow-up. Builds before weft 0.27 minted "t:" and
// the dedupe digest alone.
func followUpID(digest, target string) string {
	h := sha256.New()
	for _, f := range []string{"weft.followup.v1", digest, target} {
		h.Write([]byte(f))
		h.Write([]byte{0})
	}
	return "t:" + hex.EncodeToString(h.Sum(nil))[:32]
}

// sendTurnID is the turn id of the message row of dedupe digest d.
func sendTurnID(d string) string { return "t:" + d }

// SendTurnID is the turn id SendValues gives the message from sends
// under key: a caller finds an earlier send of the same key by it.
func SendTurnID(from Sender, key string) (string, error) {
	d, err := digest(RowMessage, from, key)
	if err != nil {
		return "", err
	}
	return sendTurnID(d), nil
}

// FollowUpTurnID is the turn id of the follow-up the steer of turnID
// that from sent under key starts should turnID have ended when the row
// is applied (followUp): the caller of a steer finds that turn by it.
func FollowUpTurnID(from Sender, key, turnID string) (string, error) {
	d, err := digest(RowSteer, from, key)
	if err != nil {
		return "", err
	}
	return followUpID(d, turnID), nil
}

// LegacyFollowUp returns the follow-up turn a build before weft 0.27
// started for the steer from sent under key, when s holds it and it
// can follow target: that build minted "t:" and the steer row's dedupe
// digest, with no target in it. The row's target is not stored, so what
// is checked is the order a follow-up of target has: target ended other
// than canceled before the turn started (or while it waits queued).
func LegacyFollowUp(s *State, from Sender, key, target string) (string, bool, error) {
	d, err := digest(RowSteer, from, key)
	if err != nil {
		return "", false, err
	}
	id := "t:" + d
	var end uint64
	for i := range s.Turns {
		if t := &s.Turns[i]; t.ID == target && t.Ended && t.Reason != EndCanceled {
			end = t.EndSeq
		}
	}
	if end == 0 {
		return "", false, nil
	}
	for i := range s.Turns {
		if t := &s.Turns[i]; t.ID == id {
			return id, t.StartSeq > end, nil
		}
	}
	return id, s.queued(id), nil
}

// ended reports a turn of the session that ended other than `canceled`:
// a steer for it starts a follow-up. A canceled turn's steers were
// dropped with it.
func (s *State) ended(turnID string) bool {
	for i := range s.Turns {
		if t := &s.Turns[i]; t.ID == turnID {
			return t.Ended && t.Reason != EndCanceled
		}
	}
	return false
}

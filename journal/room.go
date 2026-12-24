package journal

// The room arithmetic of a session's segment (J16; ADR 0034). The engine
// decides with it whether a turn may start, a model step may be asked
// and an answer may be recorded; the store rules judge an offer and an
// append with it (CheckOfferRoom, CheckBatchRoom). One copy, here, so a
// store never accepts a row the writer has no room to consume, and the
// room the writer holds for what it started is never given to a row.

// The offer kinds whose room CheckOfferRoom judges beyond the least a
// row takes. Kind stays an open set: any other kind needs room for one
// record.
const (
	// OfferMessage is a user message: it starts a turn, or waits as a
	// queued input for one.
	OfferMessage = "message"
	// OfferSteer is more input for a turn; a steer for a turn that has
	// ended starts a turn of its own, as a message does.
	OfferSteer = "steer"
	// OfferDecision answers an approval wait.
	OfferDecision = "decision"
	// OfferCancel cancels a turn. The segment's last record is kept for
	// a cancel of the open turn (CancelRoom).
	OfferCancel = "cancel"
	// OfferBranch moves the session's leaf: a leaf record, and with a
	// summary a branch summary beside it.
	OfferBranch = "branch"
)

// CancelRoom is the room the segment keeps for a cancel of the open
// turn: its last record. Every other row (a cancel naming another turn
// or none included) needs it left beyond its own room (CheckOfferRoom),
// and the engine leaves it when it grows the journal, so a cancel of the
// open turn is taken however full the segment is: it writes into the
// room the writer holds for the close (Batch.Reserve) and frees its
// record again. The store knows the open turn from the writer
// (Batch.OpenTurn).
const CancelRoom int64 = 1

// CloseRecords is the most records closing a turn takes after a model
// step of n calls: a cancel that consumes its row into a cancel record,
// writes each call's first record and a result for it, and ends the turn.
// The calls' own batch (first records, an `error` result per call over a
// count cap) and an adopt (the adopt record, first records, a denial
// each) are no larger. The engine records an answer only with this much
// room after its result, so a cancel that comes before anything else is
// appended always fits.
func CloseRecords(n int) int64 { return 2 + 2*int64(n) }

// StartRecords is the most `started` records the calls of a model step
// of n calls take: one per dispatch group, and a group starts at least
// one call. A step whose calls run takes its first records, these marks,
// a result each and the turn's end, one record fewer than a cancel after
// every mark would: CloseRecords(n) + StartRecords(n) covers both.
func StartRecords(n int) int64 { return int64(n) }

// StepRecords is the room a model step needs before the engine asks the
// model: its model intent, its result, and the close of a step with no
// calls (CloseRecords(0)).
func StepRecords() int64 { return 2 + CloseRecords(0) }

// TurnRecords is the room a turn start needs: the start and the close of
// a turn with no model step yet (CloseRecords(0): a cancel record and
// the end), so a turn that starts can always end, canceled or not. A
// model step needs more (StepRecords); a turn short of it ends before
// its model call.
func TurnRecords() int64 { return 1 + CloseRecords(0) }

// DecisionRecords is the room a decision needs to apply and close: the
// decision record, an "always" grant beside it, then the approved call's
// started mark (StartRecords(1)) and the close of one call
// (CloseRecords(1): the call's intent, a cancel record, its result and
// the turn's end). A deny, an edit or a resolve writes no more.
func DecisionRecords() int64 { return 2 + StartRecords(1) + CloseRecords(1) }

// OfferRoom is the room an offer of kind needs left in the segment, and
// holds there while it waits unconsumed (CheckOfferRoom): a message or a
// steer, the queued record it may become and the TurnRecords of the
// turn it starts; a decision, DecisionRecords; a branch, its two
// records; any other kind (a cancel, a late tool answer, a grant) one
// record, the least a row's consumption writes. What an open turn needs
// to close is never an offer's: the writer holds it (Batch.Reserve), so
// a cancel and an answer, which close what is held, need one record.
func OfferRoom(kind string) int64 {
	switch kind {
	case OfferMessage, OfferSteer:
		return 1 + TurnRecords()
	case OfferDecision:
		return DecisionRecords()
	case OfferBranch:
		return 2
	}
	return 1
}

// Room is what a session's segment holds: Head, its head seq; Reserve,
// the records the writer holds beyond it for what its journal started
// (the last Batch.Reserve); Held, the room its unconsumed rows hold (the
// sum of OfferRoom over their kinds); OpenTurn, the id of the turn the
// writer has open ("" for none: the last Batch.OpenTurn).
type Room struct {
	Head     uint64
	Reserve  int64
	Held     int64
	OpenTurn string
}

// Used is the segment's records counted against MaxSegmentRecords: the
// head seq, the reserve and the held room.
func (r Room) Used() int64 { return int64(r.Head) + r.Reserve + r.Held }

// CheckOfferRoom applies Offer's room rule (J10) to a new row of kind
// naming target (InboxMsg.Target) in a session holding r: unless the
// room left, MaxSegmentRecords − r.Used(), is at least OfferRoom(kind),
// and CancelRoom more for any row but a cancel of the open turn (kind
// OfferCancel, target r.OpenTurn), the offer is a segment_records
// *CapError and stores nothing. A session with no room left to consume
// a row never accepts one, so no wake loops on a row it cannot consume,
// and no row takes the room the writer holds to close its open turn. A
// cancel naming another turn, or none, is consumed into a record the
// reserve does not hold, so it needs room like any row. A repeated
// dedupe key adds no row and is not judged.
func CheckOfferRoom(r Room, kind, target string) error {
	need := OfferRoom(kind)
	if kind != OfferCancel || r.OpenTurn == "" || target != r.OpenTurn {
		need += CancelRoom
	}
	if err := CapSegmentRecords.Check(r.Used() + need); err != nil {
		return Errorf(err, "offer of kind %q needs room for %d records; the session holds %d records, the writer %d more and its unconsumed rows %d",
			kind, need, r.Head, r.Reserve, r.Held)
	}
	return nil
}

// CheckBatchRoom applies Append's room rule to a batch that takes a
// session from before to after (after.Reserve and after.OpenTurn the
// batch's Reserve and OpenTurn, after.Held what is left once its rows
// are consumed). A negative Reserve is ErrBadRecord, an OpenTurn over
// MaxOfferFieldBytes a *CapError. A batch that raises Used past
// MaxSegmentRecords is a segment_records *CapError and stores nothing:
// the writer grew its journal into room a row holds, a row offered while
// the writer did not see it. A batch that does not raise Used (it spends
// the reserve, or a consumed row's held room) is never refused by it.
func CheckBatchRoom(before, after Room) error {
	if after.Reserve < 0 {
		return Errorf(ErrBadRecord, "batch reserve %d", after.Reserve)
	}
	if err := CapOfferFieldBytes.Check(int64(len(after.OpenTurn))); err != nil {
		return Errorf(err, "batch open turn")
	}
	if after.Used() <= before.Used() {
		return nil
	}
	if err := CapSegmentRecords.Check(after.Used()); err != nil {
		return Errorf(err, "the batch leaves %d records, the writer holding %d more and unconsumed rows %d",
			after.Head, after.Reserve, after.Held)
	}
	return nil
}

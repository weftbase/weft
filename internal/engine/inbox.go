package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/sentinel"
	"github.com/weftbase/weft/journal"
)

// ErrInboxInput is an Inbox call refused before anything is offered: no
// sender, no key, no target, a decision step that is not a valid step
// id, or an input that is not a user message. Match with errors.Is.
var ErrInboxInput = sentinel.New("bad inbox input")

// Sender is a caller the host has authenticated: a user, an
// approver's front end, or the holder of a tool attempt (its assignment
// id). weft builds no auth: the host verifies the caller, then names it
// with Verified. The Inbox stamps it as the row's From; nothing in a
// row's head or payload sets From. The zero Sender is no sender.
//
// A session the engine speaks for (a child answering its parent, a
// parent offering its child the input or forwarding a cancel) is a
// sender of the reserved kind: its id is ReservedSenderPrefix and the
// session id. Only the engine mints one (sessionSender); a session id is
// not secret, so a host-verified caller must never be able to take it.
type Sender struct {
	id string
	// refused is why Verified's id is none (CheckSender); every Inbox call
	// refuses the sender with it.
	refused error
}

// ReservedSenderPrefix starts the id of every sender of the reserved
// kind: a session the engine speaks for (Sender). Verified refuses it.
const ReservedSenderPrefix = "weft:"

// ErrReservedSender is an Inbox call from a Sender that Verified was
// given an id of the reserved kind for (ReservedSenderPrefix): nothing
// is offered. It matches ErrInboxInput too.
var ErrReservedSender = fmt.Errorf("%w: the sender id prefix %q is reserved for sessions the engine speaks for", ErrInboxInput, ReservedSenderPrefix)

// Verified names a sender the host has verified. id is stored in every
// row the sender offers; it must hold no personal data the journal may
// not keep. An id CheckSender refuses is not minted: every Inbox call
// refuses the Sender with its error.
func Verified(id string) Sender {
	return Sender{id: id, refused: CheckSender(id)}
}

// CheckSender refuses an id no host-verified sender may have: one of the
// reserved kind (ErrReservedSender), or with a control character.
func CheckSender(id string) error {
	switch {
	case ReservedSender(id):
		return ErrReservedSender
	case strings.ContainsFunc(id, unicode.IsControl):
		return fmt.Errorf("%w: the sender id %q holds a control character", ErrInboxInput, id)
	}
	return nil
}

// ReservedSender reports an id of the reserved kind (ReservedSenderPrefix),
// or one that reads like it: in other letters, or after spaces.
func ReservedSender(id string) bool {
	id = strings.TrimLeftFunc(id, unicode.IsSpace)
	return len(id) >= len(ReservedSenderPrefix) && strings.EqualFold(id[:len(ReservedSenderPrefix)], ReservedSenderPrefix)
}

// sessionSender is the reserved-kind sender of session id: the engine
// speaking for that session (Sender).
func sessionSender(id string) Sender { return Sender{id: ReservedSenderPrefix + id} }

// Inbox is weft's API to a session's inbox (J10). Each call
// builds one row: its kind, its canonical head and its dedupe key
// are the Inbox's, its From is the Sender the host passed. A caller
// repeats a call safely with the same key: the store returns the first
// row, and the same key with other content (head, payload, target or
// attempt) is journal.ErrConflict. The
// key is the sender's own: two senders never share a row. Store errors
// are returned as the store gave them. The raw Store.Offer is not part
// of this API.
type Inbox struct {
	// Store is the session's store; a call that reads the session
	// reads it through a *Views (NewViews) when Store is one, and whole
	// otherwise.
	Store journal.Store
	// Busy is Send's busy policy (thread's BusyPolicy); the zero value is
	// BusyQueue. SendAs overrides it for one message.
	Busy Busy
	// Gen, when set, is the generation (Header.Gen) the caller knows the
	// session by: a row is offered only while the store's session is that
	// one, so a caller holding a session deleted and created again under
	// the same key never writes into the new one (journal.ErrNotFound).
	Gen string
	// CheckReader, when set, refuses a session this build cannot read
	// (Readable: journal.ErrSessionTooNew) before a row is offered: a
	// caller's write verb sets it. A call that reads the session first
	// (Label, Pin, Branch, a decision, …) is refused by that read, and its
	// offer reads no Stat of its own; one that does not (Send, SetInfo,
	// Custom, Grant, Revoke of a grant still in the inbox) reads one Stat
	// for it. Unset, as on the engine's own rows (a child's answer to its
	// parent), a row is offered whatever the session's min_reader: the
	// build that reads it applies it.
	CheckReader bool
	// Stat, when set, is the session's Stat the caller has just read: the
	// checks above and BusyReject's busy check use it in place of one of
	// their own. For one call.
	Stat *journal.Stat
	// Keyed says that the key is the caller's (RequestKey), who may offer
	// the row again, also after an export and import, which carries no
	// inbox: an offer of a steer or a session record is compared with the
	// record the key's row became (applied). Unset: the key is new.
	Keyed bool
}

// Send offers a user message (core.User, or core.UserParts for files),
// stored on core's message wire, under the Inbox's busy policy
// (SendAs). It starts a turn, or, when a turn is open, does what the
// policy says (Busy). The turn id is minted here, at ingress (J3), from
// the sender and key, so a repeat names the same turn; a Cancel or Steer
// names it. The key is a fresh random one per call, or RequestKey's for
// a caller's key, so the caller's retry, from any process, is the
// first row and names the first turn. A message whose role is not
// user is refused (ErrInboxInput).
func (in Inbox) Send(ctx context.Context, k journal.SessionKey, from Sender, key string, msg core.Message) (turnID string, row journal.InboxRow, err error) {
	return in.SendAs(ctx, k, from, key, msg, in.Busy)
}

// Steer offers a user message for the open turn turnID: the turn's next
// model call sees it after everything recorded so far (the contract
// names steer as an inbox row and no more; this is its smallest
// reading). A steer for a turn not started yet waits for it, like a
// cancel. One for a turn that has ended is a follow-up (ADR 0019's
// deferred steer): it starts a turn of its own, as a queued message
// does, unless that turn ended `canceled`, the session is a child
// session, or the steer comes from a reserved-kind sender. One for a canceled turn, a child's ended turn, or
// one that no message names, is kept as evidence. A message whose role is not user is refused
// (ErrInboxInput).
func (in Inbox) Steer(ctx context.Context, k journal.SessionKey, from Sender, key, turnID string, msg core.Message) (journal.InboxRow, error) {
	d, err := digest(RowSteer, from, key)
	if err != nil {
		return journal.InboxRow{}, err
	}
	if turnID == "" {
		return journal.InboxRow{}, fmt.Errorf("%w: steer names no turn", ErrInboxInput)
	}
	p, err := inputPayload(msg)
	if err != nil {
		return journal.InboxRow{}, err
	}
	return in.offer(ctx, k, from, RowSteer, d, turnID, 0, struct{}{}, p)
}

// inputPayload is a turn input on core's message wire; a role other than
// user is refused, as decodeInput would refuse it.
func inputPayload(msg core.Message) ([]byte, error) {
	if msg.Role != core.RoleUser {
		return nil, fmt.Errorf("%w: input role %q, want %q", ErrInboxInput, msg.Role, core.RoleUser)
	}
	return journal.Marshal(msg)
}

// Cancel offers a durable cancel of the turn turnID: a cancel before
// the turn starts applies when it starts.
func (in Inbox) Cancel(ctx context.Context, k journal.SessionKey, from Sender, key, turnID string) (journal.InboxRow, error) {
	return in.cancel(ctx, k, from, key, turnID, false)
}

// Drop is Cancel of a turn not started yet, marked as a drop: the cancel
// record keeps the mark (journal.CancelHead.Drop), and a turn it cancels
// before its first model step reads dropped (State.Dropped).
func (in Inbox) Drop(ctx context.Context, k journal.SessionKey, from Sender, key, turnID string) (journal.InboxRow, error) {
	return in.cancel(ctx, k, from, key, turnID, true)
}

// cancelRow is a cancel row's head: Drop marks Drop's, which the cancel
// record keeps (journal.CancelHead).
type cancelRow struct {
	Drop bool `json:"drop,omitempty"`
}

func (in Inbox) cancel(ctx context.Context, k journal.SessionKey, from Sender, key, turnID string, drop bool) (journal.InboxRow, error) {
	d, err := digest(RowCancel, from, key)
	if err != nil {
		return journal.InboxRow{}, err
	}
	if turnID == "" {
		return journal.InboxRow{}, fmt.Errorf("%w: cancel names no turn", ErrInboxInput)
	}
	return in.offer(ctx, k, from, RowCancel, d, turnID, 0, cancelRow{Drop: drop}, nil)
}

// Decision is an approver's answer to one approval wait: Step, WaitID,
// Rev and Commitment are the wait's (DecisionFor), Outcome is one of
// OutcomeApprove, OutcomeDeny, OutcomeEdit, OutcomeResolve and
// OutcomeResolveError.
type Decision struct {
	Step       string
	WaitID     string
	Rev        uint32
	Commitment string
	Outcome    string
	NotAfter   time.Time // zero: no signed expiry
	// Args are an edit's corrected arguments, a JSON object, offered in
	// form EditArgs gives them; required for OutcomeEdit, empty otherwise.
	Args json.RawMessage
	// Result is a resolve's result, JSON, recorded as the call's result
	// verbatim; required for OutcomeResolve and OutcomeResolveError,
	// empty otherwise.
	Result json.RawMessage
	// Reason is a deny's reason, shown to the model as "DENIED:
	// <reason>"; optional for OutcomeDeny, empty otherwise.
	Reason string
	// Always, on an approval, also grants the call's tool with its exact
	// arguments for the future (ApproveAlways): the worker writes the
	// grant in the decision's append when the approval applies. Set on
	// another outcome it is ErrInboxInput; on a wait that needs a quorum
	// above one, ErrAlwaysUnderQuorum (the grant could never apply), and
	// on one whose tool permits no standing approval ErrAlwaysNotAllowed. It
	// is in the signed tuple (J14).
	Always bool
	// Shown is the call the approval showed; it is signed with the
	// decision, and an unsigned one has no use for it.
	Shown Shown
}

// decisionRow is a decision row's head: the decision head the record
// keeps (Always included), and what the worker reads beside it: the
// approval class of rows offered before weft 0.27, which becomes the
// Kind of the record's Actor.
type decisionRow struct {
	journal.DecisionHead
	ApprovedBy string `json:"approved_by,omitempty"`
}

// DecisionFor is the Decision with outcome that answers w.
func DecisionFor(w *Wait, outcome string) Decision {
	return Decision{Step: w.Head.Step, WaitID: w.Head.WaitID, Rev: w.Head.Rev, Commitment: w.Head.Commitment, Outcome: outcome,
		Shown: shownOf(w, w.Head.Approvals())}
}

// Decide offers d. With sk, d is signed (SignDecision) and the worker
// applies it only if it binds the open wait and verifies. With the zero
// SigningKey, d is unsigned: the worker applies it, as its sender, only
// on a session without FlagRequireSigned, and only where one approval
// suffices (deny excepted, J14); Decide refuses it on a session with the
// flag, and as an approve, edit or resolve of a wait that needs more
// than one approval (ErrSignatureRequired). The caller's key is the dedupe
// key. Decide's refusals are SignDecision's (ErrInboxInput, an
// incomplete sk included) and offerDecision's.
//
// Cost: each call reads the session (Inbox.Store; through a Views, the
// records since its cached head) and, unsigned, looks up its header, to
// refuse a decision whose arguments changed (ErrArgsChanged) or that
// the session would never apply (ErrSignatureRequired) before it is
// offered.
func (in Inbox) Decide(ctx context.Context, k journal.SessionKey, from Sender, key string, d Decision, sk SigningKey) (journal.InboxRow, error) {
	dk, err := digest(RowDecision, from, key)
	if err != nil {
		return journal.InboxRow{}, err
	}
	var sd SignedDecision
	if sk.ID == "" && len(sk.Key) == 0 {
		sd, err = unsigned(ctx, k, d)
	} else {
		sd, err = SignDecision(ctx, sk, k, d)
	}
	if err != nil {
		return journal.InboxRow{}, err
	}
	return in.offerDecision(ctx, k, from, dk, sd)
}

// DecideSigned offers sd, a decision signed elsewhere (SignDecision):
// the inbox holds no key and does not verify it; the worker does, and
// keeps one that does not verify as evidence. The dedupe key is the
// signature, so the same signed decision offered again by the same
// sender is the first row: a replay never decides twice. Only when every
// record of it was kept because the worker could not verify the signature
// or one counted before it (a key or a weft version that worker did not
// have) is it a new row, keyed
// by the signature and the last such record; the caller verifies sd first,
// or each refusal lets one more row in. sd with no
// signature, for another session, with a step that is not a valid step
// id, Always on another outcome, or a payload Decide would not have
// offered for its outcome is ErrInboxInput; then offerDecision's
// refusals. Like Decide, each call reads the session for the
// ErrArgsChanged check.
func (in Inbox) DecideSigned(ctx context.Context, k journal.SessionKey, from Sender, sd SignedDecision) (journal.InboxRow, error) {
	if sd.Sig == nil || sd.Sig.Alg == "" || sd.Sig.KeyID == "" || sd.Sig.Value == "" {
		return journal.InboxRow{}, fmt.Errorf("%w: the decision carries no signature", ErrInboxInput)
	}
	dk, err := digest(RowDecision, from, "sig:"+sd.Sig.Value)
	if err != nil {
		return journal.InboxRow{}, err
	}
	if sd.Namespace != k.Namespace || sd.Session != k.ID {
		return journal.InboxRow{}, fmt.Errorf("%w: the decision is signed for session %q/%q", ErrInboxInput, sd.Namespace, sd.Session)
	}
	d := Decision{Step: sd.Step, WaitID: sd.WaitID, Rev: sd.Rev, Commitment: sd.Commitment, Outcome: sd.Outcome, Always: sd.Always}
	switch sd.Outcome {
	case OutcomeEdit:
		d.Args = sd.Payload
	case OutcomeResolve, OutcomeResolveError:
		d.Result = sd.Payload
	case OutcomeDeny:
		reason, ok := denyReason(sd.Payload)
		if !ok {
			return journal.InboxRow{}, fmt.Errorf("%w: a deny's payload is not a reason", ErrInboxInput)
		}
		d.Reason = reason
	}
	want, err := unsigned(ctx, k, d)
	if err != nil {
		return journal.InboxRow{}, err
	}
	if !bytes.Equal(want.Payload, sd.Payload) {
		return journal.InboxRow{}, fmt.Errorf("%w: a %q decision's payload is not in the form Decide offers", ErrInboxInput, sd.Outcome)
	}
	return in.offerDecision(ctx, k, from, dk, sd)
}

// offerDecision offers sd under the dedupe digest dk, unless sd is
// unsigned and the session's header carries FlagRequireSigned
// (ErrSignatureRequired), the step's current wait has another rev or
// commitment than sd binds (ErrArgsChanged), sd is unsigned, not a deny,
// and the wait needs a quorum above one (ErrSignatureRequired: only
// signed approvals count, J14), or sd asks Always of a wait
// that needs a quorum above one (ErrAlwaysUnderQuorum) or whose tool does
// not permit it (ErrAlwaysNotAllowed): the header and the session
// are read, and the session folded, for it; an erased session is
// journal.ErrErased, a read or fold error is returned as is. A decision
// the session already records skips the wait checks: it is a
// redelivery, the wait has moved on because it applied (an edit's next
// rev), and the offer returns the first row. A signed decision is
// recorded when a record carries its signature and answered it for good
// (RecordedIn; one a worker could not verify gets a new row); an unsigned
// one when a record holds the same decision from the same sender
// (recordedFrom). Either way the store's dedupe gives the same sender's
// same key its first row, and a row offered under another key or by
// another sender is kept as evidence by the worker (the wait it binds is
// closed), never applied twice. A step with
// no wait is left to the worker, which keeps
// such a decision as evidence, as it keeps an unsigned row offered past
// this check on a RequireSigned session.
func (in Inbox) offerDecision(ctx context.Context, k journal.SessionKey, from Sender, dk string, sd SignedDecision) (journal.InboxRow, error) {
	if sd.Sig == nil {
		h, err := journal.ReadHeader(ctx, in.Store, k)
		if err != nil {
			return journal.InboxRow{}, err
		}
		if RequiresSigned(h) {
			return journal.InboxRow{}, fmt.Errorf("%w: session %q/%q requires signed decisions", ErrSignatureRequired, k.Namespace, k.ID)
		}
	}
	if err := in.view(ctx, k, func(v *View) error {
		ts := v.State.Steps[sd.Step]
		_, again, recorded := sd.recordIn(v.Records)
		if again > 0 {
			var err error
			if dk, err = digest(RowDecision, from, fmt.Sprintf("sig-after:%d:%s", again, sd.Sig.Value)); err != nil {
				return err
			}
		}
		if ts == nil || ts.Wait == nil || recorded || sd.recordedFrom(v.Records, from) {
			return nil
		}
		if ts.Wait.Head.Rev != sd.Rev || ts.Wait.Head.Commitment != sd.Commitment {
			return fmt.Errorf("%w: step %s is at rev %d", ErrArgsChanged, sd.Step, ts.Wait.Head.Rev)
		}
		if sd.Always && ts.Wait.Head.Approvals() > 1 {
			return fmt.Errorf("%w: step %s needs %d approvals", ErrAlwaysUnderQuorum, sd.Step, ts.Wait.Head.Approvals())
		}
		if sd.Always && !ts.Wait.Head.Always {
			return fmt.Errorf("%w: "+AlwaysNotAllowed, ErrAlwaysNotAllowed, ts.Wait.Name)
		}
		if sd.Sig == nil && sd.Outcome != OutcomeDeny && ts.Wait.Head.Approvals() > 1 {
			// Only signed approvals count toward a quorum (J14): an
			// unsigned one could never decide the wait.
			return fmt.Errorf("%w: step %s needs %d signed approvals", ErrSignatureRequired, sd.Step, ts.Wait.Head.Approvals())
		}
		return nil
	}); err != nil {
		return journal.InboxRow{}, err
	}
	return in.offer(ctx, k, from, RowDecision, dk, sd.Step, 0, sd.head(), sd.Payload)
}

// decisionPayload is d's row payload: Args for an edit, Result for a
// resolve, the reason for a deny that has one, none otherwise.
func decisionPayload(d Decision) ([]byte, error) {
	want, other, name := d.Args, d.Result, "args"
	switch d.Outcome {
	case OutcomeEdit:
	case OutcomeResolve, OutcomeResolveError:
		want, other, name = d.Result, d.Args, "result"
	default:
		if len(d.Args) > 0 || len(d.Result) > 0 || (d.Reason != "" && d.Outcome != OutcomeDeny) {
			return nil, fmt.Errorf("%w: a %q decision carries no args, result or reason", ErrInboxInput, d.Outcome)
		}
		if d.Reason == "" {
			return nil, nil
		}
		b, err := journal.Marshal(denyPayload{Reason: d.Reason})
		if err != nil {
			return nil, err
		}
		return journal.Canonicalize(b)
	}
	if len(other) > 0 || d.Reason != "" || !json.Valid(want) {
		return nil, fmt.Errorf("%w: a %q decision needs JSON %s and nothing else", ErrInboxInput, d.Outcome, name)
	}
	if d.Outcome == OutcomeEdit {
		args, err := EditArgs(want)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInboxInput, err)
		}
		return args, nil
	}
	return want, nil
}

// denyPayload is the payload of a deny with a reason.
type denyPayload struct {
	Reason string `json:"reason"`
}

// denyReason reads a deny's payload: none (reason "") or a canonical
// {"reason"} object with a non-empty reason, as Decide offers it. ok
// false: anything else.
func denyReason(p []byte) (reason string, ok bool) {
	if len(p) == 0 {
		return "", true
	}
	dec := json.NewDecoder(bytes.NewReader(p))
	dec.DisallowUnknownFields()
	var dp denyPayload
	if dec.Decode(&dp) != nil || dp.Reason == "" {
		return "", false
	}
	c, err := journal.Canonicalize(p)
	return dp.Reason, err == nil && bytes.Equal(c, p)
}

// EditArgs is the one form an edit's arguments are offered, signed and
// stored in: canonical (journal.Canonicalize) when they have such a form,
// which every edit offered before weft 0.28.1 has. That form holds
// integers only, so an object with another number (7.50, 1e2) is kept as
// written, less its insignificant spaces. Anything but a JSON object, and
// one no canonical form allows for another reason (a key twice, invalid
// UTF-8), is an error.
func EditArgs(raw []byte) ([]byte, error) {
	c, err := journal.Canonicalize(raw)
	if err != nil {
		if !json.Valid(raw) {
			return nil, err
		}
		if _, err := journal.Canonicalize(zeroNumbers(raw)); err != nil {
			return nil, err
		}
		var b bytes.Buffer
		if err := json.Compact(&b, raw); err != nil {
			return nil, err
		}
		c = b.Bytes()
	}
	if len(c) == 0 || c[0] != '{' {
		return nil, errors.New("edit arguments are not a JSON object")
	}
	return c, nil
}

// zeroNumbers is raw, valid JSON, with every number written 0.
func zeroNumbers(raw []byte) []byte {
	out := make([]byte, 0, len(raw))
	quoted := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		switch {
		case quoted && c == '\\':
			out = append(out, c)
			i++
			c = raw[i]
		case c == '"':
			quoted = !quoted
		case !quoted && (c == '-' || '0' <= c && c <= '9'):
			for i+1 < len(raw) && bytes.IndexByte([]byte("+-.0123456789Ee"), raw[i+1]) >= 0 {
				i++
			}
			c = '0'
		}
		out = append(out, c)
	}
	return out
}

// Answer offers a tool answer for (step, attempt) from holder, the
// assignment id the host verified: a worker that lost its lease, or
// another worker or FaaS invocation (J10, A4). The engine applies it only
// if holder is that attempt's holder; otherwise it is evidence. status ""
// or journal.ToolOK means ok. One holder answers an attempt once: a repeat returns the
// first row, another answer is journal.ErrConflict.
func (in Inbox) Answer(ctx context.Context, k journal.SessionKey, holder Sender, step string, attempt uint32, status string, payload []byte) (journal.InboxRow, error) {
	return in.answer(ctx, k, holder, step, attempt, status, payload, nil)
}

// answer is Answer of a child session, whose run spent spent.
func (in Inbox) answer(ctx context.Context, k journal.SessionKey, holder Sender, step string, attempt uint32, status string, payload []byte, spent *journal.Usage) (journal.InboxRow, error) {
	d, err := digest(RowToolResult, holder, step+"/"+strconv.FormatUint(uint64(attempt), 10))
	if err != nil {
		return journal.InboxRow{}, err
	}
	if step == "" {
		return journal.InboxRow{}, fmt.Errorf("%w: answer names no step", ErrInboxInput)
	}
	if status == journal.ToolOK {
		status = "" // one form per answer, so a repeat is the first row
	}
	h := ResultRowHead{Status: status}
	if spent != nil {
		if h.ChildUsage, err = journal.Marshal(spent); err != nil {
			return journal.InboxRow{}, err
		}
	}
	return in.offer(ctx, k, holder, RowToolResult, d, step, attempt, h, orNull(payload))
}

// messageHead is the head of a message row: its turn and, unless it is
// BusyQueue, its busy policy.
type messageHead struct {
	TurnID string `json:"turn_id"`
	Busy   string `json:"busy,omitempty"`
}

// Recreated is the error of a caller that knows session k by a
// generation the store no longer holds: k was deleted and created again
// (journal.ErrNotFound).
func Recreated(k journal.SessionKey) error {
	return journal.Errorf(journal.ErrNotFound, "%q/%q: deleted and created again", k.Namespace, k.ID)
}

// offer builds the row, with head in canonical form, and offers it,
// once the session's Stat passes the checks Gen and CheckReader ask for.
func (in Inbox) offer(ctx context.Context, k journal.SessionKey, from Sender, kind, dedupe, target string, attempt uint32, head any, payload []byte) (journal.InboxRow, error) {
	h, err := journal.CanonicalHead(head)
	if err != nil {
		return journal.InboxRow{}, err
	}
	if in.Gen != "" || in.CheckReader {
		var st journal.Stat
		if in.Stat != nil {
			st = *in.Stat
		} else if st, err = in.Store.Stat(ctx, k); err != nil {
			return journal.InboxRow{}, err
		}
		if in.CheckReader {
			if err := Readable(st); err != nil {
				return journal.InboxRow{}, err
			}
		}
		if in.Gen != "" && st.Gen != in.Gen {
			return journal.InboxRow{}, Recreated(k)
		}
	}
	if in.Keyed {
		if row, ok, err := in.applied(ctx, k, kind, kind+":"+dedupe, target, h, payload); ok || err != nil {
			return row, err
		}
	}
	row, err := in.Store.Offer(ctx, k, journal.InboxMsg{Kind: kind, DedupeKey: kind + ":" + dedupe, From: from.id,
		Target: target, Attempt: attempt, Head: h, Payload: payload})
	if err == nil && (row.Target != target || row.Attempt != attempt) {
		// A store judges a repeated key by head and payload: a row the
		// key holds for another target (another turn, grant, record or
		// step) is the key reused with other content.
		return journal.InboxRow{}, journal.Errorf(journal.ErrConflict, "dedupe key %q offered with another target", kind+":"+dedupe)
	}
	return row, err
}

// applied looks for the record that a row under dedupeKey became, whose id
// derives from the key (rowRecordID; no other kind of row has one): with
// what is offered now it is the first row (ok), with anything else
// journal.ErrConflict, as the store answers while it holds the row.
func (in *Inbox) applied(ctx context.Context, k journal.SessionKey, kind, dedupeKey, target string, head json.RawMessage, payload []byte) (row journal.InboxRow, ok bool, err error) {
	switch kind {
	case RowSteer, RowLabel, RowInfo, RowCustom, RowCustomMessage, RowPin:
	default:
		return row, false, nil
	}
	// One head for every kind: the fields of the others are absent.
	type names struct {
		TurnID string `json:"turn_id"`
		Target string `json:"target"`
		Kind   string `json:"kind"`
	}
	var seq uint64
	same := false
	if err := in.view(ctx, k, func(v *View) error {
		if seq = v.State.nodes[rowRecordID(dedupeKey)].seq; seq == 0 {
			return nil
		}
		r := v.Records[seq-1]
		var was, now names
		same = json.Unmarshal(r.Head, &was) == nil && json.Unmarshal(head, &now) == nil &&
			was.TurnID+was.Target == target && was.Kind == now.Kind && (kind == RowPin || bytes.Equal(r.Payload.Inline, payload))
		return nil
	}); err != nil || seq == 0 {
		return row, false, err
	}
	if !same {
		return row, false, journal.Errorf(journal.ErrConflict, "dedupe key %q offered with other content", dedupeKey)
	}
	return journal.InboxRow{InboxMsg: journal.InboxMsg{Kind: kind, DedupeKey: dedupeKey, Target: target}, ConsumedBy: seq}, true, nil
}

// MaxIdempotencyKeyBytes caps a caller's key (RequestKey), as
// journal.MaxSessionIDBytes caps a session id.
const MaxIdempotencyKeyBytes = journal.MaxSessionIDBytes

// RequestKey is the row key of a caller's key (thread's IdempotencyKey)
// in session k: "req:" and 32 hex of SHA-256 over the session key
// (namespace and id) and the caller's key, so it never equals a minted
// random key or a derived one ("cancel:", "revoke:"), and a fork's keys
// never mint its origin's turn ids (a fork copies the origin's turns:
// the same key in the fork is a new message there). The key is 1 to
// MaxIdempotencyKeyBytes bytes of [A-Za-z0-9._:-] starting with [A-Za-z0-9],
// a session id's rule (journal.ValidSessionID); anything else is
// ErrInboxInput. The key is never stored: the row's dedupe key and the
// turn id are digests over this one (digest), so it may be any opaque
// token the caller keeps, but no personal data.
func RequestKey(k journal.SessionKey, id string) (string, error) {
	if err := journal.ValidSessionID(id); err != nil {
		return "", fmt.Errorf("%w: key, under the session id rule: %v", ErrInboxInput, err)
	}
	h := sha256.New()
	for _, f := range []string{"weft.request.v1", k.Namespace, k.ID, id} {
		h.Write([]byte(f))
		h.Write([]byte{0})
	}
	return "req:" + hex.EncodeToString(h.Sum(nil))[:32], nil
}

// digest is 32 hex of SHA-256 over the row kind, the sender and the
// caller's key: the sender's own dedupe key for the call.
func digest(kind string, from Sender, key string) (string, error) {
	switch {
	case from.refused != nil:
		return "", from.refused
	case from.id == "":
		return "", fmt.Errorf("%w: no sender", ErrInboxInput)
	case key == "":
		return "", fmt.Errorf("%w: no key", ErrInboxInput)
	}
	h := sha256.New()
	for _, f := range []string{"weft.inbox.v1", kind, from.id, key} {
		h.Write([]byte(f))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:32], nil
}

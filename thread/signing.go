package thread

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// A Keyring holds the approver keys a Storage verifies signed decisions
// under (ApproverKeys), by id (ADR 0021 §3). It verifies only: an
// approver signs with its own ApproverKey. The keys are symmetric, so
// any process holding one can sign under it, and a signature
// authenticates a decision to the host, not to a third party. Rotation
// is a ring that holds the old keys and the new: decisions signed with
// either verify, and removing a key stops its decisions applying. An
// approval that key already gave no longer counts either, for a call that
// needs signed approvals and did not run yet: Deny the approval, Edit it (a
// new approval opens and every approver decides again), or cancel the turn. On
// a session under RequireSignedDecisions it also stops the grants its
// "approve always" minted: their calls ask a person again.
type Keyring struct {
	keys map[string][]byte
}

// ApproverKey is one approver's signing key: an id, which names the
// approver in a quorum (ToolApproval.Approved), and the secret bytes. A
// Keyring holds the same keys to verify. Sign and SignApproveAlways are
// pure: they read no store and need no Storage, so an approver service
// holding only its key signs a decision over a ToolApproval it was sent.
type ApproverKey struct {
	ID     string
	Secret []byte
}

// NewKeyring builds a ring from keys: at least one, ids unique and
// non-empty, secrets non-empty; anything else is an error matching
// ErrBadInput.
func NewKeyring(keys ...ApproverKey) (*Keyring, error) {
	if len(keys) == 0 {
		return nil, errorf("thread: keyring: %w: no keys", ErrBadInput)
	}
	r := &Keyring{keys: map[string][]byte{}}
	for _, k := range keys {
		switch {
		case k.ID == "" || len(k.Secret) == 0:
			return nil, errorf("thread: keyring: %w: key %q has no id or no secret", ErrBadInput, k.ID)
		case r.keys[k.ID] != nil:
			return nil, errorf("thread: keyring: %w: key %q twice", ErrBadInput, k.ID)
		}
		r.keys[k.ID] = append([]byte(nil), k.Secret...)
	}
	if err := engine.Keyring(r.keys).Validate(); err != nil {
		return nil, errorf("thread: keyring: %w: %w", ErrBadInput, err)
	}
	return r, nil
}

func (r *Keyring) engine() engine.Keyring { return maps.Clone(r.keys) }

// SignedDecision is a person's decision on one approval, signed with
// their ApproverKey (ApproverKey.Sign), as it crosses a process
// boundary: from an approver service that holds the key to the process
// that holds the Storage, which offers it with Submit. The signature
// binds the approval it answers (its session, call, argument revision
// and the commitment over those arguments, all carried by ApprovalID),
// the call as it was shown (the tool's name, the arguments, how many
// approvers it needs), the outcome, Always and the payload; the Actor
// that submits it is not bound. The worker verifies it again before it
// applies it and before the call runs, over the call it is about to run,
// so neither a tampered decision nor a call changed in the store after it
// was shown decides anything. The same signed decision offered again is
// the same row: it never decides twice. One that a Worker took without
// the key to verify it decided nothing: Submit offers it again.
//
// Payload is the decision's payload exactly (an edit's
// arguments, a resolve's result, a deny's {"reason"}); it is base64 in
// JSON, so no encoder can alter the signed bytes.
type SignedDecision struct {
	ApprovalID string       `json:"approval_id"`
	Outcome    core.Outcome `json:"outcome"`
	// Always is SignApproveAlways's: approve and grant the tool with the
	// call's exact arguments.
	Always  bool   `json:"always,omitempty"`
	KeyID   string `json:"key_id"`
	Payload []byte `json:"payload,omitempty"`
	// Scheme is what the signature covers: 2, the only one this weft makes
	// and takes. A decision without it was signed by a weft before 0.29,
	// whose signature did not hold the call: Submit refuses it, and it must
	// be signed again.
	Scheme int `json:"scheme"`
	// Sig is the signature, hex.
	Sig string `json:"sig"`
}

// signScheme is the signature scheme of SignedDecision.Scheme: the tuple
// with the call as shown (engine.SigAlgHMAC).
const signScheme = 2

// engine is sd as the engine verifies and offers it, over the approval
// r names and the call its wait w shows in the store.
func (sd SignedDecision) engine(r engine.ApprovalRef, w *engine.Wait) engine.SignedDecision {
	return engine.SignedDecision{Namespace: r.Session.Namespace, Session: r.Session.ID, Step: r.Step, WaitID: r.WaitID, Rev: r.Rev,
		Commitment: r.Commitment, Outcome: string(sd.Outcome), Always: sd.Always, Payload: sd.Payload,
		Shown: engine.DecisionFor(w, string(sd.Outcome)).Shown,
		Sig:   &journal.Sig{Alg: engine.SigAlgHMAC, KeyID: sd.KeyID, Value: sd.Sig}}
}

// Sign signs d, a person's answer to approval a, as this key. d must
// answer a's call (its call ID is a.Call.ID): any other, or an edit
// whose arguments are not a JSON object, is an error matching
// weft.ErrInvalidDecision and ErrBadInput; a malformed a.ID, or an a that
// shows no call (no a.Call.Name), is ErrBadInput alone. It reads a.ID,
// a.Call, a.Approvers and d, and no store.
//
// It signs what a shows: the tool, its arguments and how many approvers
// the call needs. If the stored call is another one, because a relay or
// somebody who can write the store showed the signer something else, the
// signature does not verify and the call does not run. So pass a as it
// was shown to the person. It may have been parsed and printed as JSON
// again on the way: spaces, the order of keys and the spelling of a
// number (7.50 or 7.5) do not count, its value and every text do. A
// number JavaScript cannot hold (an integer above 2^53) comes back
// changed from JSON.parse, so pass such arguments on as they came.
func (k ApproverKey) Sign(a ToolApproval, d core.Decision) (SignedDecision, error) {
	callID, outcome, text, args := seam.DecisionOf(d)
	if callID != a.Call.ID {
		return SignedDecision{}, errorf("thread: sign: %w", invalidDecision(fmt.Errorf("the decision answers call %q, the approval's call is %q", callID, a.Call.ID)))
	}
	return k.sign(a, outcome, text, args, false)
}

// SignApproveAlways signs "approve, and grant the tool with these exact
// arguments" (ToolApprovalHandle.ApproveAlways) for approval a, as this
// key. It does not look at a.AllowAlways: Submit does.
func (k ApproverKey) SignApproveAlways(a ToolApproval) (SignedDecision, error) {
	return k.sign(a, core.OutcomeApprove, "", nil, true)
}

func (k ApproverKey) sign(a ToolApproval, outcome core.Outcome, text string, args []byte, always bool) (SignedDecision, error) {
	if k.ID == "" || len(k.Secret) == 0 {
		return SignedDecision{}, errorf("thread: sign: %w: the key has no id or no secret", ErrBadInput)
	}
	r, err := parseApprovalID(a.ID)
	if err != nil {
		return SignedDecision{}, errorf("thread: sign: %w", err)
	}
	if a.Call.Name == "" {
		return SignedDecision{}, errorf("thread: sign: %w: the approval shows no call: pass it as Info or Result.ToolApprovals returned it", ErrBadInput)
	}
	d, err := engineDecision(r, outcome, text, args)
	if err != nil {
		return SignedDecision{}, errorf("thread: sign: %w", err)
	}
	d.Always, d.Shown = always, engine.Shown{Tool: a.Call.Name, Args: a.Call.Args, Quorum: a.Approvers}
	sd, err := engine.SignDecision(context.Background(), engine.SigningKey{ID: k.ID, Key: k.Secret}, r.Session, d)
	if err != nil {
		return SignedDecision{}, errorf("thread: sign: %w", invalidDecision(err))
	}
	return SignedDecision{ApprovalID: a.ID, Outcome: outcome, Always: always, KeyID: k.ID, Payload: sd.Payload, Scheme: signScheme, Sig: sd.Sig.Value}, nil
}

// Submit offers sd, a decision signed elsewhere (ApproverKey.Sign), for
// the handle's approval. It verifies sd under the Storage's keyring
// (ApproverKeys), over the call as the store holds it, before anything is
// offered: a Storage with none, a key
// the ring does not hold (ErrUnknownKey), a signature that does not
// match what it signs, or one of another scheme (SignedDecision.Scheme:
// sign the approval again) is ErrBadSignature. sd for another approval than
// the handle's is an error matching weft.ErrInvalidDecision and
// ErrBadInput. Then it is offered as the other verbs offer an answer,
// with their rules: one row, a retry the same row (the row is keyed by
// the signature), except that a decision a Worker took and could not
// verify (it did not have the key yet, nor that of an approver counted
// before, or runs an older weft) is offered once more, as a new row, each time it is submitted after that;
// ErrApprovalClosed once the approval's close is
// recorded, ErrAlwaysUnderQuorum for an approve-always under a quorum,
// ErrAlwaysNotAllowed for one of a tool that does not permit it.
// Under a quorum each key counts once.
func (h *ToolApprovalHandle) Submit(ctx context.Context, sd SignedDecision, opts ...DecideOption) error {
	return h.fail("submit", h.submit(ctx, sd, opts))
}

// errOldSignature is a decision signed under a scheme this weft does not
// take.
var errOldSignature = fmt.Errorf("%w: it was signed by another weft version: sign the approval again", ErrBadSignature)

func (h *ToolApprovalHandle) submit(ctx context.Context, sd SignedDecision, opts []DecideOption) error {
	c, err := h.st.decideOptions(opts)
	if err != nil {
		return err
	}
	r, err := h.ref()
	if err != nil {
		return err
	}
	if sd.ApprovalID != h.id {
		return invalidDecision(errors.New("the signed decision answers another approval"))
	}
	s := h.st.Session(r.Session)
	if err := s.write(); err != nil {
		return err
	}
	switch {
	case h.st.approvers == nil:
		return fmt.Errorf("%w: the Storage has no approver keys to verify it under (ApproverKeys)", ErrBadSignature)
	case h.st.approvers.keys[sd.KeyID] == nil:
		return fmt.Errorf("%w: %q", ErrUnknownKey, sd.KeyID)
	}
	var (
		esd   engine.SignedDecision
		a     engine.ApprovalInfo
		head  uint64
		retry *error
	)
	if err := h.view(ctx, r, func(v *engine.View, ai engine.ApprovalInfo) error {
		a, head, esd = ai, v.Head, sd.engine(r, &ai.Wait)
		switch {
		case sd.Scheme != signScheme:
			return errOldSignature
		case !engine.VerifyDecision(h.st.approvers.engine(), esd):
			return ErrBadSignature
		}
		if rec, ok := engine.AnsweredSigned(v, esd, h.st.approvers.engine()); ok {
			err := h.retried(s, v, ai, rec, c)
			retry = &err
		}
		return nil
	}); err != nil {
		return err
	}
	if retry != nil {
		return *retry
	}
	if err := closedRefusal(a); err != nil {
		return err
	}
	row, err := s.inbox().DecideSigned(ctx, r.Session, engine.Verified(string(c.actor)), esd)
	if err != nil {
		return inboxError(err)
	}
	return h.after(ctx, s, a, row, head, c)
}

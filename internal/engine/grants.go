package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/internal/sentinel"
	"github.com/weftbase/weft/journal"
)

// Session grants and the decision chain (ADR 0021 §2, §4; kinds
// grant, grant_revoked; J15). A call goes through the chain before it
// runs or parks, and any deny beats any allow (a grant made later
// decides future calls; an open wait is decided by its own decisions):
// a session deny grant (Plan, on the fold), for a call to any tool;
// then the tool's approval rule (Tool.Rule); then, for a call the rule
// leaves to a person (or a tool with no rule that needs approval), a
// session allow grant; a call none of them decides parks with a wait.
// The rule is asked by the executor while it writes the call's first
// records, since Plan does no I/O.

// Decision channels (DecisionHead.Via, GrantHead.Via, AuditEntry.Via) the
// engine writes, and the Actor kinds of the chain's own decisions.
// Records written by older engines may hold other values.
const (
	// ViaUser is a decision or grant offered through the Inbox.
	ViaUser = "user"
	// ViaGrant is a call a session grant decided (an audit use row).
	ViaGrant = "grant"
	// ViaRule is a call its tool's approval rule decided, and the
	// evidence of a rule that left it to a person. Records written before
	// weft 0.27 hold "approver" for the live Approver this replaced.
	ViaRule = "rule"
	// ViaDeadline is a wait the engine expired (OutcomeExpired).
	ViaDeadline = "deadline"
)

// Outcomes of the evidence the chain keeps beside a call's wait when the
// tool's approval rule gave no verdict: a non-critical decision record,
// never applied, so Audit shows why the call parked (an open set, like
// every decision outcome).
const (
	// OutcomeDeclined: the rule left the call to a person (AskApprover).
	OutcomeDeclined = "declined"
	// OutcomeTimedOut: the rule did not answer before its context ended
	// (the wake's, bounded under push by the budget left after the batch).
	OutcomeTimedOut = "timeout"
	// OutcomePanicked: the rule panicked.
	OutcomePanicked = "panic"
)

// deniedByGrant is the model-visible refusal of a deny grant with no
// reason of its own (ADR 0021 §5: pinned bytes).
const deniedByGrant = "denied by grant"

// A Grant approves, or with Deny refuses, future calls without asking:
// one tool, and argument predicates every one of which the call's
// arguments must satisfy, so "allow run_command for go test …" is
// expressible, not just "allow run_command".
//
// In doubt an allow grant does not match and a deny grant does. A call
// whose arguments hold, in any object, two keys that differ only by case
// (or one key twice) matches no allow grant: a predicate reads one of the
// two and the tool may read the other. A deny grant with no predicate
// matches every call of its tool; its predicates find keys whatever their
// case, and match arguments they cannot read for sure (denyMatches).
type Grant struct {
	// Tool is the tool name the grant matches, exactly. Required.
	Tool string `json:"tool"`
	// Args are the argument predicates; every one must match. Empty
	// matches any arguments.
	Args []Arg `json:"args,omitempty"`
	// Deny makes the grant a standing refusal: the call is refused at
	// once, and the model sees "DENIED: <Reason>" ("denied by grant" when
	// empty).
	Deny bool `json:"deny,omitempty"`
	// Reason is a deny grant's refusal text, or an approval grant's note.
	Reason string `json:"reason,omitempty"`
	// Expiry is the grant's lifetime, counted from its record's At on the
	// store's clock (J15); 0: never.
	Expiry time.Duration `json:"-"`
	// MaxUses bounds the calls a session grant decides, counted on the
	// fold, so a restart keeps the count; 0: unlimited.
	MaxUses int `json:"max_uses,omitempty"`
}

// Arg is one argument predicate: an RFC 6901 JSON pointer into the call's
// arguments and the test the value there must pass. Build one with
// ArgEquals, ArgPrefix or ArgGlob; a hand-made Arg with several tests set
// uses Equals first, then Prefix, then Glob, and one with none is
// refused at Grant (ErrGrantPredicate).
type Arg struct {
	// Pointer is the JSON pointer to the argument: "/order_id",
	// "/file/path"; "" is the whole arguments document.
	Pointer string `json:"pointer"`
	// Equals is the raw JSON the value must equal (ArgEquals).
	Equals json.RawMessage `json:"equals,omitempty"`
	// Prefix is the string prefix the value must have (ArgPrefix).
	Prefix string `json:"prefix,omitempty"`
	// Glob is the glob the string value must match (ArgGlob).
	Glob string `json:"glob,omitempty"`
}

// ArgEquals returns the predicate requiring args[pointer] to equal value
// as JSON: strings and booleans exactly, arrays and objects deeply (key
// order never matters), and numbers by this rule: two integers (no
// fraction, no exponent) compare exactly, digit for digit, however large;
// as soon as either side has a fraction or an exponent both compare as
// float64, so 1, 1.0 and 1e0 are equal. A call that carried no arguments
// reads as the empty object {}.
func ArgEquals(pointer string, value json.RawMessage) Arg {
	return Arg{Pointer: pointer, Equals: slices.Clone(value)}
}

// ArgPrefix returns the predicate requiring args[pointer] to be a string
// with prefix. It is a plain string prefix: end it with the separator or
// it matches siblings too ("/ws" matches "/ws-evil"). An empty prefix
// is refused at Grant (ErrGrantPredicate): the tool-wide grant is no
// Args at all.
func ArgPrefix(pointer, prefix string) Arg {
	return Arg{Pointer: pointer, Prefix: prefix}
}

// ArgGlob returns the predicate requiring args[pointer] to be a string
// matching glob: * matches any run of characters, separators included (a
// command is not a path), ? exactly one character (one code point); every
// other character is itself. There is no escape and there are no classes.
func ArgGlob(pointer, glob string) Arg {
	return Arg{Pointer: pointer, Glob: glob}
}

// ErrGrantPredicate is a grant refused at the inbox (wrapped in
// ErrInboxInput) because a predicate could never match: an empty
// ArgPrefix or ArgGlob, an ArgEquals of no value or of bytes that are
// not one JSON value, an Arg with no test. A deny grant built from one
// would silently never deny. Match with errors.Is.
var ErrGrantPredicate = sentinel.New("grant predicate never matches")

// checkGrant reports why g cannot be granted: no tool, a negative expiry
// or limit, a predicate whose pointer is neither "" nor starts with "/",
// or one that could never match (ErrGrantPredicate).
func checkGrant(g Grant) error {
	switch {
	case g.Tool == "":
		return errors.New("a grant names no tool")
	case g.Expiry < 0:
		return fmt.Errorf("grant expiry %v is negative", g.Expiry)
	case g.MaxUses < 0:
		return fmt.Errorf("grant max_uses %d is negative", g.MaxUses)
	}
	for _, a := range g.Args {
		if a.Pointer != "" && !strings.HasPrefix(a.Pointer, "/") {
			return fmt.Errorf("grant predicate pointer %q is not a JSON pointer", a.Pointer)
		}
		switch {
		case len(a.Equals) > 0:
			if _, err := decodeJSON(a.Equals); err != nil {
				return fmt.Errorf("%w: the value at %q is not JSON: %w", ErrGrantPredicate, a.Pointer, err)
			}
		case a.Prefix == "" && a.Glob == "":
			return fmt.Errorf("%w: the predicate at %q has no value, prefix or glob", ErrGrantPredicate, a.Pointer)
		}
	}
	return nil
}

// actorOf is the Actor of a record offered by from under class: of kind
// class, or ViaUser when none.
func actorOf(from, class string) *journal.Actor {
	if class == "" {
		class = ViaUser
	}
	return &journal.Actor{Kind: class, ID: from}
}

// Inbox rows for grants.
const (
	// RowGrant offers a session grant; its payload is a grantRow.
	RowGrant = "grant"
	// RowRevoke revokes the grant its Target names.
	RowRevoke = "grant_revoke"
)

// grantRow is a RowGrant payload.
type grantRow struct {
	Tool     string `json:"tool"`
	Args     []Arg  `json:"args,omitempty"`
	Deny     bool   `json:"deny,omitempty"`
	Reason   string `json:"reason,omitempty"`
	ExpiryMs int64  `json:"expiry_ms,omitempty"`
	MaxUses  int64  `json:"max_uses,omitempty"`
}

// classHead is the head of a grant or revoke row: the approval class
// rows offered before weft 0.27 may carry (none is set now).
type classHead struct {
	ApprovedBy string `json:"approved_by,omitempty"`
}

// Grant offers a session grant from the verified sender, who becomes its
// grantor (the record's Actor). The grant's id is the row's (RowGrantID
// of the row returned), known at once: a repeat with the same key is the
// first row and names the same grant. The worker records it under that
// id with the tool's input-schema hash as the worker resolves it then:
// once the tool's schema changes, an allow grant no longer matches and a
// deny grant goes on (denyApplies). A grant
// with no tool, a
// negative Expiry or MaxUses, or a predicate pointer that is not a JSON
// pointer is ErrInboxInput. A grant row is unsigned: on a session whose
// header carries FlagRequireSigned Grant refuses it
// (ErrSignatureRequired), reading the header as an unsigned Decide does,
// and the worker keeps a grant row offered past this check as evidence.
func (in Inbox) Grant(ctx context.Context, k journal.SessionKey, from Sender, key string, g Grant) (journal.InboxRow, error) {
	d, err := digest(RowGrant, from, key)
	if err != nil {
		return journal.InboxRow{}, err
	}
	if err := checkGrant(g); err != nil {
		return journal.InboxRow{}, fmt.Errorf("%w: %w", ErrInboxInput, err)
	}
	switch h, err := journal.ReadHeader(ctx, in.Store, k); {
	case err != nil && !errors.Is(err, journal.ErrNotFound):
		return journal.InboxRow{}, err
	case err == nil && RequiresSigned(h):
		return journal.InboxRow{}, fmt.Errorf("%w: session %q/%q", ErrSignatureRequired, k.Namespace, k.ID)
	}
	p, err := journal.Marshal(grantRow{Tool: g.Tool, Args: g.Args, Deny: g.Deny, Reason: g.Reason,
		ExpiryMs: ceilMillis(g.Expiry), MaxUses: int64(g.MaxUses)})
	if err != nil {
		return journal.InboxRow{}, err
	}
	return in.offer(ctx, k, from, RowGrant, d, "", 0, classHead{}, p)
}

// Revoke offers the revocation of the session grant grantID (its record
// id). Revocation is an append: the grant record stays. A revocation
// naming no live grant when the worker reads it (rows apply in inbox
// order, so a grant offered before it is applied first) is kept as
// evidence. An empty grantID is ErrInboxInput.
func (in Inbox) Revoke(ctx context.Context, k journal.SessionKey, from Sender, key, grantID string) (journal.InboxRow, error) {
	d, err := digest(RowRevoke, from, key)
	if err != nil {
		return journal.InboxRow{}, err
	}
	if grantID == "" {
		return journal.InboxRow{}, fmt.Errorf("%w: revoke names no grant", ErrInboxInput)
	}
	return in.offer(ctx, k, from, RowRevoke, d, grantID, 0, classHead{}, nil)
}

// RowGrantID is the id of the grant the inbox row row mints: a grant
// row's grant, or an approval's "always" grant (ApproveAlways) from a
// decision row. It derives from the row's dedupe key alone, which the
// Inbox computed from the kind, the sender and the caller's key, so the
// process that offered the row knows the id before any wake, and a
// repeat of the offer (the store returns the first row) names the same
// grant: "g" and 32 hex of SHA-256 over the dedupe key. Grants minted
// with no row (the Approver's "always"), and those recorded before ids
// were derived, have random record ids; an id is opaque either way.
func RowGrantID(row journal.InboxRow) string {
	h := sha256.New()
	for _, f := range []string{"weft.grant.v1", row.DedupeKey} {
		h.Write([]byte(f))
		h.Write([]byte{0})
	}
	return "g" + hex.EncodeToString(h.Sum(nil))[:32]
}

// HoldsGrant reports whether session k holds grant grantID: recorded
// (revoked or not), or offered in a grant row not consumed yet (not one
// a session offered: FromSession, which grants nothing). The
// inbox is read before the records, so a row consumed between the two
// reads is found in the records.
func (in *Inbox) HoldsGrant(ctx context.Context, k journal.SessionKey, grantID string) (bool, error) {
	rows, err := in.Store.Inbox(ctx, k, 0)
	if err != nil {
		return false, err
	}
	for _, r := range rows {
		if r.Kind == RowGrant && RowGrantID(r) == grantID && !FromSession(r) {
			return true, nil
		}
	}
	var ok bool
	err = in.view(ctx, k, func(v *View) error {
		_, ok = v.State.Grants[grantID]
		return nil
	})
	return ok, err
}

// grantPayload is a grant record's payload: the predicates and the reason.
type grantPayload struct {
	Args   []Arg  `json:"args,omitempty"`
	Reason string `json:"reason,omitempty"`
}

// GrantState is one session grant on the fold.
type GrantState struct {
	ID    string // the record id: the grant id
	Seq   uint64
	At    time.Time      // store clock at commit; the expiry counts from it
	Actor *journal.Actor // the grantor; nil: unknown
	Head  journal.GrantHead
	Grant Grant
	// Revoked reports a grant_revoked record for it.
	Revoked bool
	// Uses is the number of steps whose intent's authz names it (J15): a
	// recovery attempt that copies the authz is not another use.
	Uses int
	// Inert reports the note the worker wrote beside the grant when it
	// applied it (an inbox note in the same append naming the same row,
	// grantNoted): the grant could decide no call as that wake ran the
	// agent's tools. A later wait of the tool revises it for an allow
	// grant (takesGrants), and so does a use.
	Inert bool
	// Outdated reports an allow grant that no longer matches: the latest
	// recorded call of its tool ran, or parked, under another input
	// schema than the grant's (toolSchema). It is read off the calls, so
	// a deploy shows with the first call after it.
	Outdated bool
	steps    map[string]bool
	// by is the approval the grant was minted by (its "always"); nil:
	// none.
	by *decided
}

// decidedBy keeps r, a decision record, on its step if it approves or edits
// the step's wait, and for the record beside it if it is an approval that
// asked "always": its grant, or the note that refused it (alwaysRefused).
func (s *State) decidedBy(r journal.StoredRecord) {
	s.always = nil
	var h journal.DecisionHead
	ts := s.Steps[r.Step]
	if ts == nil || ts.Wait == nil || decodeHead(r.Head, &h) != nil || h.WaitID != ts.Wait.Head.WaitID || h.Outcome != OutcomeApprove && h.Outcome != OutcomeEdit {
		return
	}
	s.took(r.Seq, h.InputID)
	ts = s.ownStep(r.Step) // before its Wait is kept: alwaysRefused writes to it
	d := decided{rec: r, wait: ts.Wait}
	ts.decided = append(ts.decided, d)
	if h.Always && h.Outcome == OutcomeApprove {
		s.always = &d
	}
}

// vouched reports whether a signed decision stands behind g, a grant of a
// signed-only session: the approval beside its record asked for it, over
// this very tool and these arguments, and its signature verifies with the
// ring as it is now, for as many approvers as the tool asks now: one.
// Whether the tool still takes a standing approval is not asked here: that
// is judged at a new call (capCalls) and at one that never started
// (withdrawn). Session.Grant is refused there, so a grant without
// one was written into the store, or into an export before its import, by
// someone who holds no approver key. A signature is for one session
// (commits): a fork's copy of a grant decides nothing there, nor does a
// grant of a deleted session in one created again under its id, and the
// person is asked.
func (x *wake) vouched(g *GrantState) bool {
	if g.by == nil {
		return false
	}
	w, args := g.by.wait, g.Grant.Args
	sd, ok := SignedOf(x.k, g.by.rec)
	sd.Shown = shownOf(w, x.approvalsNeeded(w.Name, w))
	return ok && x.commits(w, sd.Commitment) && VerifyDecision(x.w.DecisionKeys, sd) && len(args) == 1 && args[0].Pointer == "" &&
		sd.Shown.sameCall(Shown{Tool: g.Grant.Tool, Args: args[0].Equals})
}

// Verifies reports whether a signed approval of session k that verifies
// with keys stands behind g, as far as a reader of the records can tell: a
// worker also asks whether its tool needs more approvers now (vouched).
func (g *GrantState) Verifies(k journal.SessionKey, keys Keyring) bool {
	if g.by == nil {
		return false
	}
	sd, ok := SignedOf(k, g.by.rec)
	sd.Shown = shownOf(g.by.wait, g.by.wait.Head.Approvals())
	return ok && VerifyDecision(keys, sd)
}

// toolSchema notes the input schema a call of tool was recorded under on
// the tool's allow grants (GrantState.Outdated); "": unknown.
func (s *State) toolSchema(tool, schema string) {
	for _, g := range s.Grants {
		if g.Grant.Tool == tool && !g.Grant.Deny && g.Head.Schema != "" && schema != "" {
			g.Outdated = schema != g.Head.Schema
		}
	}
}

// takesGrants notes on tool's allow grants whether the tool takes them, as
// a call of it that began to wait recorded (WaitHead.Always).
func (s *State) takesGrants(tool string, takes bool) {
	for _, g := range s.Grants {
		if g.Grant.Tool == tool && !g.Grant.Deny {
			g.Inert = !takes
		}
	}
}

// alwaysRefused folds the worker's note r (head h) that it did not take an
// approve always, the record before it: the wait permits none any more.
func (s *State) alwaysRefused(r journal.Record, h journal.NoteHead) {
	if s.always != nil && s.always.rec.Seq+1 == r.Seq && h.Reason == string(RefusedAlwaysNotAllowed) {
		s.always.wait.Head.Always = false
	}
}

// live reports a grant that can still decide at now, with pending uses
// the running plan has spent and not written: not revoked, not expired,
// under its MaxUses.
func (g *GrantState) live(now time.Time, pending int) bool {
	return !g.Revoked && !journal.Expired(g.At, g.Head.ExpiryMs, now) &&
		(g.Head.MaxUses == 0 || int64(g.Uses+pending) < g.Head.MaxUses)
}

// grant folds a grant record. The tool is required and the id is unique.
func (s *State) grant(r journal.Record) error {
	var h journal.GrantHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	var p grantPayload
	if err := json.Unmarshal(r.Payload.Inline, &p); err != nil {
		return err
	}
	if h.Tool == "" {
		return errors.New("grant names no tool")
	}
	if _, dup := s.Grants[r.ID]; dup {
		return errors.New("grant id repeated")
	}
	g := &GrantState{ID: r.ID, Seq: r.Seq, At: r.At, Actor: r.Actor, Head: h, steps: map[string]bool{},
		Grant: Grant{Tool: h.Tool, Args: p.Args, Deny: h.Deny, Reason: p.Reason,
			Expiry: time.Duration(h.ExpiryMs) * time.Millisecond, MaxUses: int(h.MaxUses)}}
	s.took(r.Seq, h.InputID)
	if s.always != nil && r.Seq-s.always.rec.Seq <= 2 { // the approval, its intent, the grant (decide)
		g.by = s.always
	}
	if s.Grants == nil {
		s.Grants, s.grantSeqs = map[string]*GrantState{}, map[uint64]*GrantState{}
	}
	s.Grants[r.ID], s.grantSeqs[r.Seq] = g, g
	return nil
}

// grantRevoked folds a revocation. It must name a grant of the session.
func (s *State) grantRevoked(r journal.Record) error {
	var h journal.GrantRevokedHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	g := s.Grants[h.Grant]
	if g == nil {
		return errors.New("revocation of no grant")
	}
	g.Revoked = true
	return nil
}

// grantUses counts the session grants an intent's authz names, once per
// step: a ref naming the session's own journal, at a grant's seq. A ref
// naming another journal (an intent a fork copied) is no use here.
func (s *State) grantUses(step string, authz []journal.Ref) {
	for _, ref := range authz {
		if ref.Journal != s.journal {
			continue
		}
		if g := s.grantSeqs[ref.Seq]; g != nil && !g.steps[step] {
			g.steps[step] = true
			g.Uses++
			g.Inert = false
		}
	}
}

// sessionGrant returns the session grant that decides a call to name
// with args, or nil: of the grants live at now that match it, the newest
// deny, else the newest approval (any deny beats any allow). An allow
// grant bound to a schema matches only while the tool's schema (shape) is
// the same; a schema change never ends a deny grant (denyApplies).
// Whether the tool permits an allow grant is the caller's to check
// (ToolShape.standing). On a signed-only session an allow grant with no signed decision behind it
// decides nothing (vouched).
// pending holds the uses the running plan has spent, by grant id.
func sessionGrant(s *State, shape ToolShape, name string, args json.RawMessage, now time.Time, pending map[string]int) *GrantState {
	var best *GrantState
	for _, g := range s.Grants {
		if best != nil && (best.Grant.Deny && !g.Grant.Deny || best.Grant.Deny == g.Grant.Deny && g.Seq < best.Seq) {
			continue
		}
		if !g.live(now, pending[g.ID]) || g.Grant.Tool != name {
			continue
		}
		if g.Grant.Deny && !denyApplies(g, shape, args) || !g.Grant.Deny && (g.Head.Schema != "" && g.Head.Schema != shape.Schema || !grantMatches(g.Grant, name, args)) {
			continue
		}
		if s.vouches != nil && !g.Grant.Deny && !s.vouches(g) {
			continue
		}
		best = g
	}
	return best
}

// withDenyGrants is ctx for a call the wake dispatches, carrying the
// session's deny grants live now to every call made inside it: the tools
// of a core.Subagent, at any depth, are refused by them as the session's
// own calls are. They stand as they were when the call started, and a use
// inside one is not counted against MaxUses: no record of the session
// names such a call.
func (x *wake) withDenyGrants(ctx context.Context) context.Context {
	held := State{Grants: map[string]*GrantState{}}
	for id, g := range x.st.Grants {
		if g.Grant.Deny && g.live(x.lease.now, 0) {
			c := *g
			held.Grants[id] = &c
		}
	}
	var deny func(*core.ToolDef, json.RawMessage) (string, bool)
	if now := x.lease.now; len(held.Grants) > 0 {
		deny = func(def *core.ToolDef, args json.RawMessage) (string, bool) {
			var schema []byte
			if def.InputSchema != nil {
				schema, _ = journal.Marshal(def.InputSchema) // one that does not marshal: the predicates alone decide
			}
			g := sessionGrant(&held, ToolShape{Schema: schemaHash(schema), Input: schema}, def.Name, args, now, nil)
			if g == nil {
				return "", false
			}
			return strings.TrimPrefix(grantDenyReason(g.Grant), "DENIED: "), true
		}
	}
	return seam.WithDeny(ctx, deny) // none: also takes away those of a wake run inside a call
}

// grantCall applies an approving session grant g (capCalls matched it;
// refusals decide there) to a first call that the count caps let run
// (spec.Grant): the approval names the grant in the intent's authz
// (spec.Approvals), so the call runs with no wait. The
// use counts against MaxUses at once (pending). g nil: no grant.
func grantCall(sp *IntentSpec, g *GrantState, pending map[string]int) {
	if g == nil {
		return
	}
	pending[g.ID]++
	sp.Grant, sp.Approvals = g.ID, []uint64{g.Seq}
}

// grantDenyReason is the refusal text of a deny grant, as a denying
// decision shows its reason: "DENIED: <reason>".
func grantDenyReason(g Grant) string {
	if g.Reason == "" {
		return "DENIED: " + deniedByGrant
	}
	return "DENIED: " + g.Reason
}

// planGrantRow judges a grant row: one whose payload decodes into a grant
// checkGrant accepts becomes a grant record (ActGrant); anything else is
// evidence, as is every grant row on a session whose header carries
// FlagRequireSigned (signedOnly): a grant row is unsigned. So is a row
// whose grant the session holds already: a repeat offered where the
// first row is not there to dedupe against (an import carries no inbox)
// names the same grant (RowGrantID), recorded once. A grant from a
// session (FromSession) is evidence too.
func planGrantRow(s *State, r journal.InboxRow, signedOnly bool) Action {
	var g grantRow
	if err := json.Unmarshal(r.Payload, &g); err != nil || signedOnly || FromSession(r) || s.Grants[RowGrantID(r)] != nil ||
		checkGrant(Grant{Tool: g.Tool, Args: g.Args, Expiry: time.Duration(g.ExpiryMs) * time.Millisecond, MaxUses: int(g.MaxUses)}) != nil {
		return Action{Kind: ActEvidence, Row: r}
	}
	return Action{Kind: ActGrant, Row: r}
}

// planRevokeRow judges a revoke row: one naming a live (not revoked)
// grant of the session becomes a revocation (ActRevoke); anything else is
// evidence.
func planRevokeRow(s *State, r journal.InboxRow) Action {
	if g := s.Grants[r.Target]; g == nil || g.Revoked {
		return Action{Kind: ActEvidence, Row: r}
	}
	return Action{Kind: ActRevoke, Row: r}
}

// grantRecord builds a grant record (critical, no step) for g under id,
// bound to the current schema hash of g's tool, granted by actor via via.
func (x *wake) grantRecord(id string, g Grant, actor *journal.Actor, via, inputID string) (journal.Record, error) {
	h := journal.GrantHead{Tool: g.Tool, Deny: g.Deny, Schema: x.exec.Tools[g.Tool].Schema, ExpiryMs: ceilMillis(g.Expiry),
		MaxUses: int64(g.MaxUses), Via: via, InputID: inputID}
	p, err := journal.Marshal(grantPayload{Args: g.Args, Reason: g.Reason})
	if err != nil {
		return journal.Record{}, err
	}
	r, err := x.record(id, journal.KindGrant, "", "", 0, true, h, p)
	r.Actor = actor
	return r, err
}

// withdrawn reports a call that has not run and that only a session allow
// grant let run, of a tool that takes none any more (ToolShape.standing): a
// person has to be asked. A tool that now asks nobody lets it run.
// Every ref is of this session: a fork runs no copied call. None is a deny
// grant's: the call it refuses is settled in the same append.
func withdrawn(s *State, x Exec, ts *ToolStep) bool {
	cur := ts.Current()
	t := x.Tools[cur.Name]
	return t.Approval && !t.standing() && slices.ContainsFunc(cur.Head.Authz, func(ref journal.Ref) bool {
		return s.grantSeqs[ref.Seq] != nil
	})
}

// withdrawnReason is what the model reads of a withdrawn call to tool.
func withdrawnReason(tool string) string {
	return "DENIED: tool \"" + tool + "\" no longer takes a standing approval; the call was not run. If it is still needed, call it again: a person is asked then"
}

// inert reports a grant that can decide no call as this wake runs the
// agent's tools: its tool is not among them, or, for an allow grant, the
// tool takes none (ToolShape.standing: it never asks, needs more than one
// approval, or does not permit a standing one). An allow grant over a tool with
// a rule is not inert: it decides the calls the rule leaves to a person. Tools are read once per wake, a
// ToolSource's and an MCP server's included, so a tool that arrives
// later can still meet the grant: inert is a note, never a refusal.
func (x *wake) inert(g Grant) bool {
	t, ok := x.exec.Tools[g.Tool]
	return !ok || !g.Deny && !t.standing()
}

// alwaysGrant is the grant an "approve always" mints over a call to tool
// with args: the tool plus the call's exact arguments. Absent arguments
// are granted as {}, the reading argMatches gives them.
func alwaysGrant(tool string, args json.RawMessage) Grant {
	return Grant{Tool: tool, Args: []Arg{ArgEquals("", normalArgs(args))}}
}

// consumeGrant consumes a grant row into a grant record under the row's
// grant id (RowGrantID), its sender the grantor (Plan checked the
// payload). A grant that can decide no call as this wake runs the tools
// (inert) is applied all the same, with a note beside it when the
// segment has room for one: tools may arrive later, and the grant is the
// caller's to revoke.
func (x *wake) consumeGrant(row journal.InboxRow) error {
	if x.w.hit(Boundary{Kind: BInboxRead}) {
		return ErrKilled
	}
	var g grantRow
	if err := json.Unmarshal(row.Payload, &g); err != nil {
		return err
	}
	var h classHead
	if err := decodeHead(row.Head, &h); err != nil {
		return err
	}
	gr := Grant{Tool: g.Tool, Args: g.Args, Deny: g.Deny, Reason: g.Reason,
		Expiry: time.Duration(g.ExpiryMs) * time.Millisecond, MaxUses: int(g.MaxUses)}
	r, err := x.grantRecord(RowGrantID(row), gr, actorOf(row.From, h.ApprovedBy), ViaUser, inputID(row))
	if err != nil {
		return err
	}
	recs := []journal.Record{r}
	if x.inert(gr) && x.free() > 0 {
		// The note: an inbox note of the same row right after the grant
		// (grantNoted), its payload the row's, as evidence keeps it. The
		// row held room for the grant alone (journal.OfferRoom): the
		// note takes free room, and near the cap the grant stands alone.
		n, err := x.randomRecord(journal.KindInbox, journal.PhaseNote, "", 0, false, journal.NoteHead{InputID: inputID(row)}, row.Payload)
		if err != nil {
			return err
		}
		recs = append(recs, n)
	}
	return x.append(journal.Batch{Records: recs, Consume: []uint64{row.Seq}}, "")
}

// grantNoted marks the grant the note r is the worker's note of: an
// inbox note with no reason at the seq right after a grant record that
// names the same inbox row (consumeGrant writes the two in one append).
func (s *State) grantNoted(r journal.Record, h journal.NoteHead) {
	if g := s.grantSeqs[r.Seq-1]; g != nil && h.Reason == "" && h.InputID != "" && g.Head.InputID == h.InputID {
		g.Inert = true
	}
}

// consumeRevoke consumes a revoke row into a grant_revoked record.
func (x *wake) consumeRevoke(row journal.InboxRow) error {
	if x.w.hit(Boundary{Kind: BInboxRead}) {
		return ErrKilled
	}
	var h classHead
	if err := decodeHead(row.Head, &h); err != nil {
		return err
	}
	r, err := x.randomRecord(journal.KindGrantRevoked, "", "", 0, true,
		journal.GrantRevokedHead{Grant: row.Target, InputID: inputID(row)}, []byte(`{}`))
	if err != nil {
		return err
	}
	r.Actor = actorOf(row.From, h.ApprovedBy)
	return x.append(journal.Batch{Records: []journal.Record{r}, Consume: []uint64{row.Seq}}, "")
}

// denyApplies reports whether the live deny grant g refuses a call to its
// tool, now of shape, with args. Its predicates were written for the
// schema it was granted under: once the schema has changed, a predicate
// whose pointer names nothing the new one declares (the field was renamed,
// or moved) can no longer say which calls it meant, so the grant refuses
// every call of the tool until it is revoked and granted anew.
func denyApplies(g *GrantState, shape ToolShape, args json.RawMessage) bool {
	if g.Head.Schema != "" && shape.Schema != "" && g.Head.Schema != shape.Schema {
		for _, a := range g.Grant.Args {
			if !declares(shape.Input, a.Pointer) {
				return true
			}
		}
	}
	return denyMatches(g.Grant, args)
}

// declares reports whether pointer can name a value of arguments under
// the JSON Schema schema, its keys found whatever their case: false only
// when a level on the way declares properties, the pointer's key is not
// one of them, and additionalProperties does not allow others in words. A
// level that leaves the keyword out counts as closed, though JSON Schema
// calls it open: it is what a Go struct's schema looks like, whose tool
// drops an undeclared key.
func declares(schema json.RawMessage, pointer string) bool {
	type node struct {
		Properties           map[string]json.RawMessage `json:"properties"`
		AdditionalProperties json.RawMessage            `json:"additionalProperties"`
		Items                json.RawMessage            `json:"items"`
	}
	cur := schema
	for _, tok := range pointerTokens(pointer) {
		var n node
		if json.Unmarshal(cur, &n) != nil {
			return true // nothing known of this level
		}
		next, ok := json.RawMessage(nil), false
		for name, p := range n.Properties {
			if strings.EqualFold(name, tok) {
				next, ok = p, true
				if name == tok {
					break
				}
			}
		}
		if _, isIndex := arrayIndex(tok); !ok && isIndex && n.Items != nil {
			next, ok = n.Items, true
		}
		switch {
		case ok:
		case len(n.Properties) > 0 && (len(n.AdditionalProperties) == 0 || string(n.AdditionalProperties) == "false"):
			return false
		default:
			next = n.AdditionalProperties
		}
		cur = next
	}
	return true
}

// denyMatches reports whether args satisfy every predicate of the deny
// grant g, in doubt yes: null reads both as itself and as {}, as
// encoding/json decodes it into a struct; arguments that are otherwise not one JSON object, or that
// hold a key twice, satisfy any predicate, since what the tool makes of
// them is not known. A pointer finds keys whatever their case, as
// encoding/json does, and each value it finds is tried.
func denyMatches(g Grant, args json.RawMessage) bool {
	if len(g.Args) == 0 {
		return true
	}
	doc, err := decodeJSON(normalArgs(args))
	if err == nil && doc == nil {
		return denyArgs(g, nil) || denyArgs(g, map[string]any{})
	}
	if _, object := doc.(map[string]any); err != nil || !object || repeatedKeys(args, func(k string) string { return k }) {
		return true
	}
	return denyArgs(g, doc)
}

// denyArgs reports whether doc satisfies every predicate of g.
func denyArgs(g Grant, doc any) bool {
	for _, a := range g.Args {
		if !slices.ContainsFunc(foldedValues(doc, pointerTokens(a.Pointer)), func(v any) bool { return a.test(v, true) }) {
			return false
		}
	}
	return true
}

// foldedValues are the values the pointer tokens toks reach in v, object
// keys compared without case.
func foldedValues(v any, toks []string) []any {
	if len(toks) == 0 {
		return []any{v}
	}
	var out []any
	switch node := v.(type) {
	case map[string]any:
		for k, next := range node {
			if strings.EqualFold(k, toks[0]) {
				out = append(out, foldedValues(next, toks[1:])...)
			}
		}
	case []any:
		if i, ok := arrayIndex(toks[0]); ok && i < len(node) {
			out = foldedValues(node[i], toks[1:])
		}
	}
	return out
}

// grantMatches reports whether a call to name with args satisfies the
// allow grant: the tool name exactly, then every argument predicate.
// Arguments that hold an ambiguous key (ambiguousKeys) satisfy none,
// whatever its predicates.
func grantMatches(g Grant, name string, args json.RawMessage) bool {
	if g.Tool != name || ambiguousKeys(args) {
		return false
	}
	for _, a := range g.Args {
		if !argMatches(a, args) {
			return false
		}
	}
	return true
}

// normalArgs reads absent arguments (nil, empty, or only whitespace) as
// the empty object; anything else is returned as a copy.
func normalArgs(args json.RawMessage) json.RawMessage {
	if len(bytes.TrimSpace(args)) == 0 {
		return json.RawMessage(`{}`)
	}
	return slices.Clone(args)
}

// ambiguousKeys reports whether some object in the arguments holds two
// keys equal under Unicode case folding, a repeated key included: what a
// predicate read of such a document is not known to be what the tool
// reads (encoding/json folds case and keeps the last; another decoder may
// keep the first). Arguments that are not JSON are not ambiguous here:
// every predicate fails on them by its own reading.
func ambiguousKeys(args json.RawMessage) bool { return repeatedKeys(args, foldKey) }

// repeatedKeys reports whether some object in the arguments holds two
// keys fold maps to one.
func repeatedKeys(args json.RawMessage, fold func(string) string) bool {
	dec := json.NewDecoder(bytes.NewReader(args))
	dec.UseNumber()
	// One frame per open object or array: the folded keys an object has
	// shown (nil for an array), and whether its next token is a key.
	type frame struct {
		keys    map[string]bool
		wantKey bool
	}
	var stack []frame
	value := func() { // a value ended: its object, if any, expects a key next
		if n := len(stack); n > 0 && stack[n-1].keys != nil {
			stack[n-1].wantKey = true
		}
	}
	for {
		tok, err := dec.Token()
		if err != nil {
			return false // the end, or not JSON
		}
		switch t := tok.(type) {
		case json.Delim:
			switch t {
			case '{':
				stack = append(stack, frame{keys: map[string]bool{}, wantKey: true})
			case '[':
				stack = append(stack, frame{})
			default: // '}' or ']'
				if len(stack) > 0 {
					stack = stack[:len(stack)-1]
				}
				value()
			}
		case string:
			if n := len(stack); n > 0 && stack[n-1].wantKey {
				k := fold(t)
				if stack[n-1].keys[k] {
					return true
				}
				stack[n-1].keys[k] = true
				stack[n-1].wantKey = false
				continue
			}
			value()
		default:
			value()
		}
	}
}

// foldKey maps a key to the representative of its case-folding class:
// foldKey(a) == foldKey(b) exactly when strings.EqualFold(a, b).
func foldKey(s string) string {
	return strings.Map(func(r rune) rune {
		least := r
		for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
			if f < least {
				least = f
			}
		}
		return least
	}, s)
}

// argMatches evaluates one predicate against the call's arguments. A
// pointer the arguments do not reach is no match. Absent arguments read
// as the empty object.
func argMatches(a Arg, args json.RawMessage) bool {
	doc, err := decodeJSON(normalArgs(args))
	if err != nil {
		return false
	}
	v, ok := pointerValue(doc, a.Pointer)
	return ok && a.test(v, false)
}

// test evaluates the predicate's test against the value v its pointer
// found; fold compares object keys without case.
func (a Arg) test(v any, fold bool) bool {
	s, isString := v.(string)
	switch {
	case len(a.Equals) > 0:
		want, err := decodeJSON(a.Equals)
		return err == nil && jsonEqual(want, v, fold)
	case a.Prefix != "":
		return isString && strings.HasPrefix(s, a.Prefix)
	case a.Glob != "":
		return isString && wildcardMatch(a.Glob, s)
	}
	return false
}

// wildcardMatch is the ArgGlob matcher: * matches any run of characters,
// ? exactly one rune, everything else itself; no escape. The two-pointer
// scan, no backtracking beyond a starred restart.
func wildcardMatch(pattern, s string) bool {
	p, r := []rune(pattern), []rune(s)
	px, sx, star, mark := 0, 0, -1, -1
	for sx < len(r) {
		switch {
		case px < len(p) && p[px] == '*':
			star = px
			mark = sx
			px++
		case px < len(p) && (p[px] == '?' || p[px] == r[sx]):
			px++
			sx++
		case star >= 0:
			px = star + 1
			mark++
			sx = mark
		default:
			return false
		}
	}
	for px < len(p) && p[px] == '*' {
		px++
	}
	return px == len(p)
}

// decodeJSON decodes one JSON value keeping numbers as their literals
// (json.Number), so integer comparison stays exact, and refusing
// trailing data.
func decodeJSON(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) { // More takes a stray ] or } for the end
		return nil, errors.New("trailing data after a JSON value")
	}
	return v, nil
}

// arrayIndex parses an RFC 6901 array reference token: "0", or digits
// with no leading zero; nothing else ("-", a sign, a space) is an index.
func arrayIndex(tok string) (int, bool) {
	if tok == "" || (len(tok) > 1 && tok[0] == '0') {
		return 0, false
	}
	for i := 0; i < len(tok); i++ {
		if tok[i] < '0' || tok[i] > '9' {
			return 0, false
		}
	}
	i, err := strconv.Atoi(tok)
	if err != nil { // out of range
		return 0, false
	}
	return i, true
}

// pointerTokens are the reference tokens of an RFC 6901 JSON pointer, ~0
// and ~1 unescaped; none for "", the document itself.
func pointerTokens(pointer string) []string {
	if pointer == "" {
		return nil
	}
	toks := strings.Split(strings.TrimPrefix(pointer, "/"), "/")
	for i, tok := range toks {
		toks[i] = strings.ReplaceAll(strings.ReplaceAll(tok, "~1", "/"), "~0", "~")
	}
	return toks
}

// pointerValue resolves an RFC 6901 JSON pointer in the document cur
// (decodeJSON): an array is indexed by the strict token (arrayIndex).
func pointerValue(cur any, pointer string) (any, bool) {
	if pointer != "" && !strings.HasPrefix(pointer, "/") {
		return nil, false
	}
	for _, tok := range pointerTokens(pointer) {
		switch node := cur.(type) {
		case map[string]any:
			next, ok := node[tok]
			if !ok {
				return nil, false
			}
			cur = next
		case []any:
			i, ok := arrayIndex(tok)
			if !ok || i >= len(node) {
				return nil, false
			}
			cur = node[i]
		default:
			return nil, false
		}
	}
	return cur, true
}

// integerLiteral reports whether a JSON number literal is an integer (no
// fraction, no exponent) and returns it with "-0" folded to "0".
func integerLiteral(n json.Number) (string, bool) {
	s := string(n)
	if strings.ContainsAny(s, ".eE") {
		return "", false
	}
	if s == "-0" {
		s = "0"
	}
	return s, true
}

// numberEqual is ArgEquals' number rule: two integers compare exactly by
// their digits; otherwise both compare as float64.
func numberEqual(a, b json.Number) bool {
	if a == b {
		return true // also one past float64, 1e400
	}
	ai, aInt := integerLiteral(a)
	bi, bInt := integerLiteral(b)
	if aInt && bInt {
		return ai == bi
	}
	af, errA := a.Float64()
	bf, errB := b.Float64()
	return errA == nil && errB == nil && af == bf
}

// jsonEqual compares two values decoded by decodeJSON deeply; numbers by
// numberEqual, object keys without case under fold (each key of a finds
// one of b that holds an equal value).
func jsonEqual(a, b any, fold bool) bool {
	switch a := a.(type) {
	case nil:
		return b == nil
	case bool:
		bb, ok := b.(bool)
		return ok && a == bb
	case json.Number:
		bb, ok := b.(json.Number)
		return ok && numberEqual(a, bb)
	case string:
		bb, ok := b.(string)
		return ok && a == bb
	case []any:
		bb, ok := b.([]any)
		if !ok || len(a) != len(bb) {
			return false
		}
		for i := range a {
			if !jsonEqual(a[i], bb[i], fold) {
				return false
			}
		}
		return true
	case map[string]any:
		bb, ok := b.(map[string]any)
		if !ok || len(a) != len(bb) {
			return false
		}
		for k, v := range a {
			bv, ok := bb[k]
			if ok && jsonEqual(v, bv, fold) {
				continue
			}
			same := false
			for bk, bv := range bb {
				same = same || fold && strings.EqualFold(k, bk) && jsonEqual(v, bv, fold)
			}
			if !same {
				return false
			}
		}
		return true
	}
	return false
}

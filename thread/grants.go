package thread

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/jsonstr"
	"github.com/weftbase/weft/journal"
)

// A Grant is a standing answer of a session (ADR 0021 §4), session data
// like its messages: it approves, or with Deny refuses, future calls
// without asking: one tool, and argument predicates every one of which
// the call's arguments must satisfy. A deny grant refuses every call it
// matches, whether or not its tool asks for approval; an allow grant
// decides only a call that would ask a person. In doubt a deny grant
// matches and an allow grant does not (Arg). Any
// deny beats any allow among the grants that match a call when the
// decision chain runs, before the call parks. A grant decides future
// calls only: a deny granted after a call parked does not stop a later
// approve of it, since an open request is decided by its own decisions.
//
// A deny grant also refuses the calls made inside a call of the session:
// those of a weft.Subagent's agent, at any depth, and of any other weft run
// a handler starts on its own context (Generate, Stream), by the tool's
// name there. It refuses them as it stood when the session's call started, and
// they do not count against MaxUses. An allow grant never reaches them. A
// child session has grants of its own.
//
// A change of the tool's input schema ends an allow grant (GrantState's
// Inert shows it) and never a deny grant. A deny grant with a predicate
// whose Pointer names nothing the new schema declares, a renamed field
// say, can no longer tell which calls it meant and refuses every call of
// the tool: Revoke it and grant it for the new field. A schema that allows
// more fields than it declares ("additionalProperties": true, or a schema
// there) may still hold that name, so there the grant goes on by its
// predicate as written: if you rename a field of such a tool, make a new
// deny grant for the new name yourself, or the old one denies nothing.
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
	// Expiry is the grant's lifetime, counted from its record's time on
	// the store's clock (when a Worker records it, not when it is
	// offered); 0: never; negative: ErrBadInput. In JSON it is a number of
	// nanoseconds, a time.Duration's.
	Expiry time.Duration `json:"expiry,omitempty"`
	// MaxUses bounds the calls the grant decides, counted on the
	// records, so a restart keeps the count; 0: unlimited; negative:
	// ErrBadInput.
	MaxUses int `json:"max_uses,omitempty"`
}

// engine is g as the engine takes it.
func (g Grant) engine() engine.Grant {
	e := engine.Grant{Tool: g.Tool, Deny: g.Deny, Reason: g.Reason, Expiry: g.Expiry, MaxUses: g.MaxUses}
	for _, a := range g.Args {
		e.Args = append(e.Args, engine.Arg(a))
	}
	return e
}

// grantOf is the engine's grant e, its argument values copies.
func grantOf(e engine.Grant) Grant {
	g := Grant{Tool: e.Tool, Deny: e.Deny, Reason: e.Reason, Expiry: e.Expiry, MaxUses: e.MaxUses}
	for _, a := range e.Args {
		a.Equals = bytes.Clone(a.Equals)
		g.Args = append(g.Args, Arg(a))
	}
	return g
}

// Arg is one argument predicate of a Grant: an RFC 6901 JSON pointer
// into the call's arguments and the test the value there must pass. In an
// allow grant the pointer's keys match exactly. In a deny grant they
// match whatever their case, as Go's JSON decoding does, and arguments it
// cannot read for sure (not one JSON object, a key written twice) pass
// every test, so the call is refused.
// Build one with ArgEquals, ArgPrefix or ArgGlob; a hand-made Arg with
// several tests set uses Equals first, then Prefix, then Glob, and one
// with none is refused at Grant (ErrGrantPredicate).
type Arg struct {
	// Pointer is the JSON pointer to the argument: "/order_id",
	// "/file/path"; "" is the whole arguments document.
	Pointer string `json:"pointer"`
	// Equals is the JSON the value must equal (ArgEquals).
	Equals json.RawMessage `json:"equals,omitempty"`
	// Prefix is the string prefix the value must have (ArgPrefix).
	Prefix string `json:"prefix,omitempty"`
	// Glob is the glob the string value must match (ArgGlob).
	Glob string `json:"glob,omitempty"`
}

// ArgEquals returns the predicate requiring args[pointer] to equal value,
// a Go value marshalled as weft writes JSON (journal.Marshal):
// ArgEquals("/reason", "changed_mind"), ArgEquals("/amount", 240),
// ArgEquals("/opts", map[string]any{"dry_run": true}). The two sides
// compare as JSON: strings and booleans exactly, arrays and objects
// deeply (key order never matters), and numbers by this rule: two
// integers (no fraction, no exponent) compare exactly, digit for digit,
// however large; as soon as either side has a fraction or an exponent
// both compare as float64, so 1, 1.0 and 1e0 are equal. A nil value is
// JSON null. A call that carried no arguments reads as the empty object
// {}. A value that does not marshal (a channel, a func, a NaN) or holds
// a string that is not valid UTF-8 (encoding/json would replace it with
// U+FFFD, a value the caller never meant), or whose MarshalJSON or
// MarshalText emits invalid UTF-8, leaves the predicate with no value,
// which Grant refuses (ErrGrantPredicate).
func ArgEquals(pointer string, value any) Arg {
	b, err := journal.Marshal(value)
	if err != nil || !jsonstr.Valid(value) {
		return Arg{Pointer: pointer}
	}
	return Arg(engine.ArgEquals(pointer, b))
}

// ArgPrefix returns the predicate requiring args[pointer] to be a string
// with prefix. It is a plain string prefix: end it with the separator or
// it matches siblings too ("/ws" matches "/ws-evil"). An empty prefix is
// refused at Grant (ErrGrantPredicate): the tool-wide grant is no Args at
// all.
func ArgPrefix(pointer, prefix string) Arg { return Arg(engine.ArgPrefix(pointer, prefix)) }

// ArgGlob returns the predicate requiring args[pointer] to be a string
// matching glob: * matches any run of characters, separators included (a
// command is not a path), ? exactly one character (one code point); every
// other character is itself. There is no escape and there are no classes.
func ArgGlob(pointer, glob string) Arg { return Arg(engine.ArgGlob(pointer, glob)) }

// Grant offers a standing answer for the session: a deny grant refuses
// every later call it matches, whether or not its tool asks for
// approval; an allow grant approves a
// later call it matches that would otherwise ask a person (its tool
// permits it with weft.AllowAlways as the Worker has the tool at that call,
// needs approval, from one approver, and the tool's approval rule, if it
// has one, asked for a person: a rule that panicked or did not answer
// in time leaves the call to a person, the grant unused). A grant is
// bound to the tool's name and, for an allow grant, to the input schema
// it had when the grant was made, not to its description or origin. Deny grants are read first, then
// the tool's rule, then allow grants: any deny beats any allow. MaxUses is counted on the records, so a
// restart keeps the count.
//
// The IdempotencyKey option is required: without one Grant fails with
// ErrBadInput and offers nothing. Grant returns the grant's id at once,
// before any wake: it derives from the inbox row, so a retry with the
// same key, from any process, is the same row and returns the same id,
// and one grant is recorded. The same key with another grant is
// ErrConflict. A new key is a new grant, whatever its content. A session
// this build cannot read is ErrSessionTooNew, nothing offered. Grant
// costs three store calls: one List (the session's header, for
// RequireSignedDecisions), one Stat (that check) and one Offer.
//
// A Worker records the grant at the session's next wake. Until then
// Grants does not list it, and Revoke of its id is accepted: rows apply
// in the order they were offered. The Worker applies a grant whatever
// tool it names, since tools can arrive later (a ToolSource, an MCP
// server); one that could decide no call as that wake ran the
// definition's tools is marked Inert (GrantState). A process with no
// Worker cannot check a tool name and refuses none.
//
// A grant whose predicate could never match fails with
// ErrGrantPredicate; a negative Expiry or MaxUses with ErrBadInput. On a
// session that requires signed decisions Grant fails with
// ErrSignatureRequired (grants there come only from a signed approve
// always), and a Worker keeps a grant row offered past that check as
// evidence. Every error reads "thread: grant of "key": …".
func (s *Session) Grant(ctx context.Context, g Grant, opts ...CommandOption) (string, error) {
	if err := s.write(); err != nil {
		return "", s.fail("grant", err)
	}
	c := s.command(opts)
	if err := c.check(); err != nil {
		return "", s.fail("grant", err)
	}
	if !c.keySet {
		return "", s.fail("grant", fmt.Errorf("%w: a grant needs an IdempotencyKey", ErrBadInput))
	}
	key, err := s.rowKey(c.key, true)
	if err != nil {
		return "", s.fail("grant", err)
	}
	row, err := s.inbox().Grant(ctx, s.key, engine.Verified(string(c.actor)), key, g.engine())
	if err != nil {
		return "", s.fail("grant", reused("grant", true, err))
	}
	return engine.RowGrantID(row), nil
}

// Revoke offers the end of the session grant grantID (as Grant returned
// it, or as Grants lists it); the grant record stays. A grant offered
// and not recorded yet may be revoked: the Worker records the grant,
// then its revocation. Without IdempotencyKey the row's key derives
// from the grant ("revoke:" and its id), so a retry, from any process
// under the same Actor, is the same row, and revoking twice is one
// fact; with one the key is the row's, as for every command, and the
// same key naming another grant is ErrConflict. An id the session
// neither holds nor has been offered fails with ErrNoEntry. Every error
// reads "thread: revoke of "key": …".
func (s *Session) Revoke(ctx context.Context, grantID string, opts ...CommandOption) error {
	if err := s.write(); err != nil {
		return s.fail("revoke", err)
	}
	c := s.command(opts)
	if err := c.check(); err != nil {
		return s.fail("revoke", err)
	}
	key := "revoke:" + grantID
	if c.keySet {
		k, err := s.rowKey(c.key, true)
		if err != nil {
			return s.fail("revoke", err)
		}
		key = k
	}
	in := s.inbox()
	ok, err := in.HoldsGrant(ctx, s.key, grantID)
	switch {
	case err != nil:
		return s.fail("revoke", err)
	case !ok:
		return s.fail("revoke", fmt.Errorf("%w: grant %q", ErrNoEntry, grantID))
	}
	_, err = in.Revoke(ctx, s.key, engine.Verified(string(c.actor)), key, grantID)
	return s.fail("revoke", reused("revoke", c.keySet, err))
}

// GrantState is one session grant as the records hold it: its grant,
// its grantor, how often it was used and whether it is revoked. It stops
// deciding Grant.Expiry after At (store clock; 0: never), after
// Grant.MaxUses uses (0: unlimited), or once revoked.
type GrantState struct {
	ID    string    // the grant id: Grant's return, its record's id
	At    time.Time // store clock at commit; the expiry counts from it
	Grant Grant
	// Actor is the grantor's id (the writing Actor) and ActorKind its
	// kind, as Entry's: ViaUser for one offered through the session or
	// minted by an approve always ("approver" for one the session-wide
	// Approver minted before weft 0.27); "" when unknown.
	Actor     string
	ActorKind string
	// Revoked reports a grant_revoked record for it.
	Revoked bool
	// Uses is the number of calls it decided: a recovery attempt
	// of a call is not another use.
	Uses int
	// Inert is the Worker's note when it recorded the grant: as that
	// wake ran the definition's tools (a ToolSource's and MCP tools
	// included), the grant could decide no call: its tool was not among
	// them, or, for an allow grant, the tool never asks for approval
	// (no approval rule, no quorum), needs more than one approver or does
	// not permit it (weft.AllowAlways). An
	// allow grant over a tool with an ApprovalRule is not inert: it
	// decides the calls the rule leaves to a person. The grant is in force all the same
	// and meets a tool that arrives later. Near
	// the session's record cap the note is not written (limits.md).
	//
	// The session's calls revise it for an allow grant: a call that begins
	// to wait says whether its tool permits the grant (weft.AllowAlways),
	// and a grant that decides a call is not Inert. So a deploy that adds
	// or removes AllowAlways shows with the tool's next call.
	//
	// An allow grant is also Inert once a deploy changed its tool's input
	// schema: it matches the tool only while the schema is the one it was
	// recorded under, so grant it anew. That is read off the session's
	// calls: it shows with the tool's first call under the new schema, and
	// goes away if a later call has the old one again. A deny grant is
	// never ended so. A grant whose tool the wake did not have is stored
	// without the tool's schema and matches whatever its schema is.
	//
	// In a session that requires signed decisions an allow grant is Inert
	// too when no signature verifies behind it under the reading Storage's
	// ApproverKeys: it was signed before weft 0.29, its key was removed, or
	// it is a fork's copy. A Storage with no ApproverKeys cannot tell.
	Inert bool
}

// Grants reads the session's grants in record order: those a Worker
// has recorded, revoked ones included; a grant offered and not recorded
// yet is not listed. A failed read returns its error (ErrNotFound,
// ErrErased, ErrClosed, ctx's error, ErrDamaged), prefixed "thread:
// grants of", and no grants.
func (s *Session) Grants(ctx context.Context) ([]GrantState, error) {
	var out []GrantState
	if err := s.read(ctx, "grants", func(v *engine.View) error {
		gs := make([]*engine.GrantState, 0, len(v.State.Grants))
		for _, g := range v.State.Grants {
			gs = append(gs, g)
		}
		slices.SortFunc(gs, func(a, b *engine.GrantState) int { return cmp.Compare(a.Seq, b.Seq) })
		out = make([]GrantState, 0, len(gs))
		keys, signed := s.st.decisionKeys(), engine.RequiresSigned(v.Header)
		for _, g := range gs {
			st := GrantState{ID: g.ID, At: g.At, Grant: grantOf(g.Grant), Revoked: g.Revoked, Uses: g.Uses, Inert: g.Inert || g.Outdated}
			if signed && keys != nil && !g.Grant.Deny && !g.Verifies(s.key, keys) {
				st.Inert = true
			}
			if g.Actor != nil {
				st.Actor, st.ActorKind = g.Actor.ID, g.Actor.Kind
			}
			out = append(out, st)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return out, nil
}

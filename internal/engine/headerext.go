package engine

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/weftbase/weft/journal"
)

// The header ext keys every header weft writes carries (Session.Start,
// Fork, a child session's creation): ExtAgent, ExtKeyCheck and, unless
// the writer's clock read the zero time, ExtCreatedAt; ExtCreatedBy when
// the creating call names an actor.
const (
	// ExtAgent is the header ext key naming the agent the session runs:
	// a JSON string under journal.ValidAgentName's grammar. A host
	// resolves a child session's definition by it (Delegate's names[0],
	// a child tool's RunsAgent); a fork records its origin's.
	ExtAgent = "agent"
	// ExtKeyCheck is the header ext key holding KeyCheck of the
	// session's own salt and key_ref: a JSON string. A reader holding
	// key material can tell whether it is the material the session was
	// written under before it trusts a key or commitment minted with it.
	ExtKeyCheck = "key_check"
	// ExtCreatedAt is the header ext key holding when the session was
	// created: a JSON string in journal.Time's one form, UTC at
	// millisecond precision (2026-11-11T09:00:00.000Z), as a record's
	// at. It is written once, by the header's writer, on the clock that
	// writer reads, and is informational: no rule orders or expires
	// anything by it. A header without it (one written before weft
	// 0.27) is whole; HeaderCreatedAt reads it as the zero time.
	ExtCreatedAt = "created_at"
	// ExtCreatedBy is the header ext key holding who created the
	// session: a JSON string, the actor id of the creating call (a
	// record envelope's actor.id form): the Actor Session.Start, Fork or
	// Delegate named (the call's, else the Storage's named one; an
	// unnamed default writes none), or the parent's reserved sender id
	// ("weft:" + the parent's id) for a subagent call's child. It is written
	// once, with the header, and is informational: no rule authorizes or
	// orders anything by it. Like a record's actor it is an id the host chose
	// and survives erasure (the header is hashed and never changes):
	// write an opaque id, not a person's name or address. A header
	// without it (one written before weft 0.27, or by a call that named
	// no actor) is whole; HeaderCreatedBy reads it as "".
	ExtCreatedBy = "created_by"
)

// keyCheckDomain separates the key check from every other use of the
// session salt (commitments, key minting, child ids and salts).
const keyCheckDomain = "weft.key_check.v1\x00"

// KeyCheck returns the key check of a session whose key_ref is keyRef and
// whose salt is salt, in the m1 commitment's form:
//
//	"m1:" + hex(HMAC-SHA256(salt, "weft.key_check.v1" ‖ 0x00 ‖ keyRef))
//
// An empty salt is refused with journal.ErrNoSalt.
func KeyCheck(salt []byte, keyRef string) (string, error) {
	if len(salt) == 0 {
		return "", fmt.Errorf("key check of %q: %w", keyRef, journal.ErrNoSalt)
	}
	m := hmac.New(sha256.New, salt)
	m.Write([]byte(keyCheckDomain))
	m.Write([]byte(keyRef))
	return journal.TagM1 + ":" + hex.EncodeToString(m.Sum(nil)), nil
}

// HeaderExt returns the ext of a header whose session runs agent, whose
// key_ref keyRef names salt and which is created at created by actor by:
// ExtAgent agent, ExtKeyCheck KeyCheck(salt, keyRef), ExtCreatedAt
// created in journal.Time's form (truncated to the millisecond, in UTC)
// and ExtCreatedBy by. A created that is the zero time once truncated
// is not set, nor is an empty by: the ext holds no ExtCreatedAt (no
// ExtCreatedBy), the one stored form of "not set". An agent name outside
// journal.ValidAgentName's grammar is refused with journal.ErrBadID, an
// empty salt with journal.ErrNoSalt, a created whose year is outside
// 0000-9999 or a by that is not valid UTF-8 with
// journal.ErrNotCanonical.
func HeaderExt(agent string, salt []byte, keyRef string, created time.Time, by string) (map[string]json.RawMessage, error) {
	if err := journal.ValidAgentName(agent); err != nil {
		return nil, err
	}
	if !utf8.ValidString(by) {
		return nil, fmt.Errorf("header ext %s: %w: not valid UTF-8", ExtCreatedBy, journal.ErrNotCanonical)
	}
	check, err := KeyCheck(salt, keyRef)
	if err != nil {
		return nil, err
	}
	name, _ := journal.Marshal(agent) // a string always marshals
	kc, _ := journal.Marshal(check)   // likewise
	ext := map[string]json.RawMessage{ExtAgent: name, ExtKeyCheck: kc}
	if by != "" {
		ext[ExtCreatedBy], _ = journal.Marshal(by) // valid UTF-8: marshals
	}
	if journal.CanonicalTime(created).IsZero() {
		return ext, nil
	}
	if ext[ExtCreatedAt], err = journal.Marshal(journal.Time{Time: created}); err != nil {
		return nil, fmt.Errorf("header ext %s: %w", ExtCreatedAt, err)
	}
	return ext, nil
}

// HeaderCreatedAt returns when the session of header h was created, as
// it records it (ExtCreatedAt), in UTC; the zero time when it records
// none (a header written before weft 0.27, or by a writer whose clock
// read the zero time) or a value that is not journal.Time's one form. A malformed value damages nothing: the time
// is informational, and the header's bytes are still the hashed,
// canonical ones.
func HeaderCreatedAt(h journal.Header) time.Time {
	var at journal.Time
	if raw, ok := h.Ext[ExtCreatedAt]; !ok || json.Unmarshal(raw, &at) != nil {
		return time.Time{}
	}
	return at.Time
}

// HeaderCreatedBy returns who created the session of header h, as it
// records it (ExtCreatedBy); "" when it records none (a header written
// before weft 0.27, or by a call that named no actor) or a value that is
// not a string. Like HeaderCreatedAt it damages nothing.
func HeaderCreatedBy(h journal.Header) string {
	var by string
	if raw, ok := h.Ext[ExtCreatedBy]; !ok || json.Unmarshal(raw, &by) != nil {
		return ""
	}
	return by
}

// HeaderAgent returns the agent name header h records (ExtAgent); ""
// when it records none or a value that is not a string.
func HeaderAgent(h journal.Header) string {
	var name string
	if raw, ok := h.Ext[ExtAgent]; !ok || json.Unmarshal(raw, &name) != nil {
		return ""
	}
	return name
}

// KeysMatch reports whether ring holds the key material session h was
// written under: whether KeyCheck of h's salt in ring (saltIn: a child's
// derives from its parent's) and h's key_ref is the ExtKeyCheck h
// records. Every header weft writes records one, so a header with none,
// or with a value that is not a string, is ErrDamaged; ring without h's
// salt is journal.ErrNoSalt.
func KeysMatch(ring map[string][]byte, h journal.Header) (bool, error) {
	var want string
	if raw, ok := h.Ext[ExtKeyCheck]; !ok || json.Unmarshal(raw, &want) != nil {
		return false, fmt.Errorf("session %q: %w: its header records no key check (ext.%s)", h.ID, ErrDamaged, ExtKeyCheck)
	}
	got, err := KeyCheck(saltIn(ring, h), h.KeyRef)
	if err != nil {
		return false, err
	}
	return hmac.Equal([]byte(got), []byte(want)), nil
}

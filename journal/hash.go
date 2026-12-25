package journal

// Tagged hashes, the prev chain and payload commitments (door J7 of
// ADR 0034). No verifier is built on the chain.

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// Hash tags (J7). Every hash is written "tag:hex" with lowercase hex.
const (
	// TagH1 is the unkeyed SHA-256 of stored bytes (ChainHash), used for
	// the prev chain (Record.Prev), fork refs (ForkRef.Hash), tool schema
	// hashes and origin hashes.
	TagH1 = "h1"
	// TagM1 is HMAC-SHA256(salt, commitDomain ‖ payload bytes as
	// written): Record.Commit (Commit).
	TagM1 = "m1"
)

// hashTags maps each known tag to its digest length in bytes. A new
// scheme is a new entry; values written under an old tag keep parsing.
var hashTags = map[string]int{
	TagH1: sha256.Size,
	TagM1: sha256.Size,
}

// parseHash splits a stored tagged hash into its tag and digest. It
// refuses a string with no "tag:" prefix (ErrUntaggedHash), a tag this
// build does not know (ErrUnknownHashTag) and a digest that is not
// lowercase hex of the tag's length (ErrBadHash).
func parseHash(s string) (tag string, digest []byte, err error) {
	if tag, err = hashTag(s); err != nil {
		return "", nil, err
	}
	digest, _ = hex.DecodeString(s[len(tag)+1:]) // even-length lowercase hex, checked above
	return tag, digest, nil
}

// hashTag is parseHash for a caller that needs only the tag.
func hashTag(s string) (tag string, err error) {
	i := strings.IndexByte(s, ':')
	if i <= 0 {
		return "", Errorf(ErrUntaggedHash, "%q", s)
	}
	tag, h := s[:i], s[i+1:]
	n, ok := hashTags[tag]
	if !ok {
		return "", Errorf(ErrUnknownHashTag, "%q", tag)
	}
	if len(h) != 2*n {
		return "", Errorf(ErrBadHash, "%s digest has %d hex digits, want %d", tag, len(h), 2*n)
	}
	for j := 0; j < len(h); j++ {
		if c := h[j]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return "", Errorf(ErrBadHash, "%s digest is not lowercase hex", tag)
		}
	}
	return tag, nil
}

// taggedHash writes a digest as "tag:hex".
func taggedHash(tag string, digest []byte) string {
	var buf [8 + 2*sha256.Size]byte
	return string(hex.AppendEncode(append(append(buf[:0], tag...), ':'), digest))
}

// ChainHash returns the h1 hash of stored bytes: the canonical header
// bytes a store keeps for a session, or the canonical envelope bytes
// (head included, PayloadRef excluded) it keeps for a record. The store
// sets record seq 1's Prev to ChainHash of the stored header and every
// later record's Prev to ChainHash of the previous record's stored
// envelope; a fork's ForkRef.Hash is ChainHash of the envelope at the
// fork point. Pass the bytes as stored, never a re-encode (J7).
//
// The prev chain is a corruption/order check, not tamper-proof:
// the hash is unkeyed, so whoever can write the store can rewrite the
// chain to match. No verifier is built on it.
func ChainHash(stored []byte) string {
	sum := sha256.Sum256(stored)
	return taggedHash(TagH1, sum[:])
}

// commitDomain separates payload commitments from every other use of the
// session salt (key minting).
const commitDomain = "weft.journal.commit.v1\x00"

// Commit returns the m1 commitment of a record's payload:
//
//	"m1:" + hex(HMAC-SHA256(salt, commitDomain ‖ payload))
//
// payload is the plaintext bytes as written: no canonicalisation, no
// codec. Stores keep those bytes, so a reader that holds the salt can
// compare Commit over them with the stored Record.Commit. A store holds
// no salt and checks none (Read, Export and Import take payloads as
// stored); the engine's fork checks every copied payload. The
// commitment is keyed, so low-entropy content stays unguessable after
// erasure destroys the salt. The chain covers it; like the chain, it is a
// corruption check, not tamper-proof. An empty salt is refused with ErrNoSalt.
func Commit(salt, payload []byte) (string, error) {
	if len(salt) == 0 {
		return "", ErrNoSalt
	}
	m := hmac.New(sha256.New, salt)
	m.Write([]byte(commitDomain))
	m.Write(payload)
	return taggedHash(TagM1, m.Sum(nil)), nil
}

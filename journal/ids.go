package journal

// Id and key minting (contract doors J1-J4, J6; research delta A8).
//
// Every value minted here is stored where it is first written and read back
// as a string afterwards (J1). Nothing in this file is meant to be called by
// a reader to rebuild a value that a record already holds.

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base32"
	"encoding/hex"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	// IDSchemeI1 is the Header.IDScheme value for the id grammar in this
	// file: random model step ids, "{model step}.{escaped call id}" tool
	// step ids and "{step}/{phase}/{rev}/{attempt}" step record ids.
	IDSchemeI1 = "i1"

	// KeySchemeK1 is the key_scheme stored next to a key minted by MintKey.
	KeySchemeK1 = "k1"

	// idMaxCallID is the longest escaped call id kept as is; a longer one
	// is replaced by its hash.
	idMaxCallID = 64
)

// idBase32 is lowercase RFC 4648 base32 without padding.
var idBase32 = base32.NewEncoding("abcdefghijklmnopqrstuvwxyz234567").WithPadding(base32.NoPadding)

// idRandom returns prefix + 26 base32 chars of 16 bytes read from rand.
// A nil or failing source is ErrBadID; a failed read also matches the
// read's own error.
func idRandom(rand io.Reader, prefix string) (string, error) {
	if rand == nil {
		return "", Errorf(ErrBadID, "nil random source")
	}
	var b [16]byte
	if _, err := io.ReadFull(rand, b[:]); err != nil {
		return "", fmt.Errorf("%w: random source: %w", ErrBadID, err)
	}
	return prefix + idBase32.EncodeToString(b[:]), nil
}

// NewModelStepID mints a random model step id: "m" + 26 lowercase base32
// chars (128 bits). The caller stores it on the model step's first record;
// a resume reads it back, it is never minted twice for one step (J2).
func NewModelStepID(rand io.Reader) (string, error) { return idRandom(rand, "m") }

// NewRecordID mints a random record id for a record with no step: "r" + 26
// lowercase base32 chars. The writer mints it once, before the first append
// attempt, and reuses it when it repeats the append (J6). It holds no '/',
// so it never equals a step record id.
func NewRecordID(rand io.Reader) (string, error) { return idRandom(rand, "r") }

// NewWaitID mints a wait id for one approval request: "w" + 26 lowercase
// base32 chars. Minted per request, not per call (J3).
func NewWaitID(rand io.Reader) (string, error) { return idRandom(rand, "w") }

// ValidSessionID checks a caller-chosen session id: 1 to MaxSessionIDBytes bytes of [A-Za-z0-9._:-], starting with
// [A-Za-z0-9] (so "." and ".." are refused). Sessions are keyed
// by (namespace, id). An id is stored and logged in the clear, so it must
// hold no personal data. Over the cap is a *CapError; empty or another
// byte is ErrBadID.
func ValidSessionID(id string) error {
	if id == "" {
		return Errorf(ErrBadID, "empty session id")
	}
	return validLabel("session id", id, CapSessionIDBytes)
}

// ValidAgentName checks the name of the agent a session runs, which
// every header weft writes records: 1 to MaxAgentNameBytes bytes of
// [A-Za-z0-9._:-], starting with [A-Za-z0-9] (the session id's
// grammar). Every refusal, one over the cap included, matches ErrBadID:
// a name is the program's own, never a stored value over a cap.
func ValidAgentName(name string) error {
	if name == "" {
		return Errorf(ErrBadID, "empty agent name")
	}
	if l := CapAgentNameBytes.Limit(); int64(len(name)) > l {
		return Errorf(ErrBadID, "agent name of %d bytes, over the %s cap of %d", len(name), CapAgentNameBytes, l)
	}
	return validLabel("agent name", name, CapAgentNameBytes)
}

// validNamespace checks a namespace: at most MaxNamespaceBytes bytes of
// [A-Za-z0-9._:-], starting with [A-Za-z0-9]. Empty is legal (embedded
// use, J4).
func validNamespace(ns string) error { return validLabel("namespace", ns, CapNamespaceBytes) }

// validLabel checks a session id or namespace against cap c and the
// charset [A-Za-z0-9._:-] with an alphanumeric first byte.
func validLabel(what, s string, c Cap) error {
	if err := c.Check(int64(len(s))); err != nil {
		return Errorf(err, "%s", what)
	}
	if s != "" && !idAlnum(s[0]) {
		return Errorf(ErrBadID, "%s %q starts with %s, want [A-Za-z0-9]", what, s, charAt(s, 0))
	}
	for i := 0; i < len(s); i++ {
		if b := s[i]; !idKeep(b) && b != '.' && b != ':' {
			return Errorf(ErrBadID, "%s %q holds %s", what, s, charAt(s, i))
		}
	}
	return nil
}

// charAt is the character of s that starts at byte i, quoted: the
// rune, or the byte in hex when no valid UTF-8 starts there.
func charAt(s string, i int) string {
	r, n := utf8.DecodeRuneInString(s[i:])
	if r == utf8.RuneError && n <= 1 {
		return fmt.Sprintf("byte 0x%02x", s[i])
	}
	return strconv.QuoteRune(r)
}

// ValidStepID checks a stored step id: 1 to MaxStepIDBytes bytes of
// [A-Za-z0-9_.%~-], the output alphabet of NewModelStepID and ToolStepID.
func ValidStepID(step string) error {
	if step == "" {
		return Errorf(ErrBadID, "empty step id")
	}
	if err := CapStepIDBytes.Check(int64(len(step))); err != nil {
		return Errorf(err, "step id")
	}
	for i := 0; i < len(step); i++ {
		if !idStepByte(step[i]) {
			return Errorf(ErrBadID, "step id %q holds %q", step, step[i])
		}
	}
	return nil
}

// validRecordID checks a record id: 1 to MaxRecordIDBytes bytes of
// [A-Za-z0-9_.%~/-], which holds both StepRecordID and NewRecordID ids.
func validRecordID(id string) error {
	if id == "" {
		return Errorf(ErrBadID, "empty record id")
	}
	if err := CapRecordIDBytes.Check(int64(len(id))); err != nil {
		return Errorf(err, "record id")
	}
	for i := 0; i < len(id); i++ {
		if c := id[i]; !idStepByte(c) && c != '/' {
			return Errorf(ErrBadID, "record id %q holds %q", id, c)
		}
	}
	return nil
}

// validPhase checks the phase grammar [a-z0-9_-]* (empty is legal).
func validPhase(phase string) error {
	if i := badPhaseByte(phase); i >= 0 {
		return Errorf(ErrBadID, "phase %q holds %q", phase, phase[i])
	}
	return nil
}

// badPhaseByte returns the index of the first byte of phase outside
// [a-z0-9_-], or -1.
func badPhaseByte(phase string) int {
	for i := 0; i < len(phase); i++ {
		if !idPhaseByte(phase[i]) {
			return i
		}
	}
	return -1
}

// idAlnum reports whether c is in [A-Za-z0-9].
func idAlnum(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

// idKeep reports whether a call id byte is kept unescaped.
func idKeep(c byte) bool { return idAlnum(c) || c == '_' || c == '-' }

// escapeCallID turns a model-chosen call id (any bytes) into an id part.
// Bytes in [A-Za-z0-9_-] are kept; every other byte becomes %XX (uppercase
// hex). If the result is longer than 64 bytes it is replaced by "~h" + the
// first 32 hex chars of SHA-256 of the raw call id. '~' is always escaped in
// the first form, so the two forms never collide.
func escapeCallID(callID string) string {
	const hexd = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(callID); i++ {
		c := callID[i]
		if idKeep(c) {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hexd[c>>4])
		b.WriteByte(hexd[c&0x0f])
		if b.Len() > idMaxCallID {
			break
		}
	}
	if b.Len() > idMaxCallID {
		h := sha256.Sum256([]byte(callID))
		return "~h" + hex.EncodeToString(h[:16])
	}
	return b.String()
}

// ToolStepID returns "{model step id}.{escaped call id}" (J2) for the
// first call with this id in the model response, and appends "~{n}" (n in
// decimal) for the n-th call with the same id in that response (W3). n is
// 1-based. The suffix cannot collide: a raw escaped id holds no '~', the
// hashed form is "~h" + hex, and the ordinal is '~' + digits after a
// non-empty id. The model step id must be a single part ([A-Za-z0-9_-]);
// the call id must not be empty. A result over MaxStepIDBytes is refused
// with a *CapError. No tool, agent or subagent name goes in.
func ToolStepID(modelStep, callID string, n int) (string, error) {
	if modelStep == "" {
		return "", Errorf(ErrBadID, "empty model step id")
	}
	for i := 0; i < len(modelStep); i++ {
		if !idKeep(modelStep[i]) {
			return "", Errorf(ErrBadID, "model step id %q holds %q", modelStep, modelStep[i])
		}
	}
	if callID == "" {
		return "", Errorf(ErrBadID, "empty call id")
	}
	if n < 1 {
		return "", Errorf(ErrBadID, "call ordinal %d, want >= 1", n)
	}
	id := modelStep + "." + escapeCallID(callID)
	if n > 1 {
		id += "~" + strconv.Itoa(n)
	}
	if err := ValidStepID(id); err != nil {
		return "", err
	}
	return id, nil
}

// MintKey mints the idempotency key of a tool step at an argument revision,
// stored on the tool intent as key with key_scheme KeySchemeK1:
//
//	"k1:" + first 32 hex of HMAC-SHA256(salt, "key" 0x00 step 0x00 decimal(rev))
//
// attempt is not an input: a retry of the same request keeps its key. The
// salt is the session's (J4) and must not be empty. The writer calls
// this when it writes the intent, and again only to check the stored key,
// which every later use reads.
// step must pass ValidStepID (its error is returned); a valid step id
// holds no NUL byte, so the HMAC input is unambiguous.
func MintKey(salt []byte, step string, rev uint32) (string, error) {
	if len(salt) == 0 {
		return "", ErrNoSalt
	}
	if err := ValidStepID(step); err != nil {
		return "", err
	}
	m := hmac.New(sha256.New, salt)
	m.Write([]byte("key\x00"))
	m.Write([]byte(step))
	m.Write([]byte{0})
	m.Write([]byte(strconv.FormatUint(uint64(rev), 10)))
	return KeySchemeK1 + ":" + hex.EncodeToString(m.Sum(nil))[:32], nil
}

// idStepByte reports whether a byte may appear in a stored step id: the
// output alphabet of NewModelStepID, ToolStepID and escapeCallID.
func idStepByte(c byte) bool { return idKeep(c) || c == '.' || c == '%' || c == '~' }

// idPhaseByte reports whether a byte may appear in a phase.
func idPhaseByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-'
}

// StepRecordID returns the deterministic record id of a step record:
// "{step}/{phase}/{rev}/{attempt}", rev and attempt in decimal (J6). A
// step id holds only [A-Za-z0-9_.%~-] and a phase only [a-z0-9_-] (it may
// be empty), so '/' separates exactly four fields and two different tuples
// never give the same id. A result over MaxRecordIDBytes is refused with a
// *CapError.
func StepRecordID(step, phase string, rev, attempt uint32) (string, error) {
	if err := ValidStepID(step); err != nil {
		return "", err
	}
	if err := validPhase(phase); err != nil {
		return "", err
	}
	id := step + "/" + phase + "/" + strconv.FormatUint(uint64(rev), 10) + "/" + strconv.FormatUint(uint64(attempt), 10)
	if err := validRecordID(id); err != nil {
		return "", err
	}
	return id, nil
}

// Expired reports whether a head duration of ms milliseconds, counted from
// a record's store-set At, has run out at storeNow: true once storeNow is
// at or after at + ms (J6, W2). It judges every window stored as a
// duration: an intent's ttl_ms and a wait's deadline_ms. ms <= 0 means no window, never expired
// (W4). Only the store clock is compared, and a window longer than
// time.Duration can hold never overflows into an expired one.
func Expired(at time.Time, ms int64, storeNow time.Time) bool {
	return ms > 0 && storeNow.Sub(at).Milliseconds() >= ms
}

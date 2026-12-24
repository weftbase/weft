package journal

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/weftbase/weft/internal/sentinel"
)

// Store errors. Each is a sentinel for errors.Is; a store
// wraps one with detail through Errorf. The Store method docs say which
// method returns which.
var (
	// ErrExists: Create found the (namespace, id) taken.
	ErrExists error = sentinel.New("journal: exists")
	// ErrNotFound: no session under the key.
	ErrNotFound error = sentinel.New("journal: not found")
	// ErrFenced: the writer token is not the session's current, live
	// lease: an older epoch, another gen (delete-then-recreate), a
	// released lease, or an expired one with no new claim.
	ErrFenced error = sentinel.New("journal: fenced")
	// ErrStaleSeq: the append's `after` is not the head seq.
	ErrStaleSeq = errors.New("journal: stale seq")
	// ErrConflict: a record id or offer key stored with other content, a
	// batch that repeats only some of its ids or repeats ids not stored
	// as one batch in its order, or an inbox row consumed twice.
	ErrConflict error = sentinel.New("journal: conflict")
	// ErrEmptyBatch: an append with no records.
	ErrEmptyBatch = errors.New("journal: empty batch")
	// ErrLeaseHeld: a lease on the session is live; Claim waits for it to
	// expire, whoever holds it.
	ErrLeaseHeld = errors.New("journal: lease held")
	// ErrSessionTooNew: the session's min_reader is above the top level
	// the claiming worker can read.
	ErrSessionTooNew error = sentinel.New("journal: session too new for reader")
	// ErrInboxNotEmpty: Release found unconsumed inbox rows.
	ErrInboxNotEmpty = errors.New("journal: inbox not empty")
	// ErrBadOffer: an offered row with no dedupe key, a string field
	// that is not valid UTF-8, or a non-empty head that is not canonical
	// JSON.
	ErrBadOffer = errors.New("journal: bad offer")
	// ErrBadClaim: a Claim with an empty holder, or a Claim or Renew
	// with a ttl under the store clock's millisecond: either would leave
	// a lease that reads as released or expired at once, which fences
	// its own holder. Also a Claim whose holder is not valid UTF-8 or is
	// longer than MaxSessionIDBytes.
	ErrBadClaim = errors.New("journal: bad claim")
	// ErrCorrupt: an export that is empty, cut short or not in the
	// canonical export form, or an Import whose records break the seq or
	// prev chain or repeat a record id, or whose header names no gen.
	ErrCorrupt error = sentinel.New("journal: corrupt")
	// ErrErased: the session was erased (Store.Erase) and is closed for
	// writes: Claim, Append, Offer and Erase refuse it.
	ErrErased error = sentinel.New("journal: session erased")
)

// Record errors (J16).
var (
	// ErrFormat: a header's format is not Format. *FormatError matches it.
	ErrFormat error = sentinel.New("journal: unsupported format")
	// ErrCap: a published cap was exceeded (J16); nothing was written.
	// *CapError matches it.
	ErrCap error = sentinel.New("journal: over cap")
	// ErrBadRecord: a record has no kind, a phase outside [a-z0-9_-]*, a
	// head that is not a JSON object, a wait head whose step or rev is
	// not the envelope's, or a payload string field that is not valid
	// UTF-8.
	ErrBadRecord = errors.New("journal: bad record")
	// ErrNoDeadline: a wait has no deadline (every wait has one).
	ErrNoDeadline = errors.New("journal: wait has no deadline")
)

// FormatError is a header whose format this build does not read. Format 8
// refuses every other value. A header older than 8 is not migrated, so
// its open work is finished on weft 0.25. A header with no
// format key, such as a weft 0.25 thread header ({"type":"session",
// "weft":1,"id":…,"created":…}), is reported as Got 0: older than 8.
type FormatError struct {
	Got int // the header's format; 0 when it names none.
}

// Error says which format was found and, for one older than 8, to finish
// its open work on weft 0.25.
func (e *FormatError) Error() string {
	got := "format " + strconv.Itoa(e.Got)
	if e.Got == 0 {
		got = "no format (older than " + strconv.Itoa(Format) + ")"
	}
	msg := "journal: " + got + ", want " + strconv.Itoa(Format)
	if e.Got >= 0 && e.Got < Format {
		msg += ": finish open work on weft 0.25 (formats before " + strconv.Itoa(Format) + " are not migrated)"
	}
	return msg
}

// Is reports whether target is ErrFormat.
func (e *FormatError) Is(target error) bool { return errors.Is(ErrFormat, target) }

// CapError is a value over a published cap (J16).
type CapError struct {
	Cap   Cap
	Limit int64 // the cap's hard limit.
	Got   int64 // the value that exceeded it.
}

// Error names the cap, the value and the limit.
func (e *CapError) Error() string {
	return "journal: over cap " + e.Cap.String() + ": " + strconv.FormatInt(e.Got, 10) + " > " + strconv.FormatInt(e.Limit, 10)
}

// Is reports whether target is ErrCap.
func (e *CapError) Is(target error) bool { return errors.Is(ErrCap, target) }

// Encoding errors (J7).
var (
	// ErrNotCanonical: input that has no canonical form (invalid JSON,
	// a non-integer number, a duplicate key, invalid UTF-8, a bad timestamp).
	ErrNotCanonical = errors.New("journal: not canonical")
	// ErrUntaggedHash: a hash string without a "tag:" prefix.
	ErrUntaggedHash = errors.New("journal: untagged hash")
	// ErrUnknownHashTag: a hash tag this build does not know.
	ErrUnknownHashTag = errors.New("journal: unknown hash tag")
	// ErrBadHash: a known tag with a digest of the wrong form or length.
	ErrBadHash = errors.New("journal: bad hash")
	// ErrNoSalt: a keyed hash or key was asked for with an empty salt, or
	// a header names no key_ref (J4).
	ErrNoSalt = errors.New("journal: no salt")
	// ErrBadID: an id part is empty or malformed, or the random source failed.
	ErrBadID = errors.New("journal: bad id")
)

// Error wraps a sentinel with detail. errors.Is(err, sentinel) holds.
type Error struct {
	Err    error
	Detail string
}

// Error returns the sentinel's text, a colon and the detail.
func (e *Error) Error() string { return e.Err.Error() + ": " + e.Detail }

// Unwrap returns the sentinel.
func (e *Error) Unwrap() error { return e.Err }

// Errorf wraps sentinel, or another journal error such as a *CapError,
// with a formatted detail. The detail goes inside the journal message, so
// the text says "journal:" once, at the start: the one style of every
// journal error. A store adds no outer context to one; its own errors
// (I/O, a driver, a context) read "<store>: <op>: <cause>".
func Errorf(sentinel error, format string, args ...any) error {
	return &Error{Err: sentinel, Detail: fmt.Sprintf(format, args...)}
}

package journal

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// keySep separates a key's namespace from its id in its text form. It is
// outside the grammar of both (ValidSessionID), so it never occurs in
// either.
const keySep = "~"

// String is k's text form, one URL-safe token: the id alone when the
// namespace is empty, else the namespace, a tilde and the id
// ("tenant-a~s1"). UnmarshalText reads it back. A key that is not valid
// (an id or namespace outside the session id grammar, the zero key
// included) has no text form: String then returns each part quoted as
// a Go string literal (strconv.Quote), joined by a tilde when the
// namespace is set. A quote is outside the grammar, so no parse accepts
// that text, and it never reads as another key.
func (k SessionKey) String() string {
	if k.valid() != nil {
		if k.Namespace == "" {
			return strconv.Quote(k.ID)
		}
		return strconv.Quote(k.Namespace) + keySep + strconv.Quote(k.ID)
	}
	if k.Namespace == "" {
		return k.ID
	}
	return k.Namespace + keySep + k.ID
}

// MarshalText returns k's text form (String). A key whose id or
// namespace is outside the session id grammar, the zero key included, is
// refused with an error wrapping ErrBadID, so every text it returns reads
// back to k.
func (k SessionKey) MarshalText() ([]byte, error) {
	if err := k.valid(); err != nil {
		return nil, err
	}
	return []byte(k.String()), nil
}

// UnmarshalText sets k from its text form (String): an id, or a
// namespace, one tilde and an id, each of the session id grammar (1 to
// MaxSessionIDBytes, or MaxNamespaceBytes, bytes of [A-Za-z0-9._:-]
// with an alphanumeric first byte). Every other text (empty, a namespace
// with no id, a second tilde, whitespace, any other byte, a part over
// its cap) is refused with an error wrapping ErrBadID, and k is left
// unchanged.
func (k *SessionKey) UnmarshalText(text []byte) error {
	s := string(text)
	key := SessionKey{ID: s}
	if ns, id, ok := strings.Cut(s, keySep); ok {
		key = SessionKey{Namespace: ns, ID: id}
		if ns == "" {
			return fmt.Errorf("%w: session key %q: empty namespace before %q", ErrBadID, s, keySep)
		}
	}
	if err := key.valid(); err != nil {
		return fmt.Errorf("session key %q: %w", s, err)
	}
	*k = key
	return nil
}

// valid checks k's parts against the session id grammar; every refusal,
// one over a cap included, wraps ErrBadID.
func (k SessionKey) valid() error {
	if err := ValidSessionID(k.ID); err != nil {
		return badKey(err)
	}
	if err := validNamespace(k.Namespace); err != nil {
		return badKey(err)
	}
	return nil
}

// badKey makes err, a refusal of a key's part, wrap ErrBadID: a
// *CapError does not.
func badKey(err error) error {
	if errors.Is(err, ErrBadID) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrBadID, err)
}

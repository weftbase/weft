package journal

import (
	"slices"
	"strconv"
	"strings"
)

// The sorted writer of the canonical encoding (see Canonicalize).

// appendInt writes an integer in minimal decimal; anything else is refused.
func appendInt(out []byte, s string) ([]byte, error) {
	if v, err := strconv.ParseInt(s, 10, 64); err == nil {
		return strconv.AppendInt(out, v, 10), nil
	}
	if v, err := strconv.ParseUint(s, 10, 64); err == nil {
		return strconv.AppendUint(out, v, 10), nil
	}
	return nil, Errorf(ErrNotCanonical, "number %s is not an integer in [-2^63, 2^64-1]", s)
}

// member is one object member in canonical form.
type member struct {
	key string
	val []byte
}

// appendObject writes ms as an object sorted by key bytes.
func appendObject(out []byte, ms []member) []byte {
	slices.SortFunc(ms, func(a, b member) int { return strings.Compare(a.key, b.key) })
	out = append(out, '{')
	for i, m := range ms {
		if i > 0 {
			out = append(out, ',')
		}
		out = append(appendString(out, m.key), ':')
		out = append(out, m.val...)
	}
	return append(out, '}')
}

// shortEscapes holds the two-character escapes; other bytes below 0x20
// are written \u00xx.
var shortEscapes = [0x60]byte{'"': '"', '\\': '\\', '\b': 'b', '\f': 'f', '\n': 'n', '\r': 'r', '\t': 't'}

// appendString writes s (valid UTF-8) with RFC 8785's minimal escapes.
// Runs that need no escape are copied whole.
func appendString(out []byte, s string) []byte {
	const hex = "0123456789abcdef"
	out = append(out, '"')
	run := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x20 && c != '"' && c != '\\' {
			continue
		}
		out = append(out, s[run:i]...)
		run = i + 1
		if shortEscapes[c] != 0 {
			out = append(out, '\\', shortEscapes[c])
		} else {
			out = append(out, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xf])
		}
	}
	out = append(out, s[run:]...)
	return append(out, '"')
}

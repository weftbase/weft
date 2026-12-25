package journal

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Canonical encoding, "weft canonical" JSON (J7). The rules,
// for envelope, header, head and ext:
//
//   - JSON with no insignificant whitespace.
//   - Object keys sorted by their UTF-8 bytes. Duplicate keys are refused.
//   - Numbers are integers only, in [-2^63, 2^64-1], written in minimal
//     decimal ("-0" is written "0"). A fraction or an exponent is refused.
//   - Strings must be valid UTF-8 with no lone surrogate. They are written
//     with the minimal escapes of RFC 8785: \" \\ \b \f \n \r \t, other
//     code points below U+0020 as \u00xx (lowercase hex), all else literal.
//   - Timestamps are RFC 3339 UTC with exactly three fraction digits.
//   - In the envelope and header, a zero field is omitted (CanonicalEnvelope).
//
// encoding/json tokenizes; the sorted writer (canonwrite.go) writes. Stores keep the
// bytes as written and never re-encode them; payload bytes are never
// canonicalised.

// maxDepth bounds nesting, so hostile input cannot exhaust the stack.
const maxDepth = 64

// Canonicalize parses raw as JSON and returns its canonical bytes. It is
// data-only: no type hooks run. Input with no canonical form is refused
// with ErrNotCanonical.
func Canonicalize(raw []byte) ([]byte, error) { return canonicalize(raw, 0) }

// canonicalize is Canonicalize for a value nested depth levels inside the
// document being written, so the whole document stays within maxDepth.
// The bytes it returns are never raw's own.
func canonicalize(raw []byte, depth int) ([]byte, error) {
	if out, ok := scanRewrite(raw, depth); ok {
		return out, nil
	}
	return rewrite(raw, depth)
}

// canonicalView is canonicalize for a caller that only reads the result:
// raw itself when it is in canonical form.
func canonicalView(raw []byte, depth int) ([]byte, error) {
	if isCanonical(raw, depth) {
		return raw, nil
	}
	return canonicalize(raw, depth)
}

// rewrite is canonicalize for any raw: it reads every token and writes the
// canonical form anew.
func rewrite(raw []byte, depth int) ([]byte, error) {
	if !utf8.Valid(raw) {
		return nil, Errorf(ErrNotCanonical, "invalid UTF-8")
	}
	c := canon{raw: raw, dec: json.NewDecoder(bytes.NewReader(raw))}
	c.dec.UseNumber()
	out, err := c.value(make([]byte, 0, len(raw)), depth)
	if err != nil {
		return nil, err
	}
	if _, err := c.dec.Token(); !errors.Is(err, io.EOF) {
		return nil, Errorf(ErrNotCanonical, "trailing data at byte %d", c.dec.InputOffset())
	}
	return out, nil
}

// canon walks encoding/json's token stream over raw.
type canon struct {
	raw []byte
	dec *json.Decoder
}

// token returns the next token. The decoder writes U+FFFD for a lone
// surrogate escape, so a string holding more U+FFFD than its literal
// spells out is refused.
func (c *canon) token() (json.Token, error) {
	start := c.dec.InputOffset()
	t, err := c.dec.Token()
	if err != nil {
		return nil, Errorf(ErrNotCanonical, "at byte %d: %v", c.dec.InputOffset(), err)
	}
	if s, ok := t.(string); ok && strings.ContainsRune(s, utf8.RuneError) {
		lit := c.raw[start:c.dec.InputOffset()]
		if strings.Count(s, string(utf8.RuneError)) > replacements(lit[bytes.IndexByte(lit, '"'):]) {
			return nil, Errorf(ErrNotCanonical, "lone surrogate before byte %d", c.dec.InputOffset())
		}
	}
	return t, nil
}

// replacements counts the U+FFFD a JSON string literal spells out:
// literal ones and \ufffd escapes.
func replacements(lit []byte) int {
	n := bytes.Count(lit, []byte(string(utf8.RuneError)))
	for i := 0; i < len(lit); i++ {
		if lit[i] == '\\' {
			if i+5 < len(lit) && lit[i+1] == 'u' && strings.EqualFold(string(lit[i+2:i+6]), "fffd") {
				n++
			}
			i++ // skip the escaped byte, so `\\ufffd` is not an escape
		}
	}
	return n
}

// value reads one JSON value and appends its canonical form to out.
func (c *canon) value(out []byte, depth int) ([]byte, error) {
	if depth > maxDepth {
		return nil, Errorf(ErrNotCanonical, "nesting deeper than %d", maxDepth)
	}
	t, err := c.token()
	if err != nil {
		return nil, err
	}
	switch v := t.(type) {
	case json.Delim: // '[' or '{': Token refuses a closer here
		if v == '[' {
			out = append(out, '[')
			for i := 0; c.dec.More(); i++ {
				if i > 0 {
					out = append(out, ',')
				}
				if out, err = c.value(out, depth+1); err != nil {
					return nil, err
				}
			}
			if _, err := c.token(); err != nil { // the closer
				return nil, err
			}
			return append(out, ']'), nil
		}
		return c.object(out, depth)
	case string:
		return appendString(out, v), nil
	case json.Number:
		return appendInt(out, string(v))
	case bool:
		return strconv.AppendBool(out, v), nil
	default: // nil: JSON null
		return append(out, "null"...), nil
	}
}

// span is one object member written in place: its key and the bytes
// [start, end) of the member ("key":value) in the output.
type span struct {
	key        string
	start, end int
}

// object reads the members of an object whose '{' was read and appends
// the object in canonical form. Members are written in place in input
// order; only when the keys are not in strictly increasing byte order are
// they sorted (refusing a duplicate key) and rewritten, so canonical input
// is written in one pass.
func (c *canon) object(out []byte, depth int) ([]byte, error) {
	at := len(out)
	out = append(out, '{')
	var ms []span
	sorted := true
	for c.dec.More() {
		kt, err := c.token()
		if err != nil {
			return nil, err
		}
		k := kt.(string)
		if n := len(ms); n > 0 {
			if k <= ms[n-1].key {
				sorted = false
			}
			out = append(out, ',')
		}
		start := len(out)
		out = append(appendString(out, k), ':')
		if out, err = c.value(out, depth+1); err != nil {
			return nil, err
		}
		ms = append(ms, span{k, start, len(out)})
	}
	if _, err := c.token(); err != nil { // the closer
		return nil, err
	}
	if !sorted {
		slices.SortStableFunc(ms, func(a, b span) int { return strings.Compare(a.key, b.key) })
		for i := 1; i < len(ms); i++ {
			if ms[i].key == ms[i-1].key {
				return nil, Errorf(ErrNotCanonical, "duplicate key %q", ms[i].key)
			}
		}
		written := slices.Clone(out[at:])
		out = append(out[:at], '{')
		for i, m := range ms {
			if i > 0 {
				out = append(out, ',')
			}
			out = append(out, written[m.start-at:m.end-at]...)
		}
	}
	return append(out, '}'), nil
}

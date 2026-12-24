package prompt

import (
	"crypto/sha256"
	"encoding/hex"
	"math"
	"slices"
	"strconv"
	"strings"
)

// versionOf is the prompt's id: a tag for this way of counting, and the
// hash of the canonical form. Another way to count takes another tag, so
// an id someone stored always means what it meant.
func versionOf(text string, values []Value) string {
	sum := sha256.Sum256(canonical(text, values))
	return "p1:" + hex.EncodeToString(sum[:])
}

// canonical writes what a version counts as JSON in the form of RFC 8785:
// no white space, sorted keys, its rules for strings and numbers. The
// values are sorted by name, and default is there only when declared.
// Golden vectors in version_test.go fix the bytes.
func canonical(text string, values []Value) []byte {
	b := append([]byte(nil), `{"text":`...)
	b = appendString(b, text)
	b = append(b, `,"values":[`...)
	for i, v := range slices.SortedFunc(slices.Values(values), func(a, b Value) int {
		return strings.Compare(a.Name, b.Name)
	}) {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, '{')
		if v.Default != nil {
			b = append(b, `"default":`...)
			b = appendValue(b, v.Default)
			b = append(b, ',')
		}
		b = append(b, `"name":`...)
		b = appendString(b, v.Name)
		b = append(b, `,"type":`...)
		b = appendString(b, v.Type)
		b = append(b, '}')
	}
	return append(b, `]}`...)
}

// appendValue writes a default or a converted value.
func appendValue(b []byte, v any) []byte {
	switch v := v.(type) {
	case bool:
		return strconv.AppendBool(b, v)
	case float64:
		return appendNumber(b, v)
	case number:
		return appendNumber(b, float64(v))
	case string:
		return appendString(b, v)
	}
	panic("prompt: a value of an unknown type") // convert and readDefault make no other
}

// appendString writes s, valid UTF-8, as RFC 8785 does: only the quote, the
// backslash and the characters below U+0020 are escaped.
func appendString(b []byte, s string) []byte {
	b = append(b, '"')
	for i := range len(s) {
		c := s[i]
		if short := strings.IndexByte("\"\\\b\f\n\r\t", c); short >= 0 {
			b = append(b, '\\', `"\bfnrt`[short])
		} else if c < 0x20 {
			b = append(b, '\\', 'u', '0', '0', "0123456789abcdef"[c>>4], "0123456789abcdef"[c&0xf])
		} else {
			b = append(b, c)
		}
	}
	return append(b, '"')
}

// appendNumber writes f, finite and not -0, as ECMAScript does: the
// shortest digits that read back as f, with an exponent below 1e-6 and
// from 1e21.
func appendNumber(b []byte, f float64) []byte {
	if abs := math.Abs(f); f == 0 || abs >= 1e-6 && abs < 1e21 {
		return strconv.AppendFloat(b, f, 'f', -1, 64)
	}
	s := strconv.FormatFloat(f, 'e', -1, 64)
	return append(b, strings.Replace(s, "e-0", "e-", 1)...) // Go writes 1e-07
}

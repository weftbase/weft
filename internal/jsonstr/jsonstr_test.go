package jsonstr_test

import (
	"errors"
	"testing"

	"github.com/weftbase/weft/internal/jsonstr"
)

// rawJSON is a json.Marshaler that emits its bytes as written.
type rawJSON string

func (r rawJSON) MarshalJSON() ([]byte, error) { return []byte(r), nil }

// ptrJSON implements json.Marshaler on its pointer only.
type ptrJSON struct{ out string }

func (p *ptrJSON) MarshalJSON() ([]byte, error) { return []byte(p.out), nil }

// text is an encoding.TextMarshaler that returns its bytes as written.
type text string

func (t text) MarshalText() ([]byte, error) { return []byte(t), nil }

// failing is a json.Marshaler that fails: encoding/json reports it.
type failing struct{}

func (failing) MarshalJSON() ([]byte, error) { return nil, errors.New("no") }

const bad = "a\xffb" // invalid UTF-8

func TestValid(t *testing.T) {
	cases := []struct {
		name string
		v    any
		want bool
	}{
		{"nil", nil, true},
		{"string", "héllo", true},
		{"string invalid UTF-8", bad, false},
		{"pointer to invalid string", func() *string { s := bad; return &s }(), false},
		{"bytes skipped", []byte(bad), true},
		{"slice", []string{"ok", bad}, false},
		{"array", [2]string{"ok", "fine"}, true},
		{"struct field", struct{ A, B string }{"ok", bad}, false},
		{"unexported-free struct ok", struct{ A string }{"ok"}, true},
		{"map key", map[string]int{bad: 1}, false},
		{"map value", map[string]string{"k": bad}, false},
		{"map ok", map[string]string{"k": "v"}, true},
		{"nested", map[string]any{"a": []any{map[string]any{"b": bad}}}, false},
		{"nested ok", map[string]any{"a": []any{map[string]any{"b": "c"}}}, true},
		{"Marshaler ok", rawJSON(`"ok"`), true},
		{"Marshaler invalid UTF-8", rawJSON(`"` + bad + `"`), false},
		{"Marshaler failing", failing{}, true},
		{"pointer Marshaler on addressable value", &struct{ P ptrJSON }{ptrJSON{`"\ud800"`}}, false},
		{"TextMarshaler ok", text("ok"), true},
		{"TextMarshaler invalid UTF-8", text(bad), false},
		{"TextMarshaler map key", map[text]int{text(bad): 1}, false},
		{"TextMarshaler map key ok", map[text]int{text("k"): 1}, true},
		// A TextMarshaler's bytes are encoded as a Go string: a backslash
		// in them is a literal backslash, never an escape.
		{"TextMarshaler backslash-u is literal", text(`\ud800`), true},
		{"lone high surrogate", rawJSON(`"\ud800"`), false},
		{"lone high surrogate upper-case hex", rawJSON(`"\uD800x"`), false},
		{"lone low surrogate", rawJSON(`"\udc00"`), false},
		{"high then non-low escape", rawJSON(`"\ud800A"`), false},
		{"high then high", rawJSON(`"\ud800\ud800"`), false},
		{"reversed pair", rawJSON(`"\ude00\ud83d"`), false},
		{"valid pair", rawJSON(`"😀"`), true},
		{"valid pair upper-case", rawJSON(`"😀"`), true},
		{"escaped backslash then u", rawJSON(`"\\ud800"`), true},
		{"lone surrogate in a key", rawJSON(`{"\udfff":1}`), false},
		{"lone surrogate nested", map[string]any{"a": []any{rawJSON(`["x","\ud800"]`)}}, false},
		{"plain escapes", rawJSON(`"a\n\"é"`), true},
	}
	for _, c := range cases {
		if got := jsonstr.Valid(c.v); got != c.want {
			t.Errorf("%s: Valid = %v, want %v", c.name, got, c.want)
		}
	}
}

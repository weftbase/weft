package core

import (
	"encoding/json"
	"errors"
	"math/rand/v2"
	"strings"
	"testing"
)

var plainSchemas = []*Schema{
	nil,
	{},
	{Properties: map[string]*Schema{
		"path": {Type: "string"},
		"opts": {Properties: map[string]*Schema{"path": {}, "Deep": {}}},
		"tags": {Items: &Schema{Properties: map[string]*Schema{"a": {}}}},
		"env":  {AdditionalProperties: &Schema{Properties: map[string]*Schema{"a": {}}}},
	}},
}

// agree fails when plainArgs takes arguments the token reader refuses.
func agree(t *testing.T, args string) (plain bool) {
	t.Helper()
	for _, s := range plainSchemas {
		def := &ToolDef{Name: "t", InputSchema: s}
		if plainArgs(s, []byte(args)) {
			plain = true
			if err := checkArgTokens(def, json.RawMessage(args)); err != nil {
				t.Fatalf("plainArgs takes %q, refused with %v", args, err)
			}
		}
	}
	return plain
}

// TestPlainArgs: plainArgs never takes what checkArgTokens refuses, on
// random near-JSON, and does take ordinary arguments.
func TestPlainArgs(t *testing.T) {
	for _, args := range []string{`{}`, ` { "path" : "a\"}{" , "tags" : [ 1 , {"a":null} , [ ] ] , "opts":{"path":-1.5e3,"Deep":true} } `,
		`{"env":{"X":{"a":1},"x":{"a":2}}}`} {
		if !plainArgs(plainSchemas[2], []byte(args)) {
			t.Errorf("not taken as plain: %s", args)
		}
		agree(t, args)
	}
	for _, args := range []string{``, `null`, `"{}"`, `[]`, `{"path":1,"path":2}`, `{"PATH":1}`, `{"path":1,"p\u0061th":2}`, `{"opts":{"deep":1}}`,
		`{"tags":[{"A":1}]}`, `{"env":{"x":{"A":1}}}`, `{} {}`, `{"path":1} x`, `{"path":`, `{"other":1}`, `{"pat\u212a":1}`} {
		if plainArgs(plainSchemas[2], []byte(args)) {
			t.Errorf("taken as plain: %s", args)
		}
	}
	rnd := rand.New(rand.NewPCG(3, 4))
	var value func(b *strings.Builder, depth int)
	pick := func(ss ...string) string { return ss[rnd.IntN(len(ss))] }
	value = func(b *strings.Builder, depth int) {
		switch k := rnd.IntN(6); {
		case depth == 0 || k < 3 && depth < 4:
			b.WriteString("{")
			for i := range rnd.IntN(4) {
				if i > 0 {
					b.WriteString(",")
				}
				b.WriteString(pick(`"path"`, `"PATH"`, `"opts"`, `"tags"`, `"env"`, `"a"`, `"A"`, `"Deep"`, `"\u0061"`, `"é"`, `""`) + pick(":", " : "))
				value(b, depth+1)
			}
			b.WriteString(pick("}", " }"))
		case k == 3 && depth < 4:
			b.WriteString("[")
			for i := range rnd.IntN(3) {
				if i > 0 {
					b.WriteString(pick(",", " , "))
				}
				value(b, depth+1)
			}
			b.WriteString("]")
		default:
			b.WriteString(pick("1", "-1.5e3", "true", "null", `"x"`, `"}\\\""`, `"\\"`, "\"\u2028\"", " 7 "))
		}
	}
	plain := 0
	for range 200_000 {
		var b strings.Builder
		value(&b, 0)
		s := b.String()
		if rnd.IntN(8) == 0 {
			i := rnd.IntN(len(s))
			s = s[:i] + pick("", "{", `"`, ",", "\\", "\xff") + s[min(i+rnd.IntN(2), len(s)):]
		}
		if agree(t, s) {
			plain++
		}
	}
	if plain < 20_000 {
		t.Fatalf("only %d of the samples are plain", plain)
	}
}

// FuzzPlainArgs is TestPlainArgs on any bytes.
func FuzzPlainArgs(f *testing.F) {
	f.Add(`{"path":"a","tags":[{"a":1}],"opts":{"Deep":true}}`)
	f.Add(`{"PATH":1,"path":"\u0070"}`)
	f.Fuzz(func(t *testing.T, args string) { agree(t, args) })
}

// TestDecodeInputOwnBytes: an UnmarshalJSON of the tool's input that writes
// over the bytes it gets does not reach the call's arguments.
func TestDecodeInputOwnBytes(t *testing.T) {
	args := json.RawMessage(`{"f":"abc"}`)
	for _, strict := range []bool{false, true} {
		if _, err := decodeInput[struct {
			F overwriter `json:"f"`
		}]("t", args, strict); err != nil {
			t.Fatal(err)
		}
		if string(args) != `{"f":"abc"}` {
			t.Fatalf("strict %v: the arguments are now %s", strict, args)
		}
	}
}

type overwriter struct{}

func (*overwriter) UnmarshalJSON(b []byte) error {
	clear(b)
	return nil
}

// onceIn takes each token once, as a one-time code does.
type onceIn struct {
	Token oneTime `json:"token"`
	N     int     `json:"n"`
}

type oneTime string

var onceUsed = map[string]int{}

func (o *oneTime) UnmarshalJSON(b []byte) error {
	*o = oneTime(b)
	if onceUsed[string(b)]++; onceUsed[string(b)] > 1 {
		return errors.New("token used before")
	}
	var syntax any
	if string(b) == `"bad"` {
		return json.Unmarshal([]byte("{"), &syntax)
	}
	return nil
}

// TestDecodeInputOnce: an input's UnmarshalJSON runs once whatever is wrong
// with the arguments, and the error is about what was wrong.
func TestDecodeInputOnce(t *testing.T) {
	for args, want := range map[string]struct {
		calls int
		err   string
	}{
		`{"token":"a","n":1}`:   {1, ""},
		`{"token":"b","n":"x"}`: {1, `field "n"`},
		`{"token":"bad","n":1}`: {1, "unexpected end"},
		`{"token":"c"} {}`:      {1, "trailing data"},
		`{"token":"d"`:          {0, "unexpected"},
	} {
		clear(onceUsed)
		_, err := decodeInput[onceIn]("t", json.RawMessage(args), false)
		n := 0
		for _, c := range onceUsed {
			n += c
		}
		if n != want.calls || (err == nil) != (want.err == "") || err != nil && !strings.Contains(err.Error(), want.err) {
			t.Errorf("%s: %d calls, %v; want %d and %q", args, n, err, want.calls, want.err)
		}
	}
}

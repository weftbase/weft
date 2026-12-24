package prompt

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
)

func mustParse(t testing.TB, source string) *Prompt {
	t.Helper()
	p, err := Parse("p", []byte(source))
	if err != nil {
		t.Fatalf("Parse: %v\n%s", err, source)
	}
	return p
}

// typed declares one value of each type, required.
const typed = "---\nvalues:\n  s: string\n  n: number\n  b: boolean\n---\n"

func TestLoad(t *testing.T) {
	fsys := fstest.MapFS{
		"prompts/support.md":    {Data: []byte("Hi.")},
		"prompts/bad.md":        {Data: []byte("---\nvalues:\n  a: string\n---\nHi\n{{.x}}")},
		"prompts/support.txt":   {Data: []byte("Hi.")},
		"prompts/-x.md":         {Data: []byte("Hi.")},
		"prompts/.md":           {Data: []byte("Hi.")},
		"prompts/two words.md":  {Data: []byte("Hi.")},
		"prompts/v1.support.md": {Data: []byte("Hi.")},
	}
	p, err := Load(fsys, "prompts/support.md")
	if err != nil || p.Name() != "support" {
		t.Fatalf("name %q, %v", p.Name(), err)
	}
	if p, err := Load(fsys, "prompts/v1.support.md"); err != nil || p.Name() != "v1.support" {
		t.Fatalf("%v", err)
	}
	if _, err := Load(fsys, "prompts/none.md"); !errors.Is(err, fs.ErrNotExist) || !strings.Contains(err.Error(), "prompts/none.md") {
		t.Errorf("missing file: %v", err)
	}
	for path, want := range map[string]string{
		"prompts/bad.md":       `prompt: prompts/bad.md:6: value "x" is not declared in the header`,
		"prompts/support.txt":  "prompt: prompts/support.txt: a prompt file ends in .md",
		"prompts/-x.md":        "prompt: prompts/-x.md: ",
		"prompts/.md":          "prompt: prompts/.md: ",
		"prompts/two words.md": "prompt: prompts/two words.md: ",
	} {
		if p, err := Load(fsys, path); p != nil || err == nil || !strings.HasPrefix(err.Error(), want) {
			t.Errorf("Load(%q) = %v\nwant %s", path, err, want)
		}
	}
}

func TestParseName(t *testing.T) {
	for _, name := range []string{"", "a b", "../a", "-a", strings.Repeat("a", 65)} {
		if _, err := Parse(name, []byte("Hi.")); err == nil {
			t.Errorf("Parse(%q): no error", name)
		}
	}
}

// Every refusal of a header, with its line.
func TestHeaderRefused(t *testing.T) {
	long := strings.Repeat("a", 65)
	for _, tt := range []struct{ header, want string }{
		{"model: x", `2: "model" is not allowed: a prompt file holds only text and values; set it in Go code`},
		{"values:\n  a: string\nconfig: {}", `4: "config" is not allowed: a prompt file holds only text and values`},
		{"settings: 1", `2: "settings" is not allowed: a prompt file holds only text and values`},
		{"tools: []", `2: "tools" is not allowed: a prompt file holds only text and values`},
		{"output: 1", `2: "output" is not allowed: a prompt file holds only text and values`},
		{"# note\nname: x", `3: unknown key "name": the only header key is "values"`},
		{"Values: {}", `2: unknown key "Values"`},
		{"customer: string", `2: unknown key "customer"`},

		{"values: {}\nvalues: {}", `3: "values" is given twice`},
		{"values:\n  a: string\n  b: string\n  a: number", `5: "a" is given twice`},
		{"values:\n  a: string\n  \"a\": number", `4: "a" is given twice`},
		{"values:\n  a:\n    type: string\n    type: number", `5: "type" is given twice`},

		{"values:\n  a: &x string\n  b: *x", "3: anchors, aliases and tags are not allowed"},
		{"values:\n  a: *x", "3: "},
		{"values: &x {a: string}", "2: anchors, aliases and tags are not allowed"},
		{"&x values: {a: string}", "2: anchors, aliases and tags are not allowed"},
		{"&x\nvalues: {a: string}", "anchors, aliases and tags are not allowed"},
		{"values:\n  a: {type: string, default: !!str 5}", "3: anchors, aliases and tags are not allowed"},
		{"values:\n  a: !text string", "3: anchors, aliases and tags are not allowed"},
		{"values:\n  <<: {a: string}", `3: value name "<<"`},

		{"values:\n  a: ! string", "3: anchors, aliases and tags are not allowed"},
		{"values: !", "2: anchors, aliases and tags are not allowed"},
		{"values: !\n  a: string", "2: anchors, aliases and tags are not allowed"},
		{"! values: {a: string}", "2: anchors, aliases and tags are not allowed"},
		{"!\nvalues: {a: string}", "2: anchors, aliases and tags are not allowed"},
		{"values:\n  a: {type: number, default: ! 5}", "3: anchors, aliases and tags are not allowed"},
		{"values:\n  a: {type: string, default: ! '5'}", "3: anchors, aliases and tags are not allowed"},

		{"values:\n  a: string # note\u2028  b: string", "3: the character U+2028 "},
		{"values:\n  a: {type: string, default: \"x \u2029 y\"}", "3: the character U+2029 "},
		{"values:\n  a: string\n  # \ufffe", "4: the character U+FFFE "},
		{"values:\n  a: string\n  # \uffff", "4: the character U+FFFF "},
		{"values:\n  a: string\n\ufeff  b: string", "4: the character U+FEFF "},
		{"\ufeffvalues: {}", "2: the character U+FEFF "},

		{"values:\n  a: \"x\n  b: string\n  c: string", "while scanning a quoted scalar, from line 3)"},
		{"values:\n  a: 'x\n  b: string", "while scanning a quoted scalar, from line 3)"},
		{"values: {a: string\nb: c\nd: e", "while parsing a flow mapping, from line 2)"},

		{"values: {}\n...\nvalues: {}", "3: the header holds one YAML document"},
		{"values: {}\n--- {}", "3: the header holds one YAML document"},
		{"%YAML 1.2", "the header is not valid YAML"},
		{"values: [", "the header is not valid YAML"},
		{"values:\n\ta: string", "3: the header is not valid YAML"},
		{"values:\n  a: \"\x01\"", "3: the character U+0001 "},
		{"hello", "2: the header must be"},
		{"[values]", "2: the header must be"},
		{"values: string", `2: "values" must be`},
		{"values: [a]", `2: "values" must be`},
		{"? [a]\n: 1", "2: a key must be a plain word"},

		{"values:\n  a-b: string", `3: value name "a-b"`},
		{"values:\n  1a: string", `3: value name "1a"`},
		{"values:\n  a.b: string", `3: value name "a.b"`},
		{"values:\n  \"\": string", `3: value name ""`},
		{"values:\n  e\u0301: string", "3: value name "},
		{"values:\n  prénom: string", "3: value name "},
		{"values:\n  a\u0661: string", "3: value name "},
		{"values:\n  " + long + ": string", "3: value name "},

		{"values:\n  a:", `3: value "a" has no type`},
		{"values:\n  a: {default: x}", `3: value "a" has no type`},
		{"values:\n  a: {type: }", `3: value "a" has no type`},
		{"values:\n  a: integer", `3: value "a" has the unknown type "integer": use string, number or boolean`},
		{"values:\n  a: String", `3: value "a" has the unknown type "String"`},
		{"values:\n  a: list", `3: value "a" has the unknown type "list"`},
		{"values:\n  a: [string]", `3: value "a" must be`},
		{"values:\n  a: {type: [string]}", `3: value "a"`},
		{"values:\n  a:\n    type: string\n    required: true", `5: value "a" has the unknown key "required"`},
		{"values:\n  a: {type: string, description: [x]}", `3: value "a": the description must be text`},
		{"values:\n  a: {type: string, description: 5}", `3: value "a": the description must be text; put it in quotes`},
	} {
		_, err := Parse("p", []byte("---\n"+tt.header+"\n---\ntext"))
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("header %q\n got %v\nwant %s", tt.header, err, tt.want)
			continue
		}
		if !strings.HasPrefix(err.Error(), "prompt: p:") {
			t.Errorf("header %q: no file in %v", tt.header, err)
		}
		if strings.Contains(err.Error(), "p:0:") {
			t.Errorf("header %q: no line in %v", tt.header, err)
		}
	}
}

// A default has the declared type as YAML reads it; nothing is converted.
func TestDefaults(t *testing.T) {
	const quote, number, boolean = "put it in quotes", "must be a number", "must be true or false"
	for _, tt := range []struct {
		typ, yaml string
		want      any    // the default
		refused   string // or the reason
	}{
		{"string", "friendly", "friendly", ""},
		{"string", `""`, "", ""},
		{"string", `"no"`, "no", ""},
		{"string", "'5'", "5", ""},
		{"string", `"a\L\Pb"`, "a\u2028\u2029b", ""},
		{"string", "no thanks", "no thanks", ""},
		{"string", "|\n      a\n      b", "a\nb\n", ""},
		{"string", "no", nil, quote},
		{"string", "Yes", nil, quote},
		{"string", "OFF", nil, quote},
		{"string", "n", nil, quote},
		{"string", "true", nil, quote},
		{"string", "5", nil, quote},
		{"string", "9.5", nil, quote},
		{"string", "0x10", nil, quote},
		{"string", "2026-12-24", nil, quote},
		{"string", "~", nil, quote},
		{"string", "null", nil, quote},
		{"string", "", nil, quote},
		{"string", "[a]", nil, "must be a string"},
		{"string", "{a: b}", nil, "must be a string"},

		{"number", "3", 3.0, ""},
		{"number", "-2.50", -2.5, ""},
		{"number", "1e21", 1e21, ""},
		{"number", "-0", 0.0, ""},
		{"number", "9007199254740992", 9007199254740992.0, ""},
		{"number", "-9007199254740992", -9007199254740992.0, ""},
		{"number", "9007199254740993", nil, "2^53"},
		{"number", "-9007199254740993", nil, "2^53"},
		{"number", "99999999999999999999", nil, "2^53"},
		{"number", "1e400", nil, "too large"},
		{"number", ".inf", nil, number},
		{"number", ".nan", nil, number},
		{"number", "0x10", nil, number},
		{"number", "010", nil, number},
		{"number", "1_000", nil, number},
		{"number", "+5", nil, number},
		{"number", ".5", nil, number},
		{"number", `"3"`, nil, number},
		{"number", "true", nil, number},
		{"number", "", nil, number},
		{"number", "[1]", nil, number},

		{"boolean", "true", true, ""},
		{"boolean", "false", false, ""},
		{"boolean", "no", nil, boolean},
		{"boolean", "yes", nil, boolean},
		{"boolean", "0", nil, boolean},
		{"boolean", `"true"`, nil, boolean},
		{"boolean", "", nil, boolean},
	} {
		// The default comes before the type: the order of the keys is free.
		p, err := Parse("p", []byte("---\nvalues:\n  a:\n    default: "+tt.yaml+"\n    type: "+tt.typ+"\n---\nx"))
		if tt.refused != "" {
			if err == nil || !strings.Contains(err.Error(), tt.refused) || !strings.HasPrefix(err.Error(), `prompt: p:4: the default of value "a"`) {
				t.Errorf("%s default %s: got %v, want %s", tt.typ, tt.yaml, err, tt.refused)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s default %s: %v", tt.typ, tt.yaml, err)
			continue
		}
		got := p.Values()[0].Default
		if got != tt.want {
			t.Errorf("%s default %s = %#v, want %#v", tt.typ, tt.yaml, got, tt.want)
		}
		if f, ok := got.(float64); ok && f == 0 && math.Signbit(f) {
			t.Errorf("%s default %s stays -0", tt.typ, tt.yaml)
		}
	}
}

func TestFileRefused(t *testing.T) {
	for _, tt := range []struct{ source, want string }{
		{"ok\nbad \xff", "2: not valid UTF-8"},
		{"\xff\xfeH\x00i\x00", "1: not valid UTF-8"},
		{"---\nvalues: {}\ntext", "1: the header is not closed"},
		{"---", "1: the header is not closed"},
		{"\n---\nvalues: {}\n---\ntext", "2: a header starts on the first line"},
		{" ---\nvalues: {}\n---\ntext", "1: a header starts on the first line"},
		{"", "the file has no text"},
		{"\ufeff \n\t\n", "the file has no text"},
		{"---\nvalues: {}\n---\n\n", "the file has no text"},
		{"{{/* later */}}", "the file has no text"},
		{" {{- /* later */ -}} \n{{/* and this */}}", "the file has no text"},
		{strings.Repeat("a", 256<<10+1), "256 KiB"},
	} {
		_, err := Parse("p", []byte(tt.source))
		if err == nil || !strings.HasPrefix(err.Error(), "prompt: p") || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%.40q: got %v, want %s", tt.source, err, tt.want)
		}
	}
}

func TestFileAccepted(t *testing.T) {
	for source, want := range map[string]string{
		"---\n---\nHi":                               "Hi",
		"---\n\n# only a comment\n---\nHi":           "Hi",
		"---\nvalues:\n---\nHi":                      "Hi",
		"---\nvalues: {}\n---\nHi":                   "Hi",
		"--- \t\nvalues: {}\n--- \nHi":               "Hi",
		"---\n# {\"a\"}\n---\nHi\u2028\ufeff\uffff!": "Hi\u2028\ufeff\uffff!", // only the header is strict
		"---\n---\n---\nHi\n---":                     "---\nHi\n---",          // the text may hold rules of its own
		"A title\n---\nHi":                           "A title\n---\nHi",
		"----\nHi":                                   "----\nHi",
		"\ufeffHi":                                   "Hi",
		"Hi } { \\{ \"$x\" <b>":                      "Hi } { \\{ \"$x\" <b>",
		strings.Repeat("a", 256<<10):                 strings.Repeat("a", 256<<10),
	} {
		p, err := Parse("p", []byte(source))
		if err != nil {
			t.Errorf("%.40q: %v", source, err)
			continue
		}
		if got, err := p.Render(nil); err != nil || got != want {
			t.Errorf("%.40q rendered %.40q, %v", source, got, err)
		}
	}
}

// Every refusal of a template, with its line. The text starts on line 7,
// and the action on line 9.
func TestTemplateRefused(t *testing.T) {
	const undeclared, only, compare = "is not declared in the header", "a prompt allows only", "cannot be compared"
	for _, tt := range []struct{ text, want string }{
		{"{{s}}", "write {{.s}}, with a dot"},
		{"{{customer}}", "write {{.customer}}, with a dot"},
		{"{{if b}}{{end}}", "write {{.b}}, with a dot"},
		{"{{if eq s \"x\"}}{{end}}", "write {{.s}}, with a dot"},
		{"{{.typo}}", `value "typo" ` + undeclared},
		{"{{.S}}", `value "S" ` + undeclared},
		{"{{if .typo}}{{end}}", `value "typo" ` + undeclared},
		{"{{if .b}}{{.typo}}{{end}}", `value "typo" ` + undeclared},
		{"{{if .b}}{{else}}{{.typo}}{{end}}", `value "typo" ` + undeclared},
		{"{{if .b}}{{else if .typo}}{{end}}", `value "typo" ` + undeclared},
		{"{{if and .b (not (eq .typo 1))}}{{end}}", `value "typo" ` + undeclared},
		{"{{.s.x}}", only},
		{"{{if .s.x}}{{end}}", only},
		{"{{(.s).x}}", only},
		{"{{(.s)}}", only},
		{"{{.}}", only},
		{"{{$}}", only},
		{"{{$.s}}", only},
		{"{{if $.b}}{{end}}", only},
		{"{{if .}}{{end}}", only},
		{"{{nil}}", ""},
		{"{{if eq .s nil}}{{end}}", only},
		{"{{3}}", only},
		{"{{true}}", only},
		{"{{.s .n}}", only},
		{"{{if .s .n}}{{end}}", only},
		{"{{\"\\xff\"}}", "not valid UTF-8"},
		{"{{if eq .s \"\\xff\"}}{{end}}", "not valid UTF-8"},

		{"{{eq .n 3}}", only},
		{"{{not .b}}", only},
		{"{{printf \"%s\" .s}}", `"printf" is not allowed`},
		{"{{html .s}}", `"html" is not allowed`},
		{"{{len .s}}", `"len" is not allowed`},
		{"{{call .s}}", `"call" is not allowed`},
		{"{{index .s 0}}", `"index" is not allowed`},
		{"{{if gt .n 3}}{{end}}", `"gt" is not allowed`},
		{"{{if lt .n 3}}{{end}}", `"lt" is not allowed`},
		{"{{if print .s}}{{end}}", `"print" is not allowed`},
		{"{{.s | html}}", only},
		{"{{if .s | not}}{{end}}", only},
		{"{{$x := .s}}", only},
		{"{{if $x := .s}}{{end}}", only},
		{"{{range .s}}{{end}}", `"range" is not allowed`},
		{"{{range 1000000000}}a{{end}}", `"range" is not allowed`},
		{"{{with .s}}{{end}}", `"with" is not allowed`},
		{"{{if .b}}{{else with .s}}{{end}}", ""},
		{"{{template \"x\"}}", `"template" and "block" are not allowed`},
		{"{{template \"p\" .}}", `"template" and "block" are not allowed`},
		{"{{block \"x\" .}}{{end}}", `"define" and "block" are not allowed`},
		{"{{define \"x\"}}{{end}}", `"define" and "block" are not allowed`},
		{"{{define \"p\"}}{{end}}", `"define" and "block" are not allowed`},
		{"{{define \"\"}}{{end}}", `"define" and "block" are not allowed`},
		{"{{break}}", ""},
		{"{{continue}}", ""},

		{"{{if eq .n \"3\"}}{{end}}", compare},
		{"{{if eq .s 3}}{{end}}", compare},
		{"{{if ne .b \"true\"}}{{end}}", compare},
		{"{{if eq .s .n}}{{end}}", compare},
		{"{{if eq .n 3 \"4\"}}{{end}}", compare},
		{"{{if eq (not .n) 3}}{{end}}", compare},
		{"{{if eq (and .s .n) 3}}{{end}}", compare},
		{"{{if and .b (eq .b 1)}}{{end}}", compare},
		{"{{if eq .n}}{{end}}", `"eq" takes`},
		{"{{if eq}}{{end}}", `"eq" takes`},
		{"{{if ne .n 1 2}}{{end}}", `"ne" takes`},
		{"{{if not .b .b}}{{end}}", `"not" takes`},
		{"{{if not}}{{end}}", `"not" takes`},
		{"{{if and}}{{end}}", `"and" takes`},
		{"{{if or}}{{end}}", `"or" takes`},

		{"{{if eq .n 'a'}}{{end}}", "write a number"},
		{"{{if eq .n 0x10}}{{end}}", "write a number"},
		{"{{if eq .n 010}}{{end}}", "write a number"},
		{"{{if eq .n 1_000}}{{end}}", "write a number"},
		{"{{if eq .n 1i}}{{end}}", "write a number"},
		{"{{if eq .n 9007199254740993}}{{end}}", "2^53"},

		{"{{}}", ""},
		{"{{.s", ""},
		{"{{.s\n}", ""},
		{"{{if .b}}", "an {{end}} is missing: every {{if}} needs one"},
		{"{{if .b}}{{else}}", "an {{end}} is missing"},
		{"{{range .s}}", "the only block a prompt allows"},
		{"{{-.s}}", "a space is needed after {{-"},
		{"{{-if .b}}{{end}}", "a space is needed after {{-"},
		{"{{end}}", ""},
		{"{{else}}", ""},
		{"{{if .b}}{{else}}{{else}}{{end}}", ""},
		{"{{.a-b}}", ""},
		{"{\"a\": {{\"b\": 1}}}", ""},
		{"{{/* open", ""},
	} {
		_, err := Parse("p", []byte(typed+"one\n\n"+tt.text+"\nend"))
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s\n got %v\nwant %s", tt.text, err, tt.want)
			continue
		}
		// A missing end is seen where the text ends.
		if s := err.Error(); !strings.HasPrefix(s, "prompt: p:9: ") && !strings.HasPrefix(s, "prompt: p:10: ") {
			t.Errorf("%s: wrong place in %v", tt.text, err)
		}
	}
}

// The line counts the header and the empty lines that are cut off, with
// every kind of line end.
func TestLines(t *testing.T) {
	for _, source := range []string{
		"---\nvalues: {}\n---\n\n\none\n{{.x}}",
		"---\r\nvalues: {}\r\n---\r\n\r\n\r\none\r\n{{.x}}",
		"\ufeff---\rvalues: {}\r---\r\r\rone\r{{.x}}",
		"---\n---\n \t\n\n  \n\n{{.x}}",
		"\n\n\n\n\n{{- /* a\n note */ -}}{{.x}}",
		"1\n2\n3\n4\n5\n6\n{{x y}}",
		"1\n2\n3\n4\n5\n6\n{{.x",
	} {
		if _, err := Parse("p", []byte(source)); err == nil || !strings.HasPrefix(err.Error(), "prompt: p:7: ") {
			t.Errorf("%q: %v", source, err)
		}
	}
	// The second place in one error is a line of the file too.
	_, err := Parse("p", []byte("---\n---\none\n{{.x\n\n"))
	if err == nil || strings.Contains(err.Error(), "ppp") || !strings.Contains(err.Error(), "p:4") {
		t.Errorf("%v", err)
	}
}

func TestRender(t *testing.T) {
	all := map[string]any{"s": "x", "n": 3, "b": true}
	for _, tt := range []struct {
		text   string
		values map[string]any
		want   string
	}{
		{"{{.s}} {{.n}} {{.b}}", all, "x 3 true"},
		{"{{if .b}}yes{{else}}no{{end}}", all, "yes"},
		{"{{if not .b}}a{{else if eq .s \"x\"}}b{{else}}c{{end}}", all, "b"},
		{"{{if eq .n 3}}yes{{end}}", all, "yes"},
		{"{{if eq .n 3.0}}yes{{end}}", all, "yes"},
		{"{{if eq .n 3.5}}yes{{else}}no{{end}}", all, "no"},
		{"{{if eq 3 .n}}yes{{end}}", all, "yes"},
		{"{{if eq .n 3e0}}yes{{end}}", all, "yes"},
		{"{{if eq .n 3.5}}yes{{end}}", map[string]any{"s": "", "n": 3.5, "b": true}, "yes"},
		{"{{if eq .n -3}}yes{{end}}", map[string]any{"s": "", "n": -3, "b": true}, "yes"},
		{"{{if eq .n 1 2 3}}yes{{end}}", all, "yes"},
		{"{{if ne .n 4}}yes{{end}}", all, "yes"},
		// Over 32 bits, for a build with GOARCH=386.
		{"{{if eq .n 3000000000 9007199254740992}}yes{{else}}no{{end}}", all, "no"},
		{"{{if eq .n 3000000000}}yes{{end}}", map[string]any{"s": "", "n": 3e9, "b": true}, "yes"},
		{"{{if ne .s \"x\"}}yes{{else}}no{{end}}", all, "no"},
		{"{{if eq .b true}}yes{{end}}", all, "yes"},
		{"{{if eq .s .s}}yes{{end}}", all, "yes"},
		{"{{if eq (and .b .b) true}}yes{{end}}", all, "yes"},
		{"{{if eq (or .n 4) 3}}yes{{end}}", all, "yes"},
		{"{{if and .b (or (eq .n 4) (not (eq .s \"y\")))}}yes{{end}}", all, "yes"},
		{"{{if .s}}full{{else}}empty{{end}}", map[string]any{"s": "", "n": 0, "b": false}, "empty"},
		{"{{if .n}}some{{else}}zero{{end}}", map[string]any{"s": "", "n": 0, "b": false}, "zero"},
		{"a{{/* note */}}b", all, "ab"},
		{"a \n{{- if .b}}\nb\n{{- end}}\nc", all, "a\nb\nc"},
		{"{{\"{{\"}}.s{{`}}`}}", all, "{{.s}}"},
	} {
		if got, err := mustParse(t, typed+tt.text).Render(tt.values); err != nil || got != tt.want {
			t.Errorf("%s = %q, %v; want %q", tt.text, got, err, tt.want)
		}
	}
}

// A value is put in as it is, whatever it looks like.
func TestRenderExact(t *testing.T) {
	p := mustParse(t, "---\nvalues:\n  v: string\n  w: {type: string, default: '{{.v}}'}\n---\nA[{{.v}}]B{{.w}}")
	for _, v := range []string{
		"", " \t x \u00a0\n\n", "a\r\nb\rc", `"q" 'a' <b> & &amp; \n \`, "{{.w}} {{.v}} {{end}} {{define \"x\"}}",
		"{{", "}}", "{{- /*", "---\nmodel: x\n---", "%s %!d(string=)", "\x00\x01\x7f", "Zoë 😀 \u2028", "<no value>",
	} {
		if got, err := p.Render(map[string]any{"v": v}); err != nil || got != "A["+v+"]B{{.v}}" {
			t.Errorf("%q rendered %q, %v", v, got, err)
		}
	}
}

func TestNumbers(t *testing.T) {
	p := mustParse(t, "---\nvalues:\n  n: number\n---\n{{.n}}")
	for _, tt := range []struct {
		given any
		want  string
	}{
		{1250000, "1250000"}, {1250000.0, "1250000"}, {9.5, "9.5"}, {-9.5, "-9.5"}, {0.1, "0.1"}, {1e-7, "0.0000001"},
		{1e21, "1000000000000000000000"}, {math.Copysign(0, -1), "0"}, {float32(0.1), "0.1"},
		{int8(-8), "-8"}, {int16(16), "16"}, {int32(32), "32"}, {int64(1 << 53), "9007199254740992"},
		{uint(1), "1"}, {uint8(8), "8"}, {uint16(16), "16"}, {uint32(32), "32"}, {uint64(1 << 53), "9007199254740992"},
		{json.Number("1250000"), "1250000"}, {json.Number("-0"), "0"}, {json.Number("1e3"), "1000"},
	} {
		if got, err := p.Render(map[string]any{"n": tt.given}); err != nil || got != tt.want {
			t.Errorf("%T %v = %q, %v; want %q", tt.given, tt.given, got, err, tt.want)
		}
	}
	for _, tt := range []struct {
		given any
		want  string
	}{
		{math.NaN(), "finite"}, {math.Inf(1), "finite"}, {math.Inf(-1), "finite"}, {float32(math.Inf(1)), "finite"},
		{int64(1<<53 + 1), "2^53"}, {int64(math.MinInt64), "2^53"}, {uint64(1<<53 + 1), "2^53"}, {uint64(math.MaxUint64), "2^53"},
		{json.Number("9007199254740993"), "2^53"}, {json.Number("1e999"), "too large"}, {json.Number("4 2"), `value "n" is not written as a number`}, {json.Number(""), `value "n" is not written as a number`},
	} {
		if _, err := p.Render(map[string]any{"n": tt.given}); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%T %v: %v, want %s", tt.given, tt.given, err, tt.want)
		}
	}
}

type secretText string

func (s secretText) String() string { return "secret-" + string(s) }

// Render names the value and the reason, never the value itself.
func TestRenderRefused(t *testing.T) {
	const secret = "s3cr3t"
	p := mustParse(t, typed+"{{.s}}{{.n}}{{.b}}")
	str := secret
	for _, tt := range []struct {
		change map[string]any
		want   string
	}{
		{map[string]any{"s": 7734}, `prompt: p: value "s" must be a string, got int`},
		{map[string]any{"s": true}, `value "s" must be a string, got bool`},
		{map[string]any{"s": nil}, `value "s" must be a string, got nil`},
		{map[string]any{"s": secretText(secret)}, `value "s" must be a string, got prompt.secretText`},
		{map[string]any{"s": errors.New(secret)}, `value "s" must be a string, got *errors.errorString`},
		{map[string]any{"s": &str}, `value "s" must be a string, got *string`},
		{map[string]any{"s": []string{secret}}, `value "s" must be a string, got []string`},
		{map[string]any{"s": []byte(secret)}, `value "s" must be a string, got []uint8`},
		{map[string]any{"s": json.Number("7734")}, `value "s" must be a string, got json.Number`},
		{map[string]any{"s": secret + "\xff"}, `value "s" is not valid UTF-8`},
		{map[string]any{"n": secret}, `value "n" must be a number, got string`},
		{map[string]any{"n": "7734"}, `value "n" must be a number, got string`},
		{map[string]any{"n": fs.FileMode(7734)}, `value "n" must be a number, got fs.FileMode`},
		{map[string]any{"b": secret}, `value "b" must be a boolean, got string`},
		{map[string]any{"b": 1}, `value "b" must be a boolean, got int`},
		{map[string]any{"other": secret}, `value "other" is not declared`},
		{map[string]any{"S": secret}, `value "S" is not declared`},
	} {
		values := map[string]any{"s": "x", "n": 1, "b": true}
		for k, v := range tt.change {
			values[k] = v
		}
		text, err := p.Render(values)
		if err == nil || text != "" || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%v = %q, %v; want %s", tt.change, text, err, tt.want)
			continue
		}
		if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "7734") {
			t.Errorf("the error prints the value: %v", err)
		}
	}
	// All problems at once, in a fixed order.
	want := `prompt: p: value "x" is not declared; value "y" is not declared; value "s" is missing; value "n" must be a number, got string; value "b" is missing`
	for range 10 {
		if _, err := p.Render(map[string]any{"n": "", "y": 1, "x": 1}); err == nil || err.Error() != want {
			t.Fatalf("got  %v\nwant %s", err, want)
		}
	}
	if _, err := new(Prompt).Render(nil); err == nil {
		t.Error("a zero Prompt renders")
	}
}

func TestLimits(t *testing.T) {
	p := mustParse(t, "---\nvalues:\n  v: string\n---\n{{.v}}"+strings.Repeat("{{.v}}", 7))
	if got, err := p.Render(map[string]any{"v": strings.Repeat("a", 32<<10)}); err != nil || len(got) != 256<<10 {
		t.Fatalf("256 KiB: %d bytes, %v", len(got), err)
	}
	if _, err := p.Render(map[string]any{"v": strings.Repeat("a", 32<<10+1)}); err == nil || !strings.Contains(err.Error(), "the text is over the limit of 256 KiB") {
		t.Errorf("over 256 KiB: %v", err)
	}
	// {"v":"…"} is 8 bytes around the value.
	one := mustParse(t, "---\nvalues:\n  v: string\n  w: {type: string, default: ''}\n---\n{{.v}}")
	if _, err := one.Render(map[string]any{"v": strings.Repeat("a", 64<<10-8)}); err != nil {
		t.Errorf("64 KiB of values: %v", err)
	}
	const over = "the values are over the limit of 64 KiB as JSON"
	if _, err := one.Render(map[string]any{"v": strings.Repeat("a", 64<<10-7)}); err == nil || !strings.Contains(err.Error(), over) {
		t.Errorf("over 64 KiB of values: %v", err)
	}
	// As JSON: a control character takes six bytes, and all values count.
	if _, err := one.Render(map[string]any{"v": strings.Repeat("\x00", 11<<10)}); err == nil || !strings.Contains(err.Error(), over) {
		t.Errorf("escaped: %v", err)
	}
	half := strings.Repeat("a", 33<<10)
	if _, err := one.Render(map[string]any{"v": half, "w": half}); err == nil || !strings.Contains(err.Error(), over) {
		t.Errorf("two values: %v", err)
	}
}

func TestValues(t *testing.T) {
	p := mustParse(t, "---\nvalues:\n  z: string\n  \"m\": {type: number, default: 3}\n  a:\n    type: boolean\n    description: |\n      two\n      lines\n---\nx")
	want := []Value{{Name: "z", Type: "string"}, {Name: "m", Type: "number", Default: 3.0}, {Name: "a", Type: "boolean", Description: "two\nlines\n"}}
	got := p.Values()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v", got)
	}
	got[0].Name, got[1].Default = "changed", 4.0
	if !reflect.DeepEqual(p.Values(), want) {
		t.Error("a caller can change the prompt's declarations")
	}
}

// The last line of the header keeps its end, so a default written with |
// is the same text wherever it stands.
func TestLastLineOfTheHeader(t *testing.T) {
	last := mustParse(t, "---\nvalues:\n  a:\n    type: string\n    default: |\n      x\n---\nx")
	first := mustParse(t, "---\nvalues:\n  a:\n    default: |\n      x\n    type: string\n---\nx")
	if got := last.Values()[0].Default; got != "x\n" || last.Version() != first.Version() {
		t.Errorf("default %q, versions %s and %s", got, last.Version(), first.Version())
	}
}

// One mistake is told once.
func TestOneError(t *testing.T) {
	_, err := Parse("p", []byte("---\n&x values: &y {a: string}\n---\nx"))
	if err == nil || strings.Contains(err.Error(), "\n") {
		t.Errorf("%v", err)
	}
	// A missing end has nothing to do with a literal brace.
	_, err = Parse("p", []byte("a {{if true}} b"))
	if err == nil || strings.Contains(err.Error(), "literal") {
		t.Errorf("%v", err)
	}
}

func TestValueNames(t *testing.T) {
	for _, name := range []string{"a", "_", "_1", "A9_", "true", "if", "eq", "nil", "Z9", strings.Repeat("a", 64)} {
		source := "---\nvalues:\n  " + name + ": string\n---\n"
		if _, err := Parse("p", []byte(source+"{{.\n"+name+"}}")); err == nil {
			t.Errorf("a line break inside {{.%s}} is accepted", name)
		}
		p, err := Parse("p", []byte(source+"{{."+name+"}}"))
		if err != nil {
			t.Error(err)
			continue
		}
		if got, err := p.Render(map[string]any{name: "v"}); err != nil || got != "v" {
			t.Errorf("%s: %q, %v", name, got, err)
		}
	}
}

func TestCheck(t *testing.T) {
	ok := []struct {
		typ   string
		given any
	}{{"string", ""}, {"number", 3}, {"number", 3.5}, {"boolean", false}}
	for _, tt := range ok {
		if err := (Value{Name: "v", Type: tt.typ}).Check(tt.given); err != nil {
			t.Error(err)
		}
	}
	for _, typ := range []string{"string", "number", "boolean", "", "list"} {
		for _, given := range []any{nil, []any{}, map[string]any{}, struct{}{}} {
			if err := (Value{Name: "v", Type: typ}).Check(given); err == nil || !strings.Contains(err.Error(), `value "v"`) {
				t.Errorf("%s takes a %T: %v", typ, given, err)
			}
		}
	}
}

// One Prompt serves every run of a program. Run with -race.
func TestParallel(t *testing.T) {
	p := mustParse(t, "---\nvalues:\n  n: number\n  s: string\n  d: {type: string, default: d}\n---\n{{if eq .n 3}}three{{else}}{{.n}}{{end}} {{.s}}{{.d}}")
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Go(func() {
			want := fmt.Sprintf("%d s%dd", i, i)
			if i == 3 {
				want = "three s3d"
			}
			for range 20 {
				if got, err := p.Render(map[string]any{"n": i, "s": fmt.Sprintf("s%d", i)}); err != nil || got != want {
					t.Errorf("%q, %v", got, err)
				}
				p.Values()[0].Name = "x"
				_ = p.Version()
			}
		})
	}
	wg.Wait()
}

// Deep nesting ends in a text or an error, not in a full stack.
func TestDeep(t *testing.T) {
	const n = 12000
	for _, text := range []string{
		strings.Repeat("{{if .b}}", n) + "x" + strings.Repeat("{{end}}", n),
		"{{if .b}}" + strings.Repeat("{{else if .b}}", n) + "{{end}}",
		"{{if " + strings.Repeat("(", n) + ".b" + strings.Repeat(")", n) + "}}{{end}}",
	} {
		if p, err := Parse("p", []byte("---\nvalues:\n  b: boolean\n---\n"+text)); err == nil {
			if _, err := p.Render(map[string]any{"b": true}); err != nil {
				t.Error(err)
			}
		}
	}
	for _, head := range []string{strings.Repeat("[", 200000), strings.Repeat("{a: ", 50000), strings.Repeat("? ", 100000)} {
		if _, err := Parse("p", []byte("---\n"+head+"\n---\nx")); err == nil {
			t.Error("accepted")
		}
	}
}

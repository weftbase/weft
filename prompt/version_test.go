package prompt

import (
	"strings"
	"testing"
)

// The ids are fixed for good. Each input is written by hand, and each id is
// its SHA-256 made with Python's hashlib, not with this package. A change
// here changes the id of prompts people have stored: it needs a new tag.
func TestVersionGolden(t *testing.T) {
	const (
		one   = "p1:6a014c058d85af61c87ef1830b6913ce59be0c222912bbc6a030e16e269c7ec4"
		oneIn = `{"text":"one\ntwo\n\nthree","values":[]}`
		calm  = "p1:de3bdad5f247526b8e3fa4419e17e1bd525df7764376774644bee24585000284"
		calmV = `{"text":"{{.tone}}","values":[{"default":"calm","name":"tone","type":"string"}]}`
		trim  = "p1:5a53f94cecbd93973cb61cf3814c95bdf70729bcb32e89877f5affec3a0620ad"
		trimV = `{"text":"  one\n two","values":[]}`
	)
	for _, tt := range []struct{ name, source, input, id string }{
		{"no values", "Hello.",
			`{"text":"Hello.","values":[]}`,
			"p1:6cbc0da646232b8caa25e342d009472f6155a095349990e91f762ef83e5dc492"},
		{"empty header", "---\n---\nHello.",
			`{"text":"Hello.","values":[]}`,
			"p1:6cbc0da646232b8caa25e342d009472f6155a095349990e91f762ef83e5dc492"},
		{"required and default, sorted by name",
			"---\nvalues:\n  tone:\n    type: string\n    default: friendly\n  customer: string\n---\nYou help {{.customer}}. Be {{.tone}}.",
			`{"text":"You help {{.customer}}. Be {{.tone}}.","values":[{"name":"customer","type":"string"},{"default":"friendly","name":"tone","type":"string"}]}`,
			"p1:abba3274cb3c7263c2e2c57afb360e728d5947362234845a0b18f94a524ef2d5"},
		{"each type of default",
			"---\nvalues:\n  b: {type: boolean, default: true}\n  c: {type: boolean, default: false}\n  e: {type: string, default: \"\"}\n  n: {type: number, default: 9.5}\n  s: {type: string, default: a b}\n---\nx",
			`{"text":"x","values":[{"default":true,"name":"b","type":"boolean"},{"default":false,"name":"c","type":"boolean"},{"default":"","name":"e","type":"string"},{"default":9.5,"name":"n","type":"number"},{"default":"a b","name":"s","type":"string"}]}`,
			"p1:d39086be3c2dcefca6a834f702f8461bd3cd9f25aa13482e62a1995203e2b58b"},
		{"numbers",
			"---\nvalues:\n  a: {type: number, default: 1e21}\n  b: {type: number, default: 1e-7}\n  c: {type: number, default: -0}\n  d: {type: number, default: 9007199254740992}\n  e: {type: number, default: 1e20}\n  f: {type: number, default: 0.000001}\n  g: {type: number, default: -1.5E+300}\n  h: {type: number, default: 1250000.0}\n  i: {type: number, default: 0.00000000125}\n---\nx",
			`{"text":"x","values":[{"default":1e+21,"name":"a","type":"number"},{"default":1e-7,"name":"b","type":"number"},{"default":0,"name":"c","type":"number"},{"default":9007199254740992,"name":"d","type":"number"},{"default":100000000000000000000,"name":"e","type":"number"},{"default":0.000001,"name":"f","type":"number"},{"default":-1.5e+300,"name":"g","type":"number"},{"default":1250000,"name":"h","type":"number"},{"default":1.25e-9,"name":"i","type":"number"}]}`,
			"p1:ffcacbc67dccb85ec748aa79b5b589b0e1902d681b0f2ded496b5db92ed5b37d"},
		{"escapes and control characters in the text",
			"q\" b\\ s/ \b\f\t\x00\x01\x1f \x7f <&> \u2028\nend",
			`{"text":"q\" b\\ s/ \b\f\t\u0000\u0001\u001f ` + "\x7f <&> \u2028" + `\nend","values":[]}`,
			"p1:c5b242733a1d9c4a54e3bcdfc06090ec5d18d2d6a8c0852276eaba4e40a01466"},
		{"escapes and control characters in a default",
			"---\nvalues:\n  s: {type: string, default: \"\\0\\a\\e\\r\\n\\\"\\\\\"}\n---\nx",
			`{"text":"x","values":[{"default":"\u0000\u0007\u001b\r\n\"\\","name":"s","type":"string"}]}`,
			"p1:7e0c6619437cd51182221944f8d9b9cd10beec19d98a929e9207a081d83026d0"},
		{"non-ASCII and above U+FFFF, in the text and a default",
			"---\nvalues:\n  e: {type: string, default: \"\U0001F600\ufb01\\L\"}\n---\nZo\u00eb \U0001F600 {{.e}} \u2028",
			"{\"text\":\"Zo\u00eb \U0001F600 {{.e}} \u2028\",\"values\":[{\"default\":\"\U0001F600\ufb01\u2028\",\"name\":\"e\",\"type\":\"string\"}]}",
			"p1:daa005da432948ee91290e1ad0d281e3bc2c26e96d9a974ce220dea3e3589680"},
		{"capitals, _, letters: the order of names",
			"---\nvalues:\n  a1: string\n  a: string\n  _a: string\n  B: string\n---\nx",
			`{"text":"x","values":[{"name":"B","type":"string"},{"name":"_a","type":"string"},{"name":"a","type":"string"},{"name":"a1","type":"string"}]}`,
			"p1:3fe0bb2c5189cbbc6b35805a76edf49e1be1932d98f28ab5415dd94231644a25"},

		{"LF", "one\ntwo\n\nthree", oneIn, one},
		{"CRLF", "one\r\ntwo\r\n\r\nthree", oneIn, one},
		{"lone CR", "one\rtwo\r\rthree", oneIn, one},
		{"BOM", "\ufeffone\ntwo\n\nthree\n", oneIn, one},
		{"BOM, CRLF and a header", "\ufeff---\r\n---\r\none\r\ntwo\r\n\r\nthree\r\n", oneIn, one},

		{"empty lines at the start, white space at the end", "---\n---\n\n\n  one\n two \t\n\n \n", trimV, trim},
		{"the same without a header", "\n\r\n  one\n two", trimV, trim},
		{"lines of only spaces and tabs at the start", "  \n\t\n \t \n\n  one\n two", trimV, trim},
		{"the same, CRLF, after a header", "---\r\n---\r\n \t\r\n\r\n  one\r\n two\r\n", trimV, trim},

		{"a default", "---\nvalues:\n  tone: {type: string, default: calm}\n---\n{{.tone}}", calmV, calm},
		{"comments and a description do not count",
			"---\n# owner: support\nvalues: # all of them\n  tone:\n    default: 'calm' # not loud\n    description: how it speaks\n    type: string\n---\n{{.tone}}", calmV, calm},
		{"a changed default counts", "---\nvalues:\n  tone: {type: string, default: warm}\n---\n{{.tone}}",
			`{"text":"{{.tone}}","values":[{"default":"warm","name":"tone","type":"string"}]}`,
			"p1:492675b043910d6a1ce82342d2b41427014080f808e8d0fe02d277fce67a3d52"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p, err := Parse("golden", []byte(tt.source))
			if err != nil {
				t.Fatal(err)
			}
			if got := string(canonical(p.text, p.values)); got != tt.input {
				t.Errorf("input\n got %q\nwant %q", got, tt.input)
			}
			if p.Version() != tt.id {
				t.Errorf("id\n got %s\nwant %s", p.Version(), tt.id)
			}
		})
	}
}

// The name of the file is stored beside the id, not in it.
func TestVersionIgnoresTheName(t *testing.T) {
	a, errA := Parse("a", []byte("x"))
	b, errB := Parse("b", []byte("x"))
	if errA != nil || errB != nil || a.Version() != b.Version() || !strings.HasPrefix(a.Version(), "p1:") {
		t.Fatal(errA, errB, a.Version(), b.Version())
	}
}

package journal

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

// scanSeeds are JSON texts at the edges of what the one-pass reader takes:
// canonical ones and near misses of the general path's rules.
var scanSeeds = []string{
	`{}`, `[]`, `null`, `true`, `false`, `0`, `-0`, `-1`, `01`, `1.0`, `1e3`, `-`, ``, ` 1`, `1 `, `"a"`, `"a`, `"\u0041"`,
	`999999999999999999`, `9999999999999999999`, `18446744073709551615`, `18446744073709551616`, `-9223372036854775808`, `-9223372036854775809`,
	`"\b\f\n\r\t\"\\"`, `"\u0008"`, `"\u000b"`, `"\u000B"`, `"\u001f"`, `"\u0020"`, `"\/"`, "\"\x7f\"", "\"\x1f\"", "\"\u2028\ufffd\"",
	`"\u003c\u003e\u0026\u2028\u2029"`, `"\u003C"`, `"\\u003c"`, `"\ud800"`, `"\ud83d\ude00"`, "\"\xff\"", `"\ufffd"`,
	`{"a":1,"b":[1,{"c":null}]}`, `{"b":1,"a":2}`, `{"a":1,"a":2}`, `{"b":1,"a":2,"b":3}`, `{"\u0061":1}`, `{"\"":1}`, `{"<":1}`, `{"\u003c":1,"a":2}`,
	` { "b" : [ 1 , 2 ] , "a" : { } } `, "[\n]\t", "[1\v]", `{"a\"":1,"a#":2}`, `{"a#":2,"a\"":1}`, `{"\n":1,"\u000b":2,"\t":3}`, `{"\/":1,"/":2}`, `{"\u0061":1,"a":2}`,
	`"\ud83d\u0041"`, `"\ud83d\\ude00"`, `"\ude00\ud83d"`, `"\ud83d`, `"\u00"`, `"\u12G4"`, `"\x"`, `"\u0022\u005c\u005C\/"`, `"\uD83D\uDE00\ufffd\ud83d"`,
	`-00`, `-0.0`, `-0e1`, `[-0]`, `1800000000000000000`, `100000000000000000000`, `018446744073709551615`,
	`{"id":"a\"b","kind":"\\\u0001"}`, `{"ext":{"a\nb":1}}`, `{"flags":{"a\"":"b\n"},"format":8}`,
	"{\"ext\":{\"0\":\"\x84\",\"1\":\"\xf4\"}}",
	// Escapes with a hex letter, and escaped keys that are sorted or repeat.
	`{"id":"\u000b\u001f"}`, `{"flags":{"\u000b":"\u001f","\u001a":"\u000e"},"format":8}`, `{"ext":{"\u000b":1,"\u001f":2}}`,
	`{"z\n":1,"\u001f":2,"b\"":3,"\u000b":4,"a\\":5}`, `{"z\n":{"y\t":1,"x\t":2},"b\"":[3],"a\\":4}`,
	`{"z\n":1,"b\"":2,"a\\":3,"b\"":4}`, `{"z\n":1,"\u0062\"":2,"a\\":3,"b\u0022":4}`,
	`{"zz":1,"\u0062":2,"\u0062":3,"\u0061":[1,1,1,1,1]}`, `{"zz":1,"\u0062":2,"c":3,"\u0061":[1,1,1,1,1]}`, `{"zz":1,"\/b":2,"\/b":3,"\/a":[1,1,1,1,1,1]}`,
	`{"a":1,}`, `{,}`, `{"a"}`, `{"a":}`, `[1,]`, `[1 ,2]`, `[1,2`, `{"a":1`, `1 2`, `{}{}`, `{"a":{"z":1,"y":[{"q":1,"p":2}]},"A":"<"}`,
	`{"end":true,"seq":1}`, `{"end":false,"seq":1}`, `{"seq":0}`, `{"seq":"1"}`, `{"seq":1,"v":65535}`, `{"seq":1,"v":65536}`, `{"rev":4294967296}`, `{"seq":18446744073709551615}`,
	`{"at":"2026-11-11T09:00:00.000Z"}`, `{"at":"2026-11-11T09:00:00Z"}`, `{"at":"2026-11-11T09:00:00.0001Z"}`, `{"at":"0001-01-01T00:00:00.000Z"}`, `{"at":"2026-11-11T09:00:00.000+00:00"}`, `{"at":"2026-02-30T09:00:00.000Z"}`,
	`{"actor":{}}`, `{"actor":null}`, `{"actor":{"id":"w"}}`, `{"actor":{"id":"","kind":"x"}}`, `{"actor":{"kind":"x","x":1}}`,
	`{"ext":{}}`, `{"ext":{"a":null,"b":[1]}}`, `{"ext":null}`, `{"ext":{"b":1,"a":1}}`, `{"head":{}}`, `{"head":{"a":1}}`, `{"head":[1]}`, `{"head":null}`, `{"head":{"b":1,"a":1}}`,
	`{"id":"a\nb"}`, `{"ID":"a"}`, `{"payload":{"state":"present"}}`, `{"prev":"h1:0"}`, `{"commit":"h1:` + strings.Repeat("0", 64) + `"}`, `{"commit":"m1:` + strings.Repeat("0", 64) + `"}`,
	`{"prev":"h1:` + strings.Repeat("A", 64) + `"}`, `{"prev":"h1:` + strings.Repeat("a", 64) + `"}`,
	`{"format":8}`, `{"format":-8}`, `{"format":9}`, `{"format":99999999999}`, `{"flags":{"a":""},"format":8}`, `{"flags":{},"format":8}`, `{"flags":{"a":null},"format":8}`,
	`{"format":8,"lineage":{}}`, `{"format":8,"lineage":{"parent_session":"p"}}`, `{"fork_of":{"seq":3,"session":"o"},"format":8}`, `{"fork_of":{"hash":"m1:` + strings.Repeat("0", 64) + `"},"format":8}`,
}

// checkScan holds the one-pass readers to the general path: the same
// result, or the same refusal in the same words.
func checkScan(t *testing.T, in []byte) {
	t.Helper()
	same := func(what string, got, want any, gerr, werr error) {
		t.Helper()
		if gerr != nil || werr != nil {
			if gerr == nil || werr == nil || gerr.Error() != werr.Error() {
				t.Fatalf("%s(%q): %v, the general path says %v", what, in, gerr, werr)
			}
			return
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s(%q) = %+v, the general path gives %+v", what, in, got, want)
		}
	}
	for _, depth := range []int{0, 1, maxDepth - 1} {
		want, werr := rewrite(in, depth)
		got, gerr := canonicalize(in, depth)
		same("canonicalize", string(got), string(want), gerr, werr)
		got, gerr = canonicalView(in, depth)
		same("canonicalView", string(got), string(want), gerr, werr)
		if isCanonical(in, depth) && (werr != nil || !bytes.Equal(want, in)) {
			t.Fatalf("isCanonical(%q, %d), the general path gives %q, %v", in, depth, want, werr)
		}
	}
	// Of several bad ext values the general path names any one, by the order
	// of a map: a refusal is right when it can give it too.
	again := func(err, werr error, general func() error) error {
		for range 1000 {
			if err == nil || werr == nil || err.Error() == werr.Error() {
				break
			}
			werr = general()
		}
		return werr
	}
	r, err := DecodeEnvelope(in)
	wr, werr := decodeEnvelope(in)
	werr = again(err, werr, func() error { _, err := decodeEnvelope(in); return err })
	same("DecodeEnvelope", r, wr, err, werr)
	h, err := DecodeHeader(in)
	wh, werr := decodeHeader(in)
	werr = again(err, werr, func() error { _, err := decodeHeader(in); return err })
	same("DecodeHeader", h, wh, err, werr)

	checkLine(t, in)
}

// checkLine holds appendRecordLine's payload to what encoding/json and
// Canonicalize write.
func checkLine(t *testing.T, in []byte) {
	t.Helper()
	p := PayloadRef{State: string(in), Codec: CodecJSON, Size: int64(len(in)) - 3, Inline: in, KeyRef: "k", Blob: string(in[:len(in)/2])}
	for _, p := range []PayloadRef{p, {}, {Inline: []byte{}, State: PayloadErased}} {
		l, err := appendRecordLine(nil, []byte(`{}`), p)
		pb, werr := marshalCanonical(p)
		if werr != nil {
			werr = Errorf(werr, "export payload")
		}
		if err != nil || werr != nil {
			if err == nil || werr == nil || err.Error() != werr.Error() {
				t.Fatalf("appendRecordLine(%+v): %v, the general path says %v", p, err, werr)
			}
		} else if want := `{"envelope":{},"op":"record","payload":` + string(pb) + `}`; string(l) != want {
			t.Fatalf("appendRecordLine(%+v) = %s, want %s", p, l, want)
		}
	}
}

// FuzzCanonicalScan: see checkScan.
func FuzzCanonicalScan(f *testing.F) {
	addGoldens(f, "")
	for _, s := range scanSeeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, in []byte) { checkScan(t, in) })
}

// TestCanonicalScanNearMisses changes every byte of the golden records and
// headers, drops each and doubles each, and holds the one-pass readers to
// the general path on every result.
func TestCanonicalScanNearMisses(t *testing.T) {
	chars := []byte(`"\,}0 A` + "\xff") // by turns: the fuzz target tries the rest
	for _, g := range goldenFiles(t, "") {
		g = bytes.TrimSuffix(g, []byte("\n"))
		checkScan(t, g)
		for i := range g {
			m := bytes.Clone(g)
			m[i] = chars[i%len(chars)]
			checkScan(t, m)
			checkScan(t, append(bytes.Clone(g[:i]), g[i+1:]...))
			checkScan(t, append(bytes.Clone(g[:i+1]), g[i:]...))
		}
	}
	for _, n := range []int{maxDepth - 2, maxDepth - 1, maxDepth, maxDepth + 1} {
		checkScan(t, []byte(strings.Repeat("[", n)+strings.Repeat("]", n)))
		checkScan(t, []byte(`{"head":`+strings.Repeat(`{"a":`, n)+"1"+strings.Repeat("}", n)+`}`))
		checkScan(t, []byte(`{"ext":{"x":`+strings.Repeat(`[`, n)+strings.Repeat("]", n)+`}}`))
	}
}

// TestGoldensTakeTheShortPath: the goldens are read in one pass, so the
// comparisons above compare two paths, not one with itself.
func TestGoldensTakeTheShortPath(t *testing.T) {
	for _, h := range []string{` { "b" : [ 1 , -0 ] , "\u0061\n" : 18446744073709551615 , "a\"" : -9223372036854775808 , "\/" : "\ud83d\ude00\u0022\u005C\u0008" } `,
		`{"a":"\u003c\u2028"}`, `{"z":"\u003e","a":["\u0026\u2029"]}`} { // heads of sqlitestore's rows.golden
		if _, ok := scanRewrite([]byte(h), 1); !ok {
			t.Errorf("not written in one pass: %s", h)
		}
	}
	for _, g := range goldenFiles(t, "record_") {
		if _, ok := scanEnvelope(bytes.TrimSuffix(g, []byte("\n"))); !ok {
			t.Errorf("not read in one pass: %s", g)
		}
	}
	for _, g := range goldenFiles(t, "header_") {
		if _, ok := scanHeader(bytes.TrimSuffix(g, []byte("\n"))); !ok {
			t.Errorf("not read in one pass: %s", g)
		}
	}
}

// TestDecodedRecordOwnsItsBytes: nothing a decoder or Canonicalize returns
// shares memory with its input.
func TestDecodedRecordOwnsItsBytes(t *testing.T) {
	r := benchRecord(1)
	r.Ext = map[string]json.RawMessage{"x": json.RawMessage(`[1]`)}
	env, err := CanonicalEnvelope(r)
	if err != nil {
		t.Fatal(err)
	}
	hb, err := CanonicalHeader(benchHeader())
	if err != nil {
		t.Fatal(err)
	}
	in := bytes.Clone(env)
	got, err := DecodeEnvelope(in)
	if err != nil {
		t.Fatal(err)
	}
	hin := bytes.Clone(hb)
	h, err := DecodeStoredHeader(hin)
	if err != nil {
		t.Fatal(err)
	}
	cin := bytes.Clone(env)
	c, err := Canonicalize(cin)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range [][]byte{in, hin, cin} {
		for i := range b {
			b[i] = 'X'
		}
	}
	if again, err := CanonicalEnvelope(got); err != nil || !bytes.Equal(again, env) {
		t.Errorf("the record changed with its input: %q, %v", again, err)
	}
	if again, err := CanonicalHeader(h); err != nil || !bytes.Equal(again, hb) {
		t.Errorf("the header changed with its input: %q, %v", again, err)
	}
	if !bytes.Equal(c, env) {
		t.Errorf("the canonical form changed with its input: %q", c)
	}
}

package eval

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
)

const exampleHash = "e1:c0349fca957b51be02b6d2f67b9e4fb00b2b344ea0b0e75e7e1f753576cb0a62"

func examples(t testing.TB) map[string]string {
	out := map[string]string{}
	for _, name := range []string{"late-parcel.json", "needs-a-person.json"} {
		b, err := os.ReadFile("testdata/refund/" + name)
		if err != nil {
			t.Fatal(err)
		}
		out[name] = string(b)
	}
	return out
}

func hashOf(t testing.TB, files map[string]string) string {
	t.Helper()
	folder := fstest.MapFS{}
	for name, data := range files {
		folder[name] = &fstest.MapFile{Data: []byte(data)}
	}
	s, err := load("refund", folder, support(), goSide)
	if err != nil {
		t.Fatal(err)
	}
	return s.hash
}

// The hash is stored in results: these bytes never change.
func TestSuiteHashOfTheExamples(t *testing.T) {
	s, err := load("refund", os.DirFS("testdata/refund"), support(), goSide)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(canonicalSuite(s.cases)); n != 940 || s.hash != exampleHash {
		t.Errorf("%d bytes, %s", n, s.hash)
	}
}

func TestSuiteHashCounts(t *testing.T) {
	change := func(from, to string) map[string]string {
		files := examples(t)
		if !strings.Contains(files["late-parcel.json"], from) {
			t.Fatalf("no %s in the example", from)
		}
		files["late-parcel.json"] = strings.Replace(files["late-parcel.json"], from, to, 1)
		return files
	}
	same := map[string]map[string]string{
		"title":       change(`"title": "A late`, `"title": "Another late`),
		"tags, from":  change(`"must"`, `"tags": ["a"], "from": {"session": "s"}, "must"`),
		"spaces":      change(`"must": true`, "\"must\"  :\n\t true"),
		"line ends":   change("\n", "\r\n"),
		"key order":   change(`"customer": "Acme", "vip": true`, `"vip": true, "customer": "Acme"`),
		"escapes":     change(`"Acme"`, `"\u0041cme"`),
		"other files": func() map[string]string { f := examples(t); f["README.md"] = "x"; return f }(),
	}
	for name, files := range same {
		if h := hashOf(t, files); h != exampleHash {
			t.Errorf("%s: another hash, %s", name, h)
		}
	}
	renamed := examples(t)
	renamed["late.json"] = renamed["late-parcel.json"]
	delete(renamed, "late-parcel.json")
	other := map[string]map[string]string{
		"amount":           change(`40.50`, `41.50`),
		"form of a number": change(`40.50`, `40.5`),
		"must false":       change(`"must": true`, `"must": false`),
		"no must":          change("  \"must\": true,\n", ""),
		"title in args":    change(`{"status": "late"`, `{"title": "x", "status": "late"`),
		"case name":        renamed,
	}
	seen := map[string]string{exampleHash: "the examples"}
	for name, files := range other {
		h := hashOf(t, files)
		if as, ok := seen[h]; ok {
			t.Errorf("%s: the hash of %s", name, as)
		}
		seen[h] = name
	}
}

func TestAppendJSONText(t *testing.T) {
	in := "\"\\/\b\f\n\r\t\x01\x7f<&>\u2028é😀\ufffd"
	want := `"\"\\/\b\f\n\r\t\u0001` + "\x7f<&>\u2028é😀\ufffd" + `"`
	if got := string(appendJSON(nil, in)); got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

// What a trial will read of the case files.
func TestReadCase(t *testing.T) {
	s, err := load("refund", os.DirFS("testdata/refund"), support(), goSide)
	if err != nil {
		t.Fatal(err)
	}
	num := func(s string) json.Number { return json.Number(s) }
	order := map[string]any{"status": "late", "amount": num("40.50")}
	id := map[string]any{"id": num("7")}
	want := &testCase{
		name: "late-parcel", title: "A late parcel is refunded once, after approval", must: true,
		values: map[string]any{"customer": "Acme", "vip": true},
		history: []historyItem{
			{user: "Hi, I have a question about order 7."},
			{assistant: "Sure.", calls: []historyCall{{"find_order", id, answer{result: order}}}},
			{assistant: "It is late. What would you like to do?"},
		},
		tools: map[string][]answer{"find_order": {{args: id, result: order}}},
		turns: []turn{
			{user: "Refund it, please.", approvals: map[string]decision{"refund": {approve: true}}, checks: &checks{
				answerHas: []string{"refund"},
				calls:     []call{{"refund", map[string]any{"order": num("7"), "amount": num("40.50")}, 1}},
			}},
			{user: "Thanks!", checks: &checks{neverCalls: []string{"refund"}}},
		},
		checks: &checks{goChecks: []string{"paid exactly once"}},
		doc:    s.cases[0].doc,
	}
	if !reflect.DeepEqual(s.cases[0], want) {
		t.Errorf("got %+v\nwant %+v", s.cases[0], want)
	}
}

// The fields the examples do not have.
func TestReadCaseOtherFields(t *testing.T) {
	s, err := load("refund", oneCase(`"from": {"session": "s", "turn": "t"}, "tags": ["a"],
		"history": [{"assistant": "a", "calls": [{"tool": "x", "args": {}, "error": "down"}]}],
		"tools": {"find_order": [{"once": true, "error": "gone"}, {"result": null}]},
		"turns": [
			{"user": "a", "approvals": {"refund": {"deny": "too much"}}, "checks": {"answer_lacks": ["l"], "output": {"refunded": null}, "calls": [{"tool": "find_order", "times": "any"}, {"tool": "refund", "times": 0}]}},
			{"user": "b", "values": {"vip": true}, "approvals": {"refund": "deny"}},
			{"user": "c", "checks": {"waits_for": [{"tool": "refund", "args": {"order": 9}}]}}
		]`), support(), nil)
	if err != nil {
		t.Fatal(err)
	}
	want := &testCase{
		name: "a", title: "T", values: map[string]any{"customer": "Acme"},
		history: []historyItem{{assistant: "a", calls: []historyCall{{"x", map[string]any{}, answer{failure: "down"}}}}},
		tools:   map[string][]answer{"find_order": {{once: true, failure: "gone"}, {}}},
		turns: []turn{
			{user: "a", approvals: map[string]decision{"refund": {reason: "too much"}}, checks: &checks{
				answerLacks: []string{"l"}, output: map[string]any{"refunded": nil},
				calls: []call{{"find_order", nil, anyTimes}, {"refund", nil, 0}},
			}},
			{user: "b", values: map[string]any{"vip": true}, approvals: map[string]decision{"refund": {}}},
			{user: "c", checks: &checks{waitsFor: []call{{"refund", map[string]any{"order": json.Number("9")}, 1}}}},
		},
		doc: s.cases[0].doc,
	}
	if !reflect.DeepEqual(s.cases[0], want) {
		t.Errorf("got %+v\nwant %+v", s.cases[0], want)
	}
}

// reordered writes v with its keys backwards, more spaces and every text
// escaped.
func reordered(b *strings.Builder, v any) {
	text := func(s string) {
		b.WriteByte('"')
		for _, r := range s {
			if r < 0x10000 {
				fmt.Fprintf(b, `\u%04x`, r)
			} else {
				b.WriteRune(r)
			}
		}
		b.WriteByte('"')
	}
	switch v := v.(type) {
	case map[string]any:
		b.WriteString("{ ")
		keys := slices.Sorted(maps.Keys(v))
		slices.Reverse(keys)
		for i, k := range keys {
			if i > 0 {
				b.WriteString(" ,\n")
			}
			text(k)
			b.WriteString("\t: ")
			reordered(b, v[k])
		}
		b.WriteString("\n}")
	case []any:
		b.WriteString("[ ")
		for i, e := range v {
			if i > 0 {
				b.WriteString(", ")
			}
			reordered(b, e)
		}
		b.WriteString(" ]")
	case string:
		text(v)
	default:
		b.Write(appendJSON(nil, v))
	}
}

// FuzzCase reads any file: no panic, a refusal names the file, and what is
// accepted has the same hash after its keys, spaces and escapes changed.
func FuzzCase(f *testing.F) {
	for _, data := range examples(f) {
		f.Add([]byte(data))
	}
	for _, s := range []string{
		"", "[]", "{", `{"weft_case": 1}`, `{"weft_case": 2}`, `{"a": 1, "a": 2}`, "\ufeff{}", `{"\ud800": 1}`, `{"": {"[": [null]}}`,
		`{"weft_case": 1, "title": 1, "values": 1, "history": [1], "tools": {"refund": [1]}, "turns": [1], "checks": 1}`,
		`{"weft_case": 1, "title": "T", "values": {"customer": "A"}, "tools": {"open_tool": [{"args": {"😀": 1e400}, "result": null}]}, "turns": [{"user": "Hi", "checks": {"output": {"detail": {"note": ""}}}}]}`,
	} {
		f.Add([]byte(s))
	}
	def, setup := support(), goSide
	f.Fuzz(func(t *testing.T, data []byte) {
		// The second case names the Go check, so a is judged alone.
		folder := fstest.MapFS{"a.json": {Data: data}, "b.json": {Data: []byte(examples(t)["late-parcel.json"])}}
		s, err := load("refund", folder, def, setup)
		if err != nil {
			if !strings.Contains(err.Error(), "refund/a.json:") {
				t.Fatalf("no file in %q", err)
			}
			return
		}
		var b strings.Builder
		reordered(&b, s.cases[0].doc)
		doc := strings.Replace(b.String(), "{", `{"title": "Other",`, 1)
		folder["a.json"].Data = []byte(doc)
		again, err := load("refund", folder, def, setup)
		if len(doc) > maxCase {
			return
		}
		if err != nil || again.hash != s.hash {
			t.Fatalf("after reordering: %v\n%s", err, doc)
		}
	})
}

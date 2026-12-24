package engine

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// TestPointerArrayIndexStrict: an array reference token is RFC 6901's
// own grammar — "0", or digits without a leading zero — so "/01",
// "/+1", "/-0" and "/ 1" reach nothing instead of quietly naming
// element 1 (strconv.Atoi's reading).
func TestPointerArrayIndexStrict(t *testing.T) {
	doc, _ := decodeJSON([]byte(`{"a":["x","y","z"]}`))
	for _, tc := range []struct {
		pointer string
		want    any
		ok      bool
	}{
		{"/a/0", "x", true},
		{"/a/1", "y", true},
		{"/a/2", "z", true},
		{"/a/01", nil, false},
		{"/a/+1", nil, false},
		{"/a/-0", nil, false},
		{"/a/ 1", nil, false},
		{"/a/1 ", nil, false},
		{"/a/00", nil, false},
		{"/a/3", nil, false},
		{"/a/-", nil, false},
		{"/a/", nil, false},
		{"/a/99999999999999999999999", nil, false},
	} {
		got, ok := pointerValue(doc, tc.pointer)
		if ok != tc.ok || got != tc.want {
			t.Errorf("pointerValue(%q) = %v, %v; want %v, %v", tc.pointer, got, ok, tc.want, tc.ok)
		}
	}
}

// TestWildcardRuneWise: ? matches exactly one character — one rune,
// never one byte of a multi-byte character — and * still spans
// anything; there is no escape, so a literal ? or * cannot be asked
// for.
func TestWildcardRuneWise(t *testing.T) {
	for _, tc := range []struct {
		pattern, s string
		want       bool
	}{
		{"?", "é", true},
		{"??", "é", false},
		{"テ?ト", "テスト", true},
		{"テ??ト", "テスト", false},
		{"go test ?", "go test é", true},
		{"*ト", "テスト", true},
		{"?", "", false},
		{"a?c", "abc", true},
		{"a?c", "ac", false},
		{`\?`, "?", false}, // no escape: the backslash is itself
		{`\?`, `\x`, true},
		{"", "", true},
		{"*", "", true},
		{"a*b", "a*xb", true}, // a * in the value is just a character the pattern's * spans
		{"*", "**", true},
	} {
		if got := wildcardMatch(tc.pattern, tc.s); got != tc.want {
			t.Errorf("wildcardMatch(%q, %q) = %v, want %v", tc.pattern, tc.s, got, tc.want)
		}
	}
}

// TestArgEqualsNumbers: two integers compare exactly — beyond 2^53,
// where a float64 comparison calls neighbours equal — and anything
// with a fraction or an exponent compares as a float64 (1 equals 1.0
// equals 1e0).
func TestArgEqualsNumbers(t *testing.T) {
	for _, tc := range []struct {
		equals, args string
		want         bool
	}{
		{`9007199254740993`, `{"n":9007199254740993}`, true},
		{`9007199254740993`, `{"n":9007199254740992}`, false}, // equal as float64
		{`-0`, `{"n":0}`, true},
		{`3`, `{"n":3.0}`, true},
		{`3.0`, `{"n":3}`, true},
		{`1e2`, `{"n":100}`, true},
		{`3`, `{"n":4}`, false},
		{`3`, `{"n":"3"}`, false},
		{`[9007199254740993]`, `{"n":[9007199254740992]}`, false},
	} {
		a := ArgEquals("/n", json.RawMessage(tc.equals))
		if got := argMatches(a, json.RawMessage(tc.args)); got != tc.want {
			t.Errorf("ArgEquals(%s) over %s = %v, want %v", tc.equals, tc.args, got, tc.want)
		}
	}
}

// TestExactArgsGrantMatchesEmptyArgs: "approve and always allow" over
// a call that carried no arguments mints a grant that matches the next
// such call — absent arguments read as the empty object on both sides
// — and never a call that carries some.
func TestExactArgsGrantMatchesEmptyArgs(t *testing.T) {
	for _, args := range []json.RawMessage{nil, {}, json.RawMessage(` `), json.RawMessage(`{}`)} {
		g := alwaysGrant("ping", args)
		for _, again := range []json.RawMessage{nil, json.RawMessage(`{}`), json.RawMessage(` {} `)} {
			if !grantMatches(g, "ping", again) {
				t.Errorf("grant minted over %q does not match args %q", args, again)
			}
		}
		if grantMatches(g, "ping", json.RawMessage(`{"force":true}`)) {
			t.Errorf("grant minted over %q matches a call with arguments", args)
		}
	}
	g := alwaysGrant("run", json.RawMessage(`{"command":"ls"}`))
	if grantMatches(g, "run", nil) {
		t.Error("an exact-arguments grant matches a call with none")
	}
}

// TestAmbiguousKeys pins what grant matching refuses to read: an object
// with two keys equal under case folding, at any depth — and nothing
// else. The same key in two different objects, a value that repeats a
// key's text, and bytes that are not JSON are not ambiguous.
func TestAmbiguousKeys(t *testing.T) {
	for args, want := range map[string]bool{
		``:                              false,
		`{}`:                            false,
		`{"a":1,"b":2}`:                 false,
		`{"a":1,"A":2}`:                 true,
		`{"a":1,"a":2}`:                 true,
		`{"k":1,"\u212a":2}`:            true, // the Kelvin sign folds to k
		`{"a":{"x":1},"b":{"x":2}}`:     false,
		`{"a":{"x":1,"X":2}}`:           true,
		`{"a":[{"x":1},{"x":2}]}`:       false,
		`{"a":[1,{"x":1,"x":2}]}`:       true,
		`{"a":"A","b":["a","A"]}`:       false,
		`{"a":"b","B":"a"}`:             false,
		`{"a":{"b":1},"A":2}`:           true,
		`[{"a":1},{"A":2}]`:             false,
		`{"a":1`:                        false,
		`not json`:                      false,
		`{"a":{"A":1},"b":{"a":{}}}`:    false,
		`{"a":null,"b":true,"a":false}`: true,
	} {
		if got := ambiguousKeys(json.RawMessage(args)); got != want {
			t.Errorf("ambiguousKeys(%s) = %v, want %v", args, got, want)
		}
	}
	g := Grant{Tool: "run"}
	if grantMatches(g, "run", json.RawMessage(`{"a":1,"A":2}`)) {
		t.Error("a tool-wide grant matched arguments with an ambiguous key")
	}
	if !grantMatches(g, "run", json.RawMessage(`{"a":1,"b":2}`)) {
		t.Error("a tool-wide grant no longer matches plain arguments")
	}
}

// A deny grant refuses in doubt: no predicate matches any arguments, a
// predicate finds its key in any case, and arguments that cannot be read
// for sure satisfy every predicate.
func TestDenyGrantMatchesInDoubt(t *testing.T) {
	deny := func(args ...Arg) Grant { return Grant{Tool: "run", Deny: true, Args: args} }
	etc := ArgPrefix("/file/path", "/etc/")
	for _, tc := range []struct {
		name string
		g    Grant
		args string
		want bool
	}{
		{"tool-wide, key twice", deny(), `{"a":1,"a":2}`, true},
		{"tool-wide, not JSON", deny(), `"{\"a\":"`, true},
		{"exact", deny(etc), `{"file":{"path":"/etc/x"}}`, true},
		{"other case", deny(etc), `{"FILE":{"Path":"/etc/x"}}`, true},
		{"two cases, the second matches", deny(etc), `{"file":{"path":"/ws"},"File":{"path":"/etc/x"}}`, true},
		{"no match", deny(etc), `{"file":{"path":"/ws"}}`, false},
		{"key absent", deny(etc), `{}`, false},
		{"case twins elsewhere", deny(etc), `{"file":{"path":"/ws"},"env":{"A":1,"a":2}}`, false},
		{"key twice", deny(etc), `{"file":{"path":"/ws","path":"/ws"}}`, true},
		{"not an object", deny(etc), `"{\"file\":"`, true},
		{"stray bracket", deny(etc), `{"file":{"path":"/ws"}}]`, true},
		{"null is no arguments", deny(etc), `null`, false},
		{"null under a grant of no arguments", deny(ArgEquals("", json.RawMessage(`{}`))), `null`, true},
		{"object value in another case", deny(ArgEquals("", json.RawMessage(`{"a":{"b":1}}`))), `{"A":{"B":1}}`, true},
		{"object value with more", deny(ArgEquals("", json.RawMessage(`{"a":1}`))), `{"a":1,"b":2}`, false},
	} {
		if got := denyMatches(tc.g, json.RawMessage(tc.args)); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}

// A stray token after the arguments is not the end of them: no allow
// grant reads them.
func TestAllowGrantRefusesTrailingToken(t *testing.T) {
	g := Grant{Tool: "run", Args: []Arg{ArgEquals("/a", json.RawMessage(`1`))}}
	for args, want := range map[string]bool{`{"a":1}`: true, `{"a":1} `: true, `{"a":1}]`: false, `{"a":1}}`: false, `{"a":1}{}`: false} {
		if got := grantMatches(g, "run", json.RawMessage(args)); got != want {
			t.Errorf("%s: %v, want %v", args, got, want)
		}
	}
}

// After a schema change a deny grant goes on by its predicates while the
// new schema can hold what they name, and refuses every call once it
// cannot; an allow grant ends either way.
func TestSchemaChangeEndsNoDenyGrant(t *testing.T) {
	const args = `{"path":"/ws","dir":"/etc/x"}`
	for _, tc := range []struct {
		name, schema string
		want         bool
	}{
		{"still declared", `{"type":"object","properties":{"path":{"type":"string"},"limit":{}}}`, false},
		{"declared in another case", `{"type":"object","properties":{"Path":{"type":"string"}}}`, false},
		{"renamed", `{"type":"object","properties":{"file":{"type":"string"}}}`, true},
		{"open", `{"type":"object"}`, false},
		{"allows more", `{"type":"object","properties":{"file":{"type":"string"}},"additionalProperties":true}`, false},
		{"allows more of a kind", `{"type":"object","properties":{"file":{"type":"string"}},"additionalProperties":{"type":"string"}}`, false},
		{"allows no more", `{"type":"object","properties":{"file":{"type":"string"}},"additionalProperties":false}`, true},
	} {
		shape := ToolShape{Schema: schemaHash([]byte(tc.schema)), Input: []byte(tc.schema)}
		g := &GrantState{Head: journal.GrantHead{Schema: "h1:old"}, Grant: Grant{Tool: "read", Deny: true, Args: []Arg{ArgPrefix("/path", "/etc/")}}}
		if got := denyApplies(g, shape, json.RawMessage(args)); got != tc.want {
			t.Errorf("%s: refuses %v, want %v", tc.name, got, tc.want)
		}
		if !denyApplies(g, shape, json.RawMessage(`{"path":"/etc/x"}`)) {
			t.Errorf("%s: a call the grant names is not refused", tc.name)
		}
		g.Grant.Deny = false
		if sessionGrant(&State{Grants: map[string]*GrantState{"g": g}}, shape, "read", json.RawMessage(`{"path":"/etc/x"}`), time.Time{}, nil) != nil {
			t.Errorf("%s: the allow grant still decides", tc.name)
		}
	}
	for pointer, want := range map[string]bool{"": true, "/items/0/sku": true, "/items/0/price": false, "/by/k/SKU": true, "/by/k/price": false} {
		if got := declares(json.RawMessage(`{"properties":{"items":{"items":{"properties":{"sku":{}}}},"by":{"additionalProperties":{"properties":{"sku":{}}}}}}`), pointer); got != want {
			t.Errorf("declares %q: %v, want %v", pointer, got, want)
		}
	}
}

// A wait's arguments match its commitment in every form the encoder of one
// Go release or the other gave the same bytes, before 0.28.1 and since, and
// in no other.
func TestCommittedArgumentsInEitherEncoding(t *testing.T) {
	salt := []byte("salt")
	const lit, esc = "{\"b\":\"\u2028\\u2029\",\"a\":7.50}", `{"b":"\u2028\u2029","a":7.50}`
	for _, tc := range []struct {
		name, model, stored, committed string
		want                           bool
	}{
		{"as stored", esc, esc, esc, true},
		{"literal, stored literal", lit, lit, lit, true},
		{"literal, stored escaped", lit, esc, lit, true},
		{"literal, asked after an upgrade to Go 1.27", lit, esc, esc, true},
		{"an edit, stored escaped", `{}`, `{"a":1,"b":"\u2028"}`, "{\"a\":1,\"b\":\"\u2028\"}", true},
		{"changed", esc, `{"b":"\u2028\u2029","a":7.51}`, esc, false},
		{"changed with the model's answer", `{"a":2}`, `{"a":2}`, `{"a":1}`, false},
	} {
		payload, err := journal.Marshal(map[string]string{"stands": "for the wait's payload"})
		if err != nil {
			t.Fatal(err)
		}
		all, err := journal.Commit(salt, payload)
		if err != nil {
			t.Fatal(err)
		}
		cm, err := journal.Commit(salt, []byte(tc.committed))
		if err != nil {
			t.Fatal(err)
		}
		call := core.ToolCallPart{ID: "c1", Name: "pay", Args: json.RawMessage(tc.model)}
		w := &Wait{Seq: 5, Model: "m1", Call: "c1", Name: "pay", Args: json.RawMessage(tc.stored), payload: payload, commit: all, Head: journal.WaitHead{Step: "m1.c1", Commitment: cm}}
		x := &wake{salt: salt, st: State{
			Turns:  []Turn{{Models: []ModelStep{{Step: "m1", Response: Response{Message: core.Message{Role: core.RoleAssistant, Content: []core.Part{call}}}}}}},
			models: map[string][2]int{"m1": {0, 0}},
			Steps:  map[string]*ToolStep{"m1.c1": {Step: "m1.c1", Wait: w}},
		}}
		if got := x.intact(w); got != tc.want {
			t.Errorf("%s: intact %v, want %v", tc.name, got, tc.want)
		}
	}
}

// A tool that takes null as null is refused by a deny on null, and one that
// reads it as {} by a deny on {}.
func TestDenyMatchesNull(t *testing.T) {
	for _, tc := range []struct {
		arg  Arg
		want bool
	}{
		{ArgEquals("", json.RawMessage(`null`)), true},
		{ArgEquals("", json.RawMessage(`{}`)), true},
		{ArgPrefix("/path", "/etc/"), false},
	} {
		if got := denyMatches(Grant{Args: []Arg{tc.arg}}, json.RawMessage(`null`)); got != tc.want {
			t.Errorf("deny by %+v on null: %v, want %v", tc.arg, got, tc.want)
		}
	}
}

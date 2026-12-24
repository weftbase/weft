package engine

import (
	"encoding/json"
	"testing"
)

// Arguments parsed and printed again are the same call; a changed number,
// text, key or shape is another one.
func TestPlainArgs(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		same bool
	}{
		{`{"b":[1,2],"a":7.50}`, " { \"a\" : 7.5 ,\n\"b\":[1, 2] } ", true},
		{``, `{}`, true},
		{`{"a":100}`, `{"a":1E2}`, true},
		{`{"a":0.001}`, `{"a":1e-3}`, true},
		{`{"a":-0.0}`, `{"a":0}`, true},
		{`{"a":-10}`, `{"a":-1.0e+1}`, true},
		{"{\"a\":\"\u2028<\u00e9\"}", `{"a":"\u2028\u003c\u00e9"}`, true},
		{`{"a":-1}`, `{"a":1}`, false},
		{`{"a":10}`, `{"a":100}`, false},
		{`{"a":7.50}`, `{"a":7.51}`, false},
		{`{"a":9007199254740993}`, `{"a":9007199254740992}`, false},
		{`{"a":1e99999999999}`, `{"a":1e99999999998}`, false},
		{`{"a":1}`, `{"a":"1"}`, false},
		{`{"a":"1e0"}`, `{"a":1}`, false},
		{`{"a":null}`, `{}`, false},
		{`{"a":true}`, `{"a":"true"}`, false},
		{`{"a":["b","c"]}`, `{"a":["b"],"c":null}`, false},
		{`{"a":"x "}`, `{"a":"x"}`, false},
		{`{"a":"\ud800"}`, `{"a":"\ufffd"}`, false},
		{`{"\ud800":1}`, `{"\ufffd":1}`, false},
		{`{"a":["\ud800"]}`, `{"a":["\ufffd"]}`, false},
		{`{"a":1,"a":2}`, `{"a":2}`, false},
		{`{"a":1`, `{"a":1}`, false},
	} {
		one, two := Shown{Tool: "t", Args: json.RawMessage(tc.a)}, Shown{Tool: "t", Args: json.RawMessage(tc.b)}
		if got := one.sameCall(two); got != tc.same {
			t.Errorf("%s and %s: same %v, want %v", tc.a, tc.b, got, tc.same)
		}
	}
}

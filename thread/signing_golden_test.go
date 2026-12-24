package thread_test

import (
	"encoding/json"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// A signature is the same whatever weft and Go release made it: the MACs of
// scheme 2 over one approval, so a signer and a worker built apart agree. The
// first was computed apart from this code, from the tuple as documented.
func TestApproverKeySignGolden(t *testing.T) {
	key := thread.ApproverKey{ID: "k1", Secret: []byte("0123456789abcdef0123456789abcdef")}
	ref := engine.ApprovalRef{
		Session:    journal.SessionKey{Namespace: "ns", ID: "s1"},
		Step:       "mabcdefghijklmnopqrstuvwxyz.c1",
		WaitID:     "wabcdefghijklmnopqrstuvwxyz",
		Rev:        1,
		Commitment: "m1:00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
	}
	a := thread.ToolApproval{ID: ref.ID(), Call: core.ToolCallPart{ID: "c1", Name: "refund", Args: json.RawMessage(`{"to":"\u00e9","amount":7.50,"n":[1e2,null,true]}`)}, Approvers: 2}
	cases := []struct {
		name string
		sign func() (thread.SignedDecision, error)
		want string
	}{
		{"approve", func() (thread.SignedDecision, error) { return key.Sign(a, core.ApproveToolCall("c1")) },
			"b4537eac32f242498e252ccc4f36ea55bfea924b9517a9577d4241b127f4de7e"},
		{"approve always", func() (thread.SignedDecision, error) { return key.SignApproveAlways(a) },
			"d906dde6018f8e2b5f505555cbb8934afa0328ed92e6275e5db2f5379209e2f9"},
		{"deny", func() (thread.SignedDecision, error) { return key.Sign(a, core.DenyToolCall("c1", "no")) },
			"654bc5d6aecf57ca5e089145569480c8cfb19a6cabe190872a802387d84ac7b5"},
		{"edit", func() (thread.SignedDecision, error) {
			return key.Sign(a, core.EditToolCall("c1", json.RawMessage(`{"b":1,"a":2}`)))
		}, "88bed26c3232d7889e6ca4a91469c0fda2b4c668c31cdd71d69bfef4e6097526"},
		{"edit of integers", func() (thread.SignedDecision, error) {
			return key.Sign(a, core.EditToolCall("c1", json.RawMessage(`{ "n": -0, "i": 9007199254740991, "z": [3, 1] }`)))
		}, "5dd9bd58df9631d07e4d0c94af548cb9ca3da16ce679da8382e7f4618afdf404"},
		{"edit with U+2028", func() (thread.SignedDecision, error) {
			return key.Sign(a, core.EditToolCall("c1", json.RawMessage(`{"q":"\u2028\u2029<&>\u0061"}`)))
		}, "1196bd5679ab81a5a3c917203e9b6806ac2d93fcca3f3e5292f298d3e6f003d2"},
		{"resolve", func() (thread.SignedDecision, error) { return key.Sign(a, core.ResolveToolCall("c1", "done")) },
			"90ab88f0b64996c9d7c9ae474dea6830f8f5d9adfdfcc2b33438e648d7244325"},
		{"resolve error", func() (thread.SignedDecision, error) { return key.Sign(a, core.ResolveToolCallError("c1", "bad")) },
			"26230fa7a26c661241b7bd9318af8a415f93c70712e0bb83ea8c6bdb97053d27"},
	}
	for _, tc := range cases {
		sd, err := tc.sign()
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if sd.Sig != tc.want {
			t.Errorf("%s: MAC %s, want %s", tc.name, sd.Sig, tc.want)
		}
		if sd.ApprovalID != a.ID || sd.KeyID != "k1" || sd.Scheme != 2 {
			t.Errorf("%s: signed %q under %q", tc.name, sd.ApprovalID, sd.KeyID)
		}
	}
}

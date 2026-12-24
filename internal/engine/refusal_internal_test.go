package engine

import (
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
)

// fit names every cause the answer and the fold show, first cause
// first: the one judgment planDecision applies and RefusalOf reads back.
func TestFitNamesEachCause(t *testing.T) {
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	w := journal.WaitHead{WaitID: "w1", Commitment: "m1:x", DeadlineMs: 60_000}
	q2 := w
	q2.Quorum = 2
	ok := journal.DecisionHead{WaitID: "w1", Commitment: "m1:x", Outcome: OutcomeApprove}
	with := func(f func(*journal.DecisionHead)) journal.DecisionHead { h := ok; f(&h); return h }
	cases := []struct {
		name    string
		h       journal.DecisionHead
		payload string
		w       journal.WaitHead
		who     string
		counted bool
		at      time.Time
		want    Refusal
	}{
		{"applies", ok, `{}`, w, "from:bob", false, at, ""},
		{"other wait", with(func(h *journal.DecisionHead) { h.WaitID = "w2" }), `{}`, w, "from:bob", false, at, RefusedOtherWait},
		{"other arguments", with(func(h *journal.DecisionHead) { h.Commitment = "m1:y" }), `{}`, w, "from:bob", false, at, RefusedOtherWait},
		{"malformed edit", with(func(h *journal.DecisionHead) { h.Outcome = OutcomeEdit }), `{ "a":1}`, w, "from:bob", false, at, RefusedMalformed},
		{"no such outcome", with(func(h *journal.DecisionHead) { h.Outcome = "maybe" }), `{}`, w, "from:bob", false, at, RefusedMalformed},
		{"unsigned under a quorum", ok, `{}`, q2, "from:bob", false, at, RefusedSignatureRequired},
		{"counted already", ok, `{}`, q2, "key:k1", true, at, RefusedCounted},
		{"always under a quorum", with(func(h *journal.DecisionHead) { h.Always = true }), `{}`, q2, "key:k1", false, at, RefusedAlwaysUnderQuorum},
		{"at the expiry", ok, `{}`, w, "from:bob", false, at.Add(time.Minute), RefusedExpired},
		{"past its not_after", with(func(h *journal.DecisionHead) { h.NotAfter = journal.Time{Time: at.Add(-time.Second)} }), `{}`, w, "from:bob", false, at, RefusedNotAfter},
		{"an unsigned deny under a quorum", with(func(h *journal.DecisionHead) { h.Outcome = OutcomeDeny }), `{"reason":"no"}`, q2, "from:bob", false, at, ""},
	}
	for _, c := range cases {
		if got := fit(c.h, []byte(c.payload), c.w, at, c.who, c.counted, c.at); got != c.want {
			t.Errorf("%s: fit = %q, want %q", c.name, got, c.want)
		}
	}
}

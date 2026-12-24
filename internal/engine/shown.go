package engine

import (
	"bytes"
	"crypto/hmac"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/weftbase/weft/journal"
)

// Shown is the call an approval shows the person who answers it: what a
// signature holds beside the answer itself (DecisionMAC), so a call the
// signer did not see never runs on the signature.
type Shown struct {
	Tool string
	Args json.RawMessage
	// Quorum is how many approvers the approval asks for; 0 reads as 1.
	Quorum int
}

// shownOf is the call wait w shows, asked of quorum approvers.
func shownOf(w *Wait, quorum int) Shown { return Shown{Tool: w.Name, Args: w.Args, Quorum: quorum} }

// fields are s as the signed tuple holds it: the tool's name, the tagged
// hash of the arguments (plainArgs) and the quorum. The hash is an input
// of the MAC and is stored nowhere: alone it would let a reader guess the
// arguments.
func (s Shown) fields() []string {
	return []string{s.Tool, journal.ChainHash(plainArgs(s.Args)), strconv.Itoa(max(1, s.Quorum))}
}

// sameCall reports whether s and o are the same call: the tool and the
// arguments.
func (s Shown) sameCall(o Shown) bool {
	return s.Tool == o.Tool && bytes.Equal(plainArgs(s.Args), plainArgs(o.Args))
}

// plainArgs is the one form of call arguments a signature holds. It is
// the same for every way to write the same JSON, so a service that parses
// the shown call and prints it again signs what was shown: spaces, the
// order of keys, escapes and the spelling of a number (7.50 and 7.5, 100
// and 1e2) do not count, its value and every text do.
// journal.Canonicalize is not it: that form has no fractions. Arguments
// another reader may read otherwise (not JSON, a key twice, text that is
// not Unicode) count byte for byte.
func plainArgs(args json.RawMessage) []byte {
	args = normalArgs(args)
	asIs := append([]byte("raw:"), args...) // no plain value starts so
	doc, err := decodeJSON(args)
	if err != nil || repeatedKeys(args, func(k string) string { return k }) {
		return asIs
	}
	out, ok := appendPlain(nil, doc)
	if !ok {
		return asIs
	}
	return out
}

// appendPlain appends v (decodeJSON) to b, each value under its kind and
// its length; false for a text that holds U+FFFD, which the decoder also
// puts in the place of what is not Unicode.
func appendPlain(b []byte, v any) ([]byte, bool) {
	ok := true
	switch v := v.(type) {
	case map[string]any:
		b = fmt.Appendf(b, "{%d:", len(v))
		for _, k := range slices.Sorted(maps.Keys(v)) {
			var kept, held bool
			b, kept = appendPlain(b, k)
			b, held = appendPlain(b, v[k])
			ok = ok && kept && held
		}
	case []any:
		b = fmt.Appendf(b, "[%d:", len(v))
		for _, e := range v {
			var held bool
			b, held = appendPlain(b, e)
			ok = ok && held
		}
	case string:
		b, ok = fmt.Appendf(b, "s%d:%s", len(v), v), !strings.ContainsRune(v, '\uFFFD')
	case json.Number:
		n := plainNumber(string(v))
		b = fmt.Appendf(b, "n%d:%s", len(n), n)
	case nil:
		b = append(b, "null;"...)
	default: // true, false
		b = fmt.Appendf(b, "%v;", v)
	}
	return b, ok
}

// plainNumber is the JSON number lit by its exact value: the digits
// without the zeros around them, and a power of ten. A power out of an
// int's range stays as written.
func plainNumber(lit string) string {
	digits, exp, _ := strings.Cut(strings.ToLower(lit), "e")
	power := 0
	if exp != "" {
		var err error
		if power, err = strconv.Atoi(exp); err != nil || power > 1<<30 || power < -1<<30 {
			return lit
		}
	}
	digits, negative := strings.CutPrefix(digits, "-")
	whole, frac, _ := strings.Cut(digits, ".")
	digits = strings.TrimLeft(whole+frac, "0")
	power -= len(frac)
	short := strings.TrimRight(digits, "0")
	power += len(digits) - len(short)
	switch {
	case short == "":
		return "0"
	case negative:
		short = "-" + short
	}
	return short + "e" + strconv.Itoa(power)
}

// decided is a recorded approve or edit of a wait, and the wait it named:
// what its signature is verified over again before the call runs.
type decided struct {
	rec  journal.StoredRecord
	wait *Wait
}

// approvalsNeeded is how many approvers a call of tool needs, waiting at
// w (nil: it has no wait): what w recorded or what the worker's own tool
// asks, whichever is more, so a wait changed in the store asks no less.
func (x *wake) approvalsNeeded(tool string, w *Wait) int {
	n := max(1, int(x.exec.Tools[tool].Quorum))
	if w != nil {
		n = max(n, w.Head.Approvals())
	}
	return n
}

// signers are the approver keys whose recorded, signed approval holds for
// call at step and rev: an approve over this very call, or the edit that
// made it, signed for this session (commits). Each signature is verified
// again, with the ring as it is now.
func (x *wake) signers(step string, rev uint32, call Shown) map[string]bool {
	ts := x.st.Steps[step]
	if ts == nil {
		return map[string]bool{}
	}
	return signersOf(ts, x.k, rev, call, x.w.DecisionKeys, x.commits)
}

// signersOf is signers of ts, a step of session k, with ring. A reader that
// does not hold the session's secret gives no commits.
func signersOf(ts *ToolStep, k journal.SessionKey, rev uint32, call Shown, ring Keyring, commits func(*Wait, string) bool) map[string]bool {
	keys := map[string]bool{}
	for _, d := range ts.decided {
		sd, ok := SignedOf(k, d.rec)
		if !ok {
			continue
		}
		at := rev
		sd.Shown = call
		if sd.Outcome == OutcomeEdit {
			// The editor saw the call before the edit, and signed the new
			// arguments.
			at = rev - 1
			sd.Shown = shownOf(d.wait, call.Quorum)
			ok = call.sameCall(Shown{Tool: d.wait.Name, Args: sd.Payload})
		}
		if ok && sd.Rev == at && (commits == nil || commits(d.wait, sd.Commitment)) && VerifyDecision(ring, sd) {
			keys[sd.Sig.KeyID] = true
		}
	}
	return keys
}

// allowed checks a call about to run at step that somebody must allow,
// where only signatures allow (a session that requires them, a quorum
// above one): enough approvers signed this very call, or a signed "always"
// (vouched) or the tool's own rule (ruled) allowed it, which both hold
// where one approver is enough. Everything it goes by is signed or the worker's own
// configuration, so a call no approver allowed does not run whatever the
// store says: the wake fails with ErrDamaged. nil for any other call.
func (x *wake) allowed(step string) error {
	ts := x.st.Steps[step]
	cur := ts.Current()
	if ts.Wait == nil && x.parkSource(IntentSpec{Name: cur.Name}) == "" {
		return nil
	}
	call := Shown{Tool: cur.Name, Args: cur.Args, Quorum: x.approvalsNeeded(cur.Name, ts.Wait)}
	if !x.signedOnly && call.Quorum == 1 {
		return nil
	}
	if t, ok := x.w.tool(cur.Name); ok && cur.Child != "" && cur.Input != t.childInput(cur.Args) {
		return fmt.Errorf("%w: the input stored for the subagent call of tool %q (step %s) is not the one its arguments give: it was not started", ErrDamaged, cur.Name, step)
	}
	n := len(x.signers(step, cur.Rev, call))
	if n >= call.Quorum || x.ruled(step, cur.Rev, call) || slices.ContainsFunc(cur.Head.Authz, func(ref journal.Ref) bool {
		g := x.st.grantSeqs[ref.Seq]
		return g != nil && x.vouched(g) && grantMatches(g.Grant, cur.Name, cur.Args)
	}) {
		return nil
	}
	return fmt.Errorf("%w: the call of tool %q (step %s) was not run: %d of the %d signed approvals it needs verify. "+
		"The store was changed, an approver key was removed, or it was approved under another weft version or another quorum. Cancel the turn to go on",
		ErrDamaged, cur.Name, step, n, call.Quorum)
}

// ruleProof is what the decision record of a tool's approval rule holds as
// its payload where only signed decisions allow a call: the signed tuple
// under the session's own secret, as the rule holds no approver key.
type ruleProof struct {
	MAC string `json:"mac"`
}

// ruleMAC is the proof that this session's rule approved call at step and
// rev.
func (x *wake) ruleMAC(step string, rev uint32, call Shown) string {
	return DecisionMAC(x.salt, SignedDecision{Namespace: x.k.Namespace, Session: x.k.ID, Step: step, Rev: rev, Outcome: OutcomeApprove, ApprovedBy: ViaRule, Shown: call})
}

// ruled reports a recorded approval of the tool's rule for call at step
// and rev that a holder of the session's secret wrote.
func (x *wake) ruled(step string, rev uint32, call Shown) bool {
	return slices.ContainsFunc(x.st.Steps[step].decided, func(d decided) bool {
		var p ruleProof
		return json.Unmarshal(d.rec.Payload.Inline, &p) == nil && hmac.Equal([]byte(p.MAC), []byte(x.ruleMAC(step, rev, call)))
	})
}

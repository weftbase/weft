package engine

import (
	"bytes"
	"context"
	"errors"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/journal"
)

// verdict is what the chain's rule step decided, or its evidence.
type verdict struct {
	outcome string // OutcomeApprove or OutcomeDeny; evidence: OutcomeDeclined, …
	reason  string
	via     string
	actor   *journal.Actor
}

// asked is what the chain's rule step answered about one call: ok, it
// decided (v); otherwise noVerdict is the evidence of its silence
// (OutcomeDeclined, OutcomeTimedOut or OutcomePanicked), kept beside the
// wait as a non-critical decision and never applied.
type asked struct {
	v         verdict
	ok        bool
	noVerdict verdict
}

// failed reports a rule that gave no answer at all (it panicked or did
// not answer by its bound), as opposed to one that asked for a person:
// its call is not left to a session allow grant (fail closed).
func (a asked) failed() bool {
	return !a.ok && a.noVerdict.outcome != OutcomeDeclined
}

// asksRule reports a call an approval rule is asked about, its tool
// having one: a first call no person decided (no approvals but a
// session allow grant's: the rule comes before allow grants). A call a
// deny grant refused never reaches here (settled by Plan).
func asksRule(sp IntentSpec) bool {
	return sp.Frozen == nil && (len(sp.Approvals) == 0 || sp.Grant != "")
}

// chainBound reports a call its tool's approval rule (t.Rule) is asked
// about (asksRule).
func chainBound(t Tool, sp IntentSpec) bool { return t.Rule != nil && asksRule(sp) }

// errGoexit is user code that ended the goroutine it ran on
// (runtime.Goexit, which a test's t.FailNow calls): it returned nothing.
var errGoexit = errors.New("it ended its goroutine before it returned (runtime.Goexit)")

// askChain asks each call's approval rule about the calls of one batch
// it is bound to (chainBound), by step, all at once, each rule on its own
// goroutine, under the turn's run context (runCtx, as a tool call's),
// each bounded by its tool's rule bound (Tool.ruleBound) on the
// worker's clock. It waits as a tool call is waited for (await): the
// lease is renewed meanwhile, so a rule slower than the lease's TTL
// does not lose it. A rule that has not answered by its bound has given
// no verdict (OutcomeTimedOut), its late answer dropped; one that panics
// or ends its goroutine (reported once, Worker.Panicked "ApprovalRule") has given none either
// (OutcomePanicked). Under push the plan reserved the bounds before the
// batch (PushBudget.ruleTime), so no budget cuts a rule short. When the
// lease is lost or the wake's context ends first, the rules still
// deciding are left as timed out: nothing the wake writes after lands.
func (x *wake) askChain(bound []IntentSpec) map[string]asked {
	out := make(map[string]asked, len(bound))
	if len(bound) == 0 {
		return out
	}
	rctx, cancel := context.WithCancel(x.stepCtx(x.ctx, bound[0].Model))
	defer cancel()
	type reply struct {
		i               int
		outcome, reason string
		why             string
	}
	// Each call sends twice at most, its rule's answer and its bound's
	// passing; the first per call counts.
	ch := make(chan reply, 2*len(bound))
	now := x.lease.clock.Now()
	for i, sp := range bound {
		t, _ := x.w.tool(sp.Name)
		cctx, ccancel := context.WithCancel(rctx)
		at := now.Add(t.ruleBound())
		timer := x.lease.clock.TimerAt(at)
		go func() {
			defer timer.Stop()
			select {
			case <-timer.C():
				ccancel()
				ch <- reply{i: i, why: OutcomeTimedOut}
			case <-cctx.Done():
			}
		}()
		rule := t.Rule
		call := core.ToolCallPart{ID: sp.Call, Name: sp.Name, Args: bytes.Clone(sp.Args)}
		ended := seam.Running(rctx)
		go func() {
			defer ended()
			defer ccancel()
			rp := reply{i: i, why: OutcomePanicked} // unless the rule returns
			defer func() {
				switch p := recover(); {
				case p != nil:
					x.w.panicked("ApprovalRule", p)
				case rp.why == OutcomePanicked:
					x.w.panicked("ApprovalRule", errGoexit)
				}
				ch <- rp
			}()
			o, r := rule(withBound(cctx, x.lease.clock, at), call)
			if cctx.Err() != nil || !x.lease.clock.Now().Before(at) {
				rp.why = OutcomeTimedOut // late: its bound (or the wake's end) came first
				return
			}
			rp = reply{i: i, outcome: o, reason: r}
		}()
	}
	replies := make([]*reply, len(bound))
	for settled := 0; settled < len(bound); {
		rp, err := await(x.lease, ch)
		if err != nil {
			break // the lease lost, or the wake's context ended
		}
		if replies[rp.i] == nil {
			replies[rp.i] = &rp
			settled++
		}
	}
	for i, sp := range bound {
		a, actor := asked{}, &journal.Actor{Kind: ViaRule, ID: sp.Name}
		rp := replies[i]
		switch {
		case rp == nil:
			a.noVerdict = verdict{outcome: OutcomeTimedOut, via: ViaRule, actor: actor}
		case rp.why != "":
			a.noVerdict = verdict{outcome: rp.why, via: ViaRule, actor: actor}
		case rp.outcome == OutcomeApprove:
			a.v, a.ok = verdict{outcome: OutcomeApprove, via: ViaRule, actor: actor}, true
		case rp.outcome == OutcomeDeny:
			reason := "DENIED"
			if rp.reason != "" {
				reason += ": " + rp.reason
			}
			a.v, a.ok = verdict{outcome: OutcomeDeny, reason: reason, via: ViaRule, actor: actor}, true
		default:
			a.noVerdict = verdict{outcome: OutcomeDeclined, via: ViaRule, actor: actor}
		}
		out[sp.Step] = a
	}
	return out
}

// chainRecords builds the first records of a call to a tool that needs
// approval, at seq (the first of them), with what its approval rule
// answered about it (askChain; ruled false: not asked). Every answer of
// the rule is recorded: its wait first; then, in the same append, one
// non-critical decision when the rule gave no verdict (OutcomeDeclined,
// OutcomeTimedOut, OutcomePanicked: evidence for Audit, never applied);
// then, when the rule asked for a person and a session allow grant
// approved the call (spec.Grant), the call's intent naming the grant. A
// rule that panicked or timed out fails closed: the grant is not used
// and the call waits for a person. When the rule decided: a decision
// over the wait recorded as an ordinary one (non-critical, its effect
// beside it, Via ViaRule): for an approval, the call's intent naming
// it, and on a signed-only session the proof that this worker asked the
// rule (ruleProof); for a refusal, a `denied` result reading "DENIED: <reason>". Under
// a quorum above one an approval is unsigned and cannot count (J14): it
// is kept as evidence (never applied) and the call parks for signed
// approvers; a refusal still decides. A call no rule was asked about
// that a session allow grant approved gets its intent alone. At most
// three records: within chainRoom. fresh reports a written intent.
func (x *wake) chainRecords(sp IntentSpec, seq uint64, a asked, ruled bool, src string) (recs []journal.Record, fresh bool, err error) {
	switch {
	case a.ok:
		sp.Grant, sp.Approvals = "", nil // the rule decides before any allow grant
	case !ruled && sp.Grant != "": // the session grant decides
		in, err := x.intentRecord(sp)
		return []journal.Record{in}, err == nil, err
	case a.failed():
		sp.Grant, sp.Approvals = "", nil // fail closed: a person decides
	}
	wait, err := x.waitRecord(sp, x.exec.Tools[sp.Name].Quorum, src)
	if err != nil {
		return nil, false, err
	}
	var wh journal.WaitHead
	if err := decodeHead(wait.Head, &wh); err != nil {
		return nil, false, err
	}
	recs = []journal.Record{wait}
	decision := func(v verdict) (journal.Record, error) {
		payload := []byte(`{}`)
		if v.outcome == OutcomeApprove && x.signedOnly {
			p, err := journal.Marshal(ruleProof{MAC: x.ruleMAC(sp.Step, sp.Rev, Shown{Tool: sp.Name, Args: sp.Args})})
			if err != nil {
				return journal.Record{}, err
			}
			payload = p
		}
		dec, err := x.randomRecord(journal.KindDecision, "", sp.Step, 0, false,
			journal.DecisionHead{WaitID: wh.WaitID, Commitment: wh.Commitment, Outcome: v.outcome, Via: v.via}, payload)
		dec.Actor = v.actor
		return dec, err
	}
	if !a.ok {
		if ruled {
			ev, err := decision(a.noVerdict)
			if err != nil {
				return nil, false, err
			}
			recs = append(recs, ev)
		}
		if sp.Grant == "" {
			return recs, false, nil
		}
		in, err := x.intentRecord(sp) // the rule asked for a person; the session grant decides
		if err != nil {
			return nil, false, err
		}
		return append(recs, in), true, nil
	}
	dec, err := decision(a.v)
	if err != nil {
		return nil, false, err
	}
	decSeq := seq + uint64(len(recs))
	recs = append(recs, dec)
	switch {
	case a.v.outcome == OutcomeApprove && wh.Approvals() > 1:
		return recs, false, nil // unsigned: evidence, never counted (J14)
	case a.v.outcome == OutcomeDeny:
		res, err := x.resultRecord(sp.Step, sp.Attempt, journal.ToolResultHead{Status: journal.ToolDenied}, deniedPayload(sp.Step, a.v.reason), false)
		return append(recs, res), false, err
	}
	sp.Approvals = []uint64{decSeq}
	in, err := x.intentRecord(sp)
	if err != nil {
		return nil, false, err
	}
	return append(recs, in), true, nil
}

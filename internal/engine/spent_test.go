package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// What a subagent reports it spent (child_usage): on its answer, on the
// result or the note the answer becomes, in the limit of the run that made
// the call, and in Usage's Delegated once the subagent is gone.

const toolConfirm = "confirm" // a tool of both sides that a person approves

var (
	parentStep = core.Usage{InputTokens: 5, OutputTokens: 1}  // every parent answer
	childStep  = core.Usage{InputTokens: 45, OutputTokens: 2} // every subagent answer
)

// spendEnv is a parent and its subagent whose scripted models count what
// they give out.
type spendEnv struct {
	*env
	opts    []ChildOption // the research tool's, beside RunsAgent
	timeout time.Duration // the research tool's
	limit   core.Usage    // the parent's UsageLimit
	own     core.Usage    // the subagent's UsageLimit
	compact *CompactConfig
	// delivered is the parent worker's MaxDeliveredTurns.
	delivered int
	// parent and child answer ask n (from 1) of a session.
	parent, child func(n int) Response
	asks          map[string]int // by session id
	given         core.Usage
}

func newSpendEnv(t *testing.T, backend string) *spendEnv {
	return &spendEnv{env: newEnvOn(t, backend), asks: map[string]int{},
		parent: func(n int) Response {
			if n > 1 {
				return Say("done")
			}
			return callsOf(toolResearch)
		},
		child: func(n int) Response {
			if n > 1 {
				return Say("child found")
			}
			return callsOf(ToolLookup)
		}}
}

// callsOf is an answer that calls each tool once.
func callsOf(names ...string) Response {
	var cs []Call
	for i, n := range names {
		cs = append(cs, Call{ID: fmt.Sprintf("%s-%d", n, i), Name: n, Args: json.RawMessage(`{}`)})
	}
	return CallTools(cs...)
}

func isSubagent(k journal.SessionKey) bool { return strings.HasPrefix(k.ID, "c") }

func (p *spendEnv) workerFor(k journal.SessionKey) Worker {
	confirm := p.world.SafeTool(toolConfirm)
	confirm.Approval = true
	tools := []Tool{p.world.SafeTool(ToolLookup), confirm}
	script, cost := p.child, childStep
	if !isSubagent(k) {
		research := ChildTool(toolResearch, []byte(`{"type":"object"}`), append([]ChildOption{RunsAgent(testChildAgent)}, p.opts...)...)
		research.Timeout = p.timeout
		tools, script, cost = append(tools, research), p.parent, parentStep
	}
	w := forkWorker(p.worker(tools, nil))
	w.Model = modelFunc(func(context.Context, Request) (Response, error) {
		p.asks[k.ID]++
		r := script(p.asks[k.ID])
		r.Usage = cost
		p.given = p.given.Add(cost)
		return r, nil
	})
	if isSubagent(k) {
		w.Compact, w.UsageLimit = p.compact, p.own
	} else {
		w.UsageLimit, w.MaxDeliveredTurns = p.limit, p.delivered
	}
	return w
}

func (p *spendEnv) wakeOf(k journal.SessionKey) {
	p.t.Helper()
	if err := p.workerFor(k).Wake(ctx, k); err != nil {
		p.t.Fatalf("wake %s: %v", k.ID, err)
	}
}

func (p *spendEnv) drive() {
	p.t.Helper()
	for range 40 {
		ks, err := p.store.Wakes().Due(ctx, p.clk.Now())
		if err != nil {
			p.t.Fatal(err)
		}
		if len(ks) == 0 {
			return
		}
		for _, k := range ks {
			p.wakeOf(k)
		}
	}
	p.t.Fatal("still due after 40 rounds")
}

// research is the first subagent call's step and subagent.
func (p *spendEnv) research() (string, journal.SessionKey) {
	p.t.Helper()
	return p.researchOf(p.k)
}

// researchOf is research of session k, without the calls a fork copied.
func (p *spendEnv) researchOf(k journal.SessionKey) (string, journal.SessionKey) {
	p.t.Helper()
	for _, r := range p.readOf(k) {
		if r.Kind == journal.KindChild && r.Phase == journal.PhaseIntent {
			var h journal.ChildIntentHead
			if err := DecodeHead(r.Head, &h); err != nil {
				p.t.Fatal(err)
			}
			if h.Origin != nil {
				continue
			}
			return r.Step, journal.SessionKey{Namespace: p.k.Namespace, ID: h.ChildSession}
		}
	}
	p.t.Fatal("no subagent call")
	return "", journal.SessionKey{}
}

func (p *spendEnv) usage(k journal.SessionKey) SessionUsage {
	p.t.Helper()
	var uv UsageView
	if err := NewViews(p.store).View(ctx, k, func(v *View) error {
		uv = UsageOf(v)
		return nil
	}); err != nil {
		p.t.Fatal(err)
	}
	u, err := Delegator{Store: p.store}.UsageFrom(ctx, k, uv)
	if err != nil {
		p.t.Fatal(err)
	}
	return u
}

// wantAll fails unless k's Usage is all that the scripted models gave out.
func (p *spendEnv) wantAll(when string) {
	p.t.Helper()
	u := p.usage(p.k)
	if got := u.Turns.Add(u.Summaries).Add(u.Delegated); got != p.given {
		p.t.Fatalf("%s: usage %+v, together %+v; the models gave out %+v", when, u, got, p.given)
	}
}

// reports are the child_usage of the records of k that carry one, each
// with its kind.
func (p *spendEnv) reports(k journal.SessionKey) []string {
	p.t.Helper()
	var out []string
	for _, r := range p.readOf(k) {
		var h struct {
			U json.RawMessage `json:"child_usage"`
		}
		if err := DecodeHead(r.Head, &h); err != nil {
			p.t.Fatal(err)
		}
		if h.U != nil {
			out = append(out, r.Kind+"/"+r.Phase+" "+string(h.U))
		}
	}
	return out
}

func (p *spendEnv) wantReports(k journal.SessionKey, want ...string) {
	p.t.Helper()
	if got := p.reports(k); strings.Join(got, "\n") != strings.Join(want, "\n") {
		p.t.Fatalf("reports %q, want %q", got, want)
	}
}

// wantEnd fails unless k's last run ended for reason after asks model steps.
func (p *spendEnv) wantEnd(k journal.SessionKey, reason string, asks int) {
	p.t.Helper()
	s := p.foldOf(k)
	if tr := s.Turn(); tr == nil || !tr.Ended || tr.Reason != reason || len(tr.Models) != asks {
		p.t.Fatalf("run %+v, want ended %q after %d steps", tr, reason, asks)
	}
}

// approve approves every open call of k.
func (p *spendEnv) approve(k journal.SessionKey) {
	p.t.Helper()
	s := p.foldOf(k)
	for _, id := range s.Pending() {
		if ts := s.Steps[id]; ts.Open() {
			if _, err := (Inbox{Store: p.store}).Decide(ctx, k, user, "ok-"+id, DecisionFor(ts.Wait, OutcomeApprove), SigningKey{}); err != nil {
				p.t.Fatal(err)
			}
		}
	}
}

var opsErasure = journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical, Actor: &journal.Actor{Kind: "operator", ID: "op1"}}

// remove erases or deletes k alone.
func (p *spendEnv) remove(how string, s journal.Store, k journal.SessionKey) {
	p.t.Helper()
	var err error
	if how == "erased" {
		err = errors.Join(Erase(ctx, s, k, opsErasure))
	} else {
		err = errors.Join(Delete(ctx, s, k))
	}
	if err != nil {
		p.t.Fatal(err)
	}
}

const (
	oneStep  = `{"input":45,"output":2}`
	twoSteps = `{"input":90,"output":4}`
)

// A subagent that spends 90 of its parent's limit of 100 ends the parent's
// run at the next step, whichever way the answer comes.
func TestSubagentSpendCountsForTheLimit(t *testing.T) {
	for _, b := range backends {
		t.Run(b+"/answer", func(t *testing.T) {
			for limit, reason := range map[int64]string{94: EndUsageLimit, 95: ""} { // 5 + 90
				p := newSpendEnv(t, b)
				p.limit = core.Usage{InputTokens: limit}
				p.offer("m1", "go")
				p.drive()
				if reason == "" {
					p.wantEnd(p.k, "", 2)
				} else {
					p.wantEnd(p.k, reason, 1)
					if got := string(p.fold().Turns[0].EndPayload); !strings.Contains(got, "input 95/94") {
						t.Fatalf("the end says %s", got)
					}
				}
				p.wantReports(p.k, "child/result "+twoSteps)
				p.wantAll("at the end")
				if tr := p.fold().Turns[0]; TurnUsage(ptr(p.fold()), &tr).InputTokens != 5*int64(len(tr.Models)) {
					t.Fatal("the run's own usage holds the subagent's")
				}
			}
		})
		t.Run(b+"/output", func(t *testing.T) {
			p := newSpendEnv(t, b)
			p.limit = core.Usage{OutputTokens: 4}
			p.offer("m1", "go")
			p.drive()
			p.wantEnd(p.k, EndUsageLimit, 1)
		})
		for _, deliver := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/background/deliver=%v", b, deliver), func(t *testing.T) {
				p := newSpendEnv(t, b)
				p.opts = []ChildOption{Async()}
				if deliver {
					p.opts = append(p.opts, Deliver())
				}
				p.limit = core.Usage{InputTokens: 99}
				p.parent = func(n int) Response {
					switch n {
					case 1:
						return callsOf(toolResearch)
					case 2: // the subagent answers while the run is open
						_, ck := p.research()
						p.wakeOf(ck)
						return callsOf(ToolLookup)
					}
					return Say("done")
				}
				p.offer("m1", "go")
				p.wakeOf(p.k)
				p.wantEnd(p.k, EndUsageLimit, 2)
				p.wantReports(p.k, "inbox/note "+twoSteps)
				p.wantAll("at the end")
			})
		}
		t.Run(b+"/late", func(t *testing.T) {
			p := newSpendEnv(t, b)
			p.timeout = time.Minute
			p.limit = core.Usage{InputTokens: 54} // 5 + 5 + 45
			p.child = func(int) Response { return callsOf(toolConfirm) }
			p.parent = func(n int) Response {
				switch n {
				case 1:
					return callsOf(toolResearch)
				case 2: // the model read `unknown`; the subagent ends now
					_, ck := p.research()
					p.wakeOf(ck)
					return callsOf(ToolLookup)
				}
				return Say("done")
			}
			p.offer("m1", "go")
			p.wakeOf(p.k)
			_, ck := p.research()
			p.wakeOf(ck) // one step, then it waits for a person
			p.clk.Add(time.Minute)
			p.wakeOf(p.k)
			p.wantEnd(p.k, EndUsageLimit, 2)
			p.wantReports(p.k, "child/result "+oneStep)
			p.wantAll("at the end")
		})
	}
}

func ptr[T any](v T) *T { return &v }

// An answer that comes when the run is over is of no later run's limit.
func TestSubagentSpendIsNotOfALaterRun(t *testing.T) {
	p := newSpendEnv(t, "memory")
	p.opts = []ChildOption{Async()}
	p.limit = core.Usage{InputTokens: 50}
	p.offer("m1", "go")
	p.wakeOf(p.k)
	_, ck := p.research()
	p.wakeOf(ck)
	p.parent = func(n int) Response {
		if n == 3 {
			return callsOf(ToolLookup)
		}
		return Say("done")
	}
	p.offer("m2", "and now?")
	p.drive()
	p.wantReports(p.k, "inbox/note "+twoSteps)
	p.wantEnd(p.k, "", 2)
	p.wantAll("at the end")
}

// twoCalls is a parent that calls its subagent and a tool that waits for a
// person, so its run is open when the subagent has answered.
func twoCalls(n int) Response {
	if n > 1 {
		return Say("done")
	}
	return callsOf(toolResearch, toolConfirm)
}

// A second report of a subagent, also with another number, counts for
// nothing: neither for the limit nor for Delegated.
func TestSubagentReportsOnce(t *testing.T) {
	for _, async := range []bool{false, true} {
		t.Run(fmt.Sprintf("async=%v", async), func(t *testing.T) {
			p := newSpendEnv(t, "sqlite")
			if async {
				p.opts = []ChildOption{Async()}
			}
			p.parent = twoCalls
			p.limit = core.Usage{InputTokens: 100}
			p.offer("m1", "go")
			p.drive()
			step, ck := p.research()
			if _, err := p.store.Offer(ctx, p.k, journal.InboxMsg{Kind: RowToolResult, DedupeKey: "again", From: ReservedSenderPrefix + ck.ID, Target: step, Attempt: 1,
				Head: json.RawMessage(`{"child_usage":{"input":70}}`), Payload: []byte(`"child found"`)}); err != nil {
				t.Fatal(err)
			}
			p.wakeOf(p.k)
			first := "child/result "
			if async {
				first = "inbox/note "
			}
			p.wantReports(p.k, first+twoSteps, `inbox/note {"input":70}`)
			p.wantAll("with the subagent")
			p.remove("deleted", p.store, ck)
			p.wantAll("without the subagent")
			p.approve(p.k)
			p.drive()
			p.wantEnd(p.k, "", 2) // 5 + 90 of 100
		})
	}
}

// A subagent erased or deleted, while it runs, with its answer not read yet
// or after it: the total stays the same, before the parent's next wake and
// after it.
func TestSubagentGoneKeepsTheTotal(t *testing.T) {
	for _, b := range backends {
		for _, how := range []string{"erased", "deleted"} {
			for _, when := range []string{"running", "answered", "read"} {
				for _, async := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/%s/%s/async=%v", b, how, when, async), func(t *testing.T) {
						p := newSpendEnv(t, b)
						if async {
							p.opts = []ChildOption{Async()}
						}
						report := twoSteps
						if when == "running" {
							report = oneStep
							p.child = func(int) Response { return callsOf(toolConfirm) }
						}
						p.offer("m1", "go")
						p.wakeOf(p.k)
						_, ck := p.research()
						p.wakeOf(ck)
						if when == "read" {
							p.drive()
						}
						p.wantAll("before")
						p.remove(how, p.store, ck)
						p.wantAll("gone")
						p.drive()
						p.wantAll("after the parent's wake")
						kind := "child/result "
						if async {
							kind = "inbox/note "
						}
						p.wantReports(p.k, kind+report)
						p.remove(how, p.store, ck) // a repeat reports nothing more
						p.drive()
						p.wantReports(p.k, kind+report)
					})
				}
			}
		}
	}
}

// brokenRead fails every read of session bad's records.
type brokenRead struct {
	journal.Store
	bad journal.SessionKey
}

func (s brokenRead) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	if k == s.bad {
		return nil, errors.New("broken")
	}
	return s.Store.Read(ctx, k, after, limit)
}

// A subagent whose records cannot be read is erased all the same, and
// reports no number.
func TestEraseOfAnUnreadableSubagent(t *testing.T) {
	p := newSpendEnv(t, "memory")
	p.child = func(int) Response { return callsOf(toolConfirm) }
	p.offer("m1", "go")
	p.wakeOf(p.k)
	_, ck := p.research()
	p.wakeOf(ck)
	p.remove("erased", brokenRead{p.store, ck}, ck)
	if st, err := p.store.Stat(ctx, ck); err != nil || st.Status != journal.StatusErased {
		t.Fatalf("subagent %+v %v, want erased", st, err)
	}
	p.drive()
	p.wantReports(p.k)
	p.wantEnd(p.k, "", 2)
}

// A subagent's summaries are in its report and in Delegated, but a summary
// after the run its parent started, and a later run there, are not in the
// report.
func TestSubagentSummariesAreReported(t *testing.T) {
	for _, later := range []bool{false, true} {
		t.Run(fmt.Sprintf("later=%v", later), func(t *testing.T) {
			p := newSpendEnv(t, "sqlite")
			sum := &fakeSum{text: "SUMMARY"}
			p.compact = &CompactConfig{Window: 2000, Reserve: 500, KeepRecent: 1, Summarizers: []CompactSummarizer{sum}, MaxPerSession: 1,
				Trigger: func(TriggerInput) bool { return true }}
			p.child = func(n int) Response {
				if n > 2 {
					return Say("child found")
				}
				return callsOf(ToolLookup)
			}
			p.parent = twoCalls
			p.offer("m1", "go")
			p.drive()
			if sum.calls() != 1 {
				t.Fatalf("%d summaries, want 1", sum.calls())
			}
			_, ck := p.research()
			spent := core.Usage{InputTokens: 7, OutputTokens: 3}
			p.given = p.given.Add(spent)
			p.wantReports(p.k, `child/result {"input":142,"output":9}`)
			p.wantAll("one summary")
			if !later {
				p.remove("deleted", p.store, ck)
				p.wantAll("gone")
				return
			}
			in := Inbox{Store: p.store}
			if _, _, err := in.Send(ctx, ck, user, "more", core.User("more")); err != nil {
				t.Fatal(err)
			}
			p.drive()
			if _, _, err := in.Compact(ctx, ck, user, "by-hand", *p.compact); err != nil {
				t.Fatal(err)
			}
			p.drive()
			p.given = p.given.Add(spent)
			p.wantAll("a later run and summary")
			to := p.moved(nil, p.k, ck) // where the subagent reports again
			to.compact = p.compact
			to.wakeOf(ck)
			to.wakeOf(p.k)
			to.wantReports(p.k, `child/result {"input":142,"output":9}`, `inbox/note {"input":142,"output":9}`)
			p.remove("deleted", p.store, ck)
			if u := p.usage(p.k).Delegated; u != (core.Usage{InputTokens: 142, OutputTokens: 9}) {
				t.Fatalf("Delegated %+v, want the reported run alone", u)
			}
		})
	}
}

// moved is p's sessions ks exported and imported into a new store, the
// subagent's report no longer in any inbox.
func (p *spendEnv) moved(edit func(*journal.Record), ks ...journal.SessionKey) *spendEnv {
	p.t.Helper()
	to := newSpendEnv(p.t, "sqlite")
	to.parent, to.child, to.limit, to.opts, to.given = p.parent, p.child, p.limit, p.opts, p.given
	for id, n := range p.asks {
		to.asks[id] = n
	}
	to.clk.Add(p.clk.Now().Sub(to.clk.Now()))
	if err := to.store.Delete(ctx, to.k); err != nil {
		p.t.Fatal(err)
	}
	for _, k := range ks {
		var b bytes.Buffer
		if err := journal.Export(ctx, p.store, k, &b); err != nil {
			p.t.Fatal(err)
		}
		x, err := journal.ReadExport(&b)
		if err != nil {
			p.t.Fatal(err)
		}
		if edit != nil {
			var rs []journal.Record
			for _, r := range p.readOf(k) {
				edit(&r.Record)
				rs = append(rs, r.Record)
			}
			reserve, open := x.Reserve, x.OpenTurn
			if x, err = journal.Copy(p.headerOf(k), x.MinReader, rs); err != nil {
				p.t.Fatal(err)
			}
			x.Reserve, x.OpenTurn = reserve, open
		}
		if _, err := to.store.Import(ctx, x); err != nil {
			p.t.Fatal(err)
		}
	}
	return to
}

// After an export and import of both sessions the finished subagent answers
// again: the limit and Delegated stay the same. With the parent alone,
// Delegated is the reported number.
func TestSubagentSpendAfterAMove(t *testing.T) {
	p := newSpendEnv(t, "sqlite")
	p.parent = twoCalls
	p.limit = core.Usage{InputTokens: 100}
	p.offer("m1", "go")
	p.drive()
	_, ck := p.research()
	want := p.usage(p.k)

	alone := p.moved(nil, p.k)
	if got := alone.usage(p.k); got != want {
		t.Fatalf("the parent alone: %+v, want %+v", got, want)
	}
	both := p.moved(nil, p.k, ck)
	both.wakeOf(ck)
	both.wakeOf(p.k)
	both.wantReports(p.k, "child/result "+twoSteps, "inbox/note "+twoSteps)
	if got := both.usage(p.k); got != want {
		t.Fatalf("both: %+v, want %+v", got, want)
	}
	both.remove("deleted", both.store, ck)
	if got := both.usage(p.k); got != want {
		t.Fatalf("the subagent deleted there: %+v, want %+v", got, want)
	}
	both.approve(p.k)
	both.drive()
	both.wantEnd(p.k, "", 2) // 5 + 90 of 100
	both.wantAll("at the end")
}

// Records without the field read as they did: the limit counts the
// parent's own steps, Delegated reads the subagent, and a subagent that is
// gone drops out.
func TestRecordsWithoutAReport(t *testing.T) {
	p := newSpendEnv(t, "sqlite")
	p.parent = twoCalls
	p.limit = core.Usage{InputTokens: 50}
	p.offer("m1", "go")
	p.drive()
	_, ck := p.research()
	old := p.moved(func(r *journal.Record) {
		if r.Kind == journal.KindChild && r.Phase == journal.PhaseResult {
			r.Head = json.RawMessage(strings.Replace(string(r.Head), `"child_usage":`+twoSteps+`,`, "", 1))
		}
	}, p.k, ck)
	old.wantReports(p.k)
	old.wantAll("with the subagent")
	if err := old.store.Delete(ctx, ck); err != nil { // as an older weft would: no report
		t.Fatal(err)
	}
	if u := old.usage(p.k); u.Delegated != (core.Usage{}) || u.Turns != parentStep {
		t.Fatalf("usage %+v, want the parent's step alone", u)
	}
	old.approve(p.k)
	old.drive()
	old.wantEnd(p.k, "", 2)
}

// A fork's open run counts for its limit what the subagents it copied
// reported, as it counts the copied steps; its Usage counts neither.
func TestForkCountsCopiedReports(t *testing.T) {
	for limit, end := range map[int64]string{94: EndUsageLimit, 95: ""} {
		p := newSpendEnv(t, "sqlite")
		p.parent = twoCalls
		p.offer("m1", "go")
		p.drive()
		fk := p.fork(p.stat().HeadSeq, "f1")
		p.asks[fk.ID] = 1
		p.wantReports(fk, "child/result "+twoSteps)
		p.limit = core.Usage{InputTokens: limit}
		p.approve(fk)
		p.wakeOf(fk)
		steps := 1
		var own core.Usage
		if end == "" {
			steps, own = 2, parentStep
		}
		p.wantEnd(fk, end, steps)
		if u := p.usage(fk); u != (SessionUsage{Turns: own}) {
			t.Fatalf("the fork's usage %+v, want its own %+v", u, own)
		}
		_, ck := p.research()
		p.remove("deleted", p.store, ck)
		if u := p.usage(fk); u != (SessionUsage{Turns: own}) {
			t.Fatalf("the fork's usage %+v once the subagent is gone", u)
		}
	}
}

// Only a subagent's answer carries a number: a tool's answer with one is
// recorded without it.
func TestAToolReportsNoSubagentSpend(t *testing.T) {
	p := newSpendEnv(t, "memory")
	p.parent = twoCalls
	p.offer("m1", "go")
	p.drive()
	for id, ts := range p.fold().Steps {
		if ts.Current().Name != toolConfirm {
			continue
		}
		for _, from := range []string{"nobody", ReservedSenderPrefix + "nobody"} {
			if _, err := p.store.Offer(ctx, p.k, journal.InboxMsg{Kind: RowToolResult, DedupeKey: from, From: from, Target: id, Attempt: 1,
				Head: json.RawMessage(`{"child_usage":{"input":70}}`), Payload: []byte(`"x"`)}); err != nil {
				t.Fatal(err)
			}
		}
	}
	p.wakeOf(p.k)
	p.wantReports(p.k, "child/result "+twoSteps)
}

// A report that is no number of tokens (a negative field, another type)
// counts as none: the answer it came with stands, the record it becomes
// has no number, and the subagent's own report counts after it.
func TestAReportThatIsNoNumber(t *testing.T) {
	for _, bad := range []string{`{"input":-500}`, `{"input":70,"output":-1}`, `{"cache_read":-1,"input":70}`, `{"cache_write":-1,"input":70}`, `{"input":70,"reasoning":-1}`,
		`{"input":1099511627777}`, `{"input":70,"output":9223372036854775807}`, `{"input":"70"}`, `"70"`, `70`, `[]`} {
		for _, async := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/async=%v", bad, async), func(t *testing.T) {
				p := newSpendEnv(t, "memory")
				first := "child/result "
				if async {
					p.opts, first = []ChildOption{Async(), Deliver()}, "inbox/note "
				}
				p.parent = twoCalls
				p.limit = core.Usage{InputTokens: 94}
				p.offer("m1", "go")
				p.wakeOf(p.k)
				step, ck := p.research()
				if _, err := p.store.Offer(ctx, p.k, journal.InboxMsg{Kind: RowToolResult, DedupeKey: "bad", From: ReservedSenderPrefix + ck.ID, Target: step, Attempt: 1,
					Head: json.RawMessage(`{"child_usage":` + bad + `,"status":"error"}`), Payload: []byte(`{"error":"no route"}`)}); err != nil {
					t.Fatal(err)
				}
				p.wakeOf(p.k)
				p.wantReports(p.k)
				var texts []string
				for _, r := range p.read() {
					if r.Kind+"/"+r.Phase+" " == first && strings.Contains(string(r.Payload.Inline), "no route") {
						texts = append(texts, string(r.Payload.Inline))
					}
				}
				if ts := p.fold().Steps[step]; len(texts) != 1 || async && !ts.ChildAnswered {
					t.Fatalf("the answer is recorded as %q on %+v", texts, ts)
				} else if res, ok := ts.Settled(); !async && (!ok || res.Status != journal.ToolError) {
					t.Fatalf("the call reads %+v, want the subagent's error", res)
				}
				p.drive()
				p.wantReports(p.k, "inbox/note "+twoSteps)
				p.approve(p.k)
				p.drive()
				p.wantEnd(p.k, EndUsageLimit, 1) // 5 + 90 of 94
			})
		}
	}
}

// Such a number in the records (a damaged import) counts as none too: it
// buys the run nothing, and Delegated stays at 0.
func TestAReportThatIsNoNumberInTheRecords(t *testing.T) {
	for _, bad := range []string{`{"input":-500}`, `{"input":9223372036854775807}`} {
		t.Run(bad, func(t *testing.T) { badReportInTheRecords(t, bad) })
	}
}

func badReportInTheRecords(t *testing.T, bad string) {
	p := newSpendEnv(t, "sqlite")
	p.parent = twoCalls
	p.offer("m1", "go")
	p.drive()
	p.wantReports(p.k, "child/result "+twoSteps)
	q := p.moved(func(r *journal.Record) {
		r.Head = json.RawMessage(strings.Replace(string(r.Head), `"child_usage":`+twoSteps, `"child_usage":`+bad, 1))
	}, p.k)
	q.wantReports(p.k, "child/result "+bad)
	if u := q.usage(p.k); u.Delegated != (core.Usage{}) {
		t.Fatalf("delegated %+v, want nothing", u.Delegated)
	}
	q.limit = core.Usage{InputTokens: 4}
	q.approve(p.k)
	q.drive()
	q.wantEnd(p.k, EndUsageLimit, 1) // its own 5 of 4
}

// An answer kept without a notice (NoteChildUndelivered) carries the
// subagent's number as any other does.
func TestAnUndeliveredAnswerReports(t *testing.T) {
	p := newSpendEnv(t, "sqlite")
	p.opts, p.delivered = []ChildOption{Async(), Deliver()}, 1
	p.parent = func(n int) Response {
		if n%2 == 1 {
			return callsOf(toolResearch)
		}
		return Say("ok")
	}
	p.offer("m1", "go")
	p.drive()
	p.wantReports(p.k, "inbox/note "+twoSteps, "inbox/note "+twoSteps)
	var reasons []string
	for _, r := range p.read() {
		var h journal.NoteHead
		if r.Kind == journal.KindInbox && r.Phase == journal.PhaseNote && DecodeHead(r.Head, &h) == nil {
			reasons = append(reasons, h.Reason)
		}
	}
	if strings.Join(reasons, " ") != NoteChild+" "+NoteChildUndelivered {
		t.Fatalf("notes %q, want the second undelivered", reasons)
	}
	p.wantAll("with the subagents")
	keys, _ := p.subagents()
	for _, k := range keys {
		p.remove("deleted", p.store, k)
	}
	p.wantAll("without the subagents")
}

// A number that waits in the inbox counts for a subagent that is gone only
// from the subagent itself.
func TestAWaitingReportIsTheSubagentsOwn(t *testing.T) {
	p := newSpendEnv(t, "memory")
	p.offer("m1", "go")
	p.wakeOf(p.k)
	step, ck := p.research()
	if err := p.store.Delete(ctx, ck); err != nil { // as an older weft would: no report
		t.Fatal(err)
	}
	for _, c := range []struct {
		from string
		want int64
	}{{"nobody", 0}, {ReservedSenderPrefix + "nobody", 0}, {ReservedSenderPrefix + ck.ID, 70}} {
		if _, err := p.store.Offer(ctx, p.k, journal.InboxMsg{Kind: RowToolResult, DedupeKey: c.from, From: c.from, Target: step, Attempt: 1,
			Head: json.RawMessage(`{"child_usage":{"input":70}}`), Payload: []byte(`"x"`)}); err != nil {
			t.Fatal(err)
		}
		if got := p.usage(p.k).Delegated.InputTokens; got != c.want {
			t.Fatalf("with a row from %q: delegated %d, want %d", c.from, got, c.want)
		}
	}
}

// inboxCount counts the reads of the inboxes.
type inboxCount struct {
	journal.Store
	n int
}

func (s *inboxCount) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	s.n++
	return s.Store.Inbox(ctx, k, limit)
}

// A session delegated by code counts in Delegated while it can be read;
// erased or deleted it counts nothing, and nobody looks for a report.
func TestADelegatedSessionThatIsGone(t *testing.T) {
	for _, how := range []string{"erased", "deleted"} {
		t.Run(how, func(t *testing.T) {
			p := newSpendEnv(t, "sqlite")
			child, _, err := Delegator{Store: p.store, Keyring: originRing, Clock: p.clk}.Delegate(ctx, p.k, "job", "find", []string{testChildAgent}, false, "", nil)
			if err != nil {
				t.Fatal(err)
			}
			ck := journal.SessionKey{Namespace: p.k.Namespace, ID: child}
			p.wakeOf(ck) // its answer waits in the parent's inbox
			p.wantAll("while it is there")
			p.remove(how, p.store, ck)
			s := &inboxCount{Store: p.store}
			var u SessionUsage
			err = NewViews(s).View(ctx, p.k, func(v *View) (err error) {
				u, err = Delegator{Store: s}.UsageFrom(ctx, p.k, UsageOf(v))
				return err
			})
			if err != nil || u != (SessionUsage{}) || s.n != 0 {
				t.Fatalf("usage %+v %v after %d inbox reads, want nothing", u, err, s.n)
			}
		})
	}
}

// The largest report that counts, 2^40 tokens, does.
func TestTheLargestReportCounts(t *testing.T) {
	p := newSpendEnv(t, "memory")
	p.offer("m1", "go")
	p.wakeOf(p.k)
	step, ck := p.research()
	if _, err := p.store.Offer(ctx, p.k, journal.InboxMsg{Kind: RowToolResult, DedupeKey: "big", From: ReservedSenderPrefix + ck.ID, Target: step, Attempt: 1,
		Head: json.RawMessage(`{"child_usage":{"input":1099511627776}}`), Payload: []byte(`"x"`)}); err != nil {
		t.Fatal(err)
	}
	p.wakeOf(p.k)
	p.wantReports(p.k, `child/result {"input":1099511627776}`)
}

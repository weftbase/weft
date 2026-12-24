package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// What a subagent is given of its parent's limit (header ext.limit).

// subagents are the subagents the parent's calls name, in call order, each
// with the limit its header holds: "" for none, "not created" for no
// session.
func (p *spendEnv) subagents() (keys []journal.SessionKey, limits []string) {
	p.t.Helper()
	for _, r := range p.read() {
		if r.Kind != journal.KindChild || r.Phase != journal.PhaseIntent {
			continue
		}
		var h journal.ChildIntentHead
		if err := DecodeHead(r.Head, &h); err != nil {
			p.t.Fatal(err)
		}
		k := journal.SessionKey{Namespace: p.k.Namespace, ID: h.ChildSession}
		hdr, err := journal.ReadHeader(ctx, p.store, k)
		switch {
		case errors.Is(err, journal.ErrNotFound):
			limits = append(limits, "not created")
		case err != nil:
			p.t.Fatal(err)
		default:
			limits = append(limits, string(hdr.Ext[ExtLimit]))
		}
		keys = append(keys, k)
	}
	return keys, limits
}

func (p *spendEnv) wantLimits(want ...string) {
	p.t.Helper()
	if _, got := p.subagents(); strings.Join(got, " ") != strings.Join(want, " ") {
		p.t.Fatalf("the subagents' limits %q, want %q", got, want)
	}
}

// calls is a parent that calls n subagents in its first answer.
func calls(n int) func(int) Response {
	return func(ask int) Response {
		if ask > 1 {
			return Say("done")
		}
		var names []string
		for range n {
			names = append(names, toolResearch)
		}
		return callsOf(names...)
	}
}

// refusals are the texts of the calls that started no subagent, as their
// results or as the answers after their receipts.
func (p *spendEnv) refusals() []string {
	p.t.Helper()
	var out []string
	for _, r := range p.read() {
		var e struct {
			Error string `json:"error"`
		}
		if (r.Phase == journal.PhaseResult || r.Phase == journal.PhaseNote) && json.Unmarshal(r.Payload.Inline, &e) == nil && strings.HasPrefix(e.Error, "USAGE_LIMIT") {
			out = append(out, r.Kind+"/"+r.Phase+" "+e.Error)
		}
	}
	return out
}

// A subagent is given, per limited kind, what the run that calls it has
// left; its session alone is at reader level 5, so an older worker cannot
// take it.
func TestSubagentIsGivenTheRest(t *testing.T) {
	for _, b := range backends {
		for _, c := range []struct {
			limit core.Usage
			want  string
		}{
			{core.Usage{InputTokens: 100, OutputTokens: 20}, `{"input":95,"output":19}`},
			{core.Usage{OutputTokens: 2}, `{"output":1}`},
			{core.Usage{InputTokens: 100}, `{"input":95}`},
			{core.Usage{}, ""},
		} {
			t.Run(b+"/"+c.want, func(t *testing.T) {
				p := newSpendEnv(t, b)
				p.limit = c.limit
				p.offer("m1", "go")
				p.wakeOf(p.k)
				p.wantLimits(c.want)
				keys, _ := p.subagents()
				for _, k := range []journal.SessionKey{p.k, keys[0]} {
					capped := k == keys[0] && c.want != ""
					_, err := p.store.Claim(ctx, k, "old", ttl, journal.ReaderRange{Lo: 1, Hi: 4})
					if errors.Is(err, journal.ErrSessionTooNew) != capped || !capped && err != nil {
						t.Fatalf("a worker of level 4 on %s: %v, want refused %v", k.ID, err, capped)
					}
				}
				p.clk.Add(ttl + 1)
				p.drive()
				if s := p.foldOf(keys[0]); !s.Turn().Ended {
					t.Fatal("the subagent did not run")
				}
			})
		}
	}
}

// The subagent stops its parent's run at the smaller of what it was given
// and its own limit; a later run there has its own limit alone, and a
// later run of the parent gives the rest of its own.
func TestSubagentStopsAtTheSmallerLimit(t *testing.T) {
	for _, c := range []struct { // 2 a step, 3 given
		own   int64
		steps int
	}{{0, 2}, {1, 1}, {9, 2}} {
		p := newSpendEnv(t, "memory")
		p.limit, p.own = core.Usage{OutputTokens: 4}, core.Usage{OutputTokens: c.own}
		p.child = func(n int) Response {
			if n > 5 {
				return Say("nobody stopped it")
			}
			return callsOf(ToolLookup)
		}
		p.offer("m1", "go")
		p.wakeOf(p.k)
		_, ck := p.research()
		p.wakeOf(ck)
		p.wantEnd(ck, EndUsageLimit, c.steps)
	}
	for _, c := range []struct {
		own   int64
		steps int
	}{{0, 3}, {40, 1}, {100, 3}} { // 45 a step, 95 given
		p := newSpendEnv(t, "sqlite")
		p.limit, p.own = core.Usage{InputTokens: 100}, core.Usage{InputTokens: c.own}
		p.child = func(n int) Response {
			if n > 5 {
				return Say("nobody stopped it")
			}
			return callsOf(ToolLookup)
		}
		p.offer("m1", "go")
		p.wakeOf(p.k)
		_, ck := p.research()
		p.wakeOf(ck)
		p.wantEnd(ck, EndUsageLimit, c.steps)
		if c.own != 0 {
			continue
		}
		p.child = func(n int) Response {
			if n < 8 {
				return callsOf(ToolLookup)
			}
			return Say("more")
		}
		if _, _, err := (Inbox{Store: p.store}).Send(ctx, ck, user, "m2", core.User("more")); err != nil {
			t.Fatal(err)
		}
		p.wakeOf(ck)
		p.wantEnd(ck, "", 5)
		p.drive()
		p.wantEnd(p.k, EndUsageLimit, 1)
		p.parent = func(n int) Response { return calls(1)(n - 1) }
		p.offer("m2", "again")
		p.wakeOf(p.k)
		p.wantLimits(`{"input":95}`, `{"input":95}`)
	}
}

// Eight subagents in one answer, two at a time: each is given what is left
// when it starts, and once nothing is left none starts.
func TestEightSubagentsShareTheLimit(t *testing.T) {
	for _, async := range []bool{false, true} {
		t.Run(fmt.Sprintf("async=%v", async), func(t *testing.T) {
			p := newSpendEnv(t, "sqlite")
			p.opts = []ChildOption{MaxSubagents(2)}
			if async {
				p.opts = append(p.opts, Async())
			}
			p.limit = core.Usage{InputTokens: 300}
			p.parent = calls(8)
			p.offer("m1", "go")
			p.wakeOf(p.k)
			spent := parentStep.InputTokens
			for i := 0; ; i++ { // one subagent runs and reports at a time
				keys, limits := p.subagents()
				if i == len(keys) || limits[i] == "not created" {
					break
				}
				running := 0
				for _, l := range limits[i:] {
					if l != "not created" {
						running++
					}
				}
				if running > 2 {
					t.Fatalf("%d subagents at once: %q", running, limits)
				}
				if got := p.usage(p.k); got.Delegated.InputTokens+parentStep.InputTokens != spent {
					t.Fatalf("spent %+v, want %d", got, spent)
				}
				p.wakeOf(keys[i])
				spent += p.usage(p.k).Delegated.InputTokens + parentStep.InputTokens - spent
				p.wakeOf(p.k)
			}
			rest := []int{205, 115, 25}
			if async {
				rest = []int{200, 110, 20} // the parent's second step
			}
			p.wantLimits(`{"input":295}`, `{"input":295}`, fmt.Sprintf(`{"input":%d}`, rest[0]), fmt.Sprintf(`{"input":%d}`, rest[1]), fmt.Sprintf(`{"input":%d}`, rest[2]),
				"not created", "not created", "not created") // the fourth spends 90 and the fifth 45 beside each other
			// The bound: the limit, one more rest for the second subagent at
			// a time, and one step each.
			if spent > 300+295+2*childStep.InputTokens {
				t.Fatalf("spent %d", spent)
			}
			kind := "child/result "
			if async {
				kind = "inbox/note "
			}
			got := p.refusals()
			for _, g := range got {
				if !strings.HasPrefix(g, kind+`USAGE_LIMIT: subagent "research" was not started: nothing is left of the token limit of this run (input `) {
					t.Fatalf("refused with %q", g)
				}
			}
			if len(got) != 3 {
				t.Fatalf("refusals %q, want three", got)
			}
		})
	}
}

// At the limit exactly, and past it, nothing is left: no subagent starts,
// and none is given a limit of 0, which would mean no limit.
func TestNothingLeftStartsNoSubagent(t *testing.T) {
	for _, b := range backends {
		for _, async := range []bool{false, true} {
			for _, c := range []struct {
				limit core.Usage
				text  string
			}{
				{core.Usage{InputTokens: 5}, "input 5/5"},
				{core.Usage{InputTokens: 4, OutputTokens: 9}, "input 5/4, output 1/9"},
				{core.Usage{InputTokens: 9, OutputTokens: 1}, "input 5/9, output 1/1"},
				{core.Usage{OutputTokens: 1}, "output 1/1"},
			} {
				t.Run(fmt.Sprintf("%s/async=%v/%s", b, async, c.text), func(t *testing.T) {
					p := newSpendEnv(t, b)
					if async {
						p.opts = []ChildOption{Async()}
					}
					p.limit = c.limit
					p.offer("m1", "go")
					p.drive()
					p.wantLimits("not created")
					want := `child/result USAGE_LIMIT: subagent "research" was not started: nothing is left of the token limit of this run (` + c.text + `)`
					if got := p.refusals(); len(got) != 1 || got[0] != want {
						t.Fatalf("refused %q, want %q", got, want)
					}
					step, _ := p.research()
					s := p.fold()
					if res, ok := s.Steps[step].Settled(); !ok || res.Status != journal.ToolError {
						t.Fatalf("result %+v, want an error", res)
					}
				})
			}
		}
	}
}

// A repeat after a crash finds the subagent with the limit it was given,
// whatever is left by then, offers it its one task and starts no second.
func TestARepeatKeepsTheSubagentsLimit(t *testing.T) {
	for _, b := range backends {
		for _, max := range []int{0, 1} {
			for _, later := range []int64{5, 50, 1000, 0} { // the limit after the restart
				t.Run(fmt.Sprintf("%s/max=%d/later=%d", b, max, later), func(t *testing.T) {
					p := newSpendEnv(t, b)
					p.opts = []ChildOption{MaxSubagents(max)}
					p.limit = core.Usage{InputTokens: 100}
					p.offer("m1", "go")
					w := p.workerFor(p.k)
					w.Store = &inputLostStore{Store: p.store}
					if err := w.Wake(ctx, p.k); err == nil {
						t.Fatal("the wake that lost the task succeeded")
					}
					p.wantLimits(`{"input":95}`)
					keys, _ := p.subagents()
					if rows, err := p.store.Inbox(ctx, keys[0], 0); err != nil || len(rows) != 0 {
						t.Fatalf("the subagent has %d rows %v, want its task lost", len(rows), err)
					}
					p.clk.Add(ttl + 1)
					p.limit.InputTokens = later
					for range 2 {
						p.wakeOf(p.k)
					}
					p.wantLimits(`{"input":95}`)
					if rows, err := p.store.Inbox(ctx, keys[0], 0); err != nil || len(rows) != 1 {
						t.Fatalf("the subagent has %d rows %v, want its one task", len(rows), err)
					}
					if n := len(p.sessionsOf()); n != 2 {
						t.Fatalf("%d sessions, want the parent and one subagent", n)
					}
				})
			}
		}
	}
}

// die wakes subagent k until its run has ended, and kills the wake before it
// reports.
func (p *spendEnv) die(k journal.SessionKey) {
	p.t.Helper()
	w := p.workerFor(k)
	w.Hook = func(bd Boundary) bool {
		s := p.foldOf(k)
		return bd.Kind == BAppendAfter && s.Turn() != nil && s.Turn().Ended
	}
	if err := w.Wake(ctx, k); !errors.Is(err, ErrKilled) {
		p.t.Fatalf("subagent wake = %v, want killed after its end", err)
	}
}

// each runs f on each backend with a sync and with a background subagent.
func eachSpend(t *testing.T, f func(t *testing.T, p *spendEnv, async bool)) {
	for _, b := range backends {
		for _, async := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/async=%v", b, async), func(t *testing.T) {
				p := newSpendEnv(t, b)
				p.opts = []ChildOption{MaxSubagents(1)}
				if async {
					p.opts = append(p.opts, Async())
				}
				p.limit = core.Usage{InputTokens: 200}
				f(t, p, async)
			})
		}
	}
}

func input(n int64) string { return fmt.Sprintf(`{"input":%d}`, n) }

// A subagent whose run ended holds no slot, also when no worker reports it
// (its agent was removed): the next one starts, and is given what it left.
// Once it is reported, the report alone counts.
func TestAnEndedSubagentCountsBeforeItsReport(t *testing.T) {
	eachSpend(t, func(t *testing.T, p *spendEnv, async bool) {
		p.parent = calls(3)
		p.offer("m1", "go")
		p.wakeOf(p.k)
		keys, _ := p.subagents()
		p.wantLimits(input(195), "not created", "not created")
		p.die(keys[0])
		p.wakeOf(p.k)
		left := int64(105)
		if async {
			left = 100 // the parent's second step
		}
		p.wantReports(p.k)
		p.wantLimits(input(195), input(left), "not created")
		p.clk.Add(ttl + 1)
		p.wakeOf(keys[0]) // it is still due, and reports
		p.wakeOf(p.k)
		if n := len(p.reports(p.k)); n != 1 {
			t.Fatalf("%d reports, want the first subagent's", n)
		}
		p.wantLimits(input(195), input(left), "not created") // the second runs
		p.die(keys[1])
		p.wakeOf(p.k)
		p.wantLimits(input(195), input(left), input(left-90))
	})
}

// With no bound on the subagents at once, the next one is given what an
// ended subagent left all the same; with nothing left it does not start.
func TestAnEndedSubagentCountsWithoutMaxSubagents(t *testing.T) {
	for limit, want := range map[int64]string{200: input(100), 100: "not created"} {
		p := newSpendEnv(t, "memory")
		p.limit = core.Usage{InputTokens: limit}
		p.opts = []ChildOption{Async()}
		p.parent = func(n int) Response {
			if n < 3 {
				return callsOf(toolResearch)
			}
			return Say("done")
		}
		p.offer("m1", "go")
		w := p.workerFor(p.k)
		w.Hook = func(bd Boundary) bool { // the parent stops between its two steps
			keys, limits := p.subagents()
			return bd.Kind == BModelBefore && len(keys) == 1 && limits[0] != "not created"
		}
		if err := w.Wake(ctx, p.k); !errors.Is(err, ErrKilled) {
			t.Fatalf("parent wake = %v, want killed", err)
		}
		keys, _ := p.subagents()
		p.die(keys[0])
		p.clk.Add(ttl + 1)
		p.wakeOf(p.k)
		p.wantLimits(input(limit-5), want)
	}
}

// A subagent whose creator died before its task was offered never runs once
// its call is over: it holds no slot and spent nothing.
func TestASubagentWithoutItsTaskHoldsNoSlot(t *testing.T) {
	for _, how := range []string{"timeout", "cancel"} {
		t.Run(how, func(t *testing.T) {
			eachSpend(t, func(t *testing.T, p *spendEnv, _ bool) {
				p.timeout = time.Minute
				p.parent = func(n int) Response { return calls(1)(2 - n%2) }
				p.offer("m1", "go")
				w := p.workerFor(p.k)
				w.Store = &inputLostStore{Store: p.store}
				if err := w.Wake(ctx, p.k); err == nil {
					t.Fatal("the wake that lost the task succeeded")
				}
				p.wantLimits(input(195))
				p.clk.Add(ttl + 1)
				if how == "timeout" {
					p.clk.Add(time.Minute)
				} else if _, err := (Inbox{Store: p.store}).Cancel(ctx, p.k, user, "c1", turnOf("m1")); err != nil {
					t.Fatal(err)
				}
				p.wakeOf(p.k)
				keys, _ := p.subagents()
				if rows, err := p.store.Inbox(ctx, keys[0], 0); err != nil || slices.ContainsFunc(rows, func(r journal.InboxRow) bool { return r.Kind == RowMessage }) {
					t.Fatalf("the subagent's inbox %+v %v, want no task", rows, err)
				}
				p.asks[p.k.ID] = 2
				p.offer("m2", "again")
				p.wakeOf(p.k)
				if n := len(p.fold().Turns); n != 2 {
					t.Fatalf("%d runs, want the second message's too", n)
				}
				p.wantLimits(input(195), input(195))
			})
		})
	}
}

// damagedStore cannot read the records of session bad.
type damagedStore struct {
	wakeStore
	bad *journal.SessionKey
}

func (s damagedStore) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	if k == *s.bad {
		return nil, journal.ErrCorrupt
	}
	return s.wakeStore.Read(ctx, k, after, limit)
}

// A subagent that cannot be read holds no slot, and what it spent is not
// counted.
func TestADamagedSubagentHoldsNoSlot(t *testing.T) {
	eachSpend(t, func(t *testing.T, p *spendEnv, async bool) {
		var bad journal.SessionKey
		p.store = NewViews(damagedStore{p.raw, &bad})
		p.parent = calls(2)
		p.offer("m1", "go")
		p.wakeOf(p.k)
		p.wantLimits(input(195), "not created")
		_, ck := p.research()
		p.die(ck)
		bad = ck
		p.store = NewViews(damagedStore{p.raw, &bad})
		p.wakeOf(p.k)
		left := int64(195)
		if async {
			left = 190 // the parent's second step
		}
		p.wantLimits(input(195), input(left))
	})
}

// The subagent of a fork's origin holds no slot of the fork, and what it
// spends there is not the fork's.
func TestACopiedSubagentHoldsNoSlot(t *testing.T) {
	eachSpend(t, func(t *testing.T, p *spendEnv, async bool) {
		p.offer("m1", "go")
		p.wakeOf(p.k)
		_, ck := p.research()
		fk := p.fork(p.stat().HeadSeq, "f1") // the origin's subagent waits to run
		left := int64(190)                   // the copied step and the fork's own
		if async {                           // the copied run is over
			left = 195
			if _, _, err := (Inbox{Store: p.store}).Send(ctx, fk, user, "m2", core.User("again")); err != nil {
				t.Fatal(err)
			}
		}
		p.wakeOf(fk) // it calls a subagent of its own
		_, own := p.researchOf(fk)
		if own == ck {
			t.Fatal("the fork made no call of its own")
		}
		if h := p.headerOf(own); string(h.Ext[ExtLimit]) != input(left) {
			t.Fatalf("the fork's subagent has %s, want %s", h.Ext, input(left))
		}
	})
}

// A background subagent created while a later run is the last one is given
// what the run that called it has left.
func TestALateSubagentIsGivenItsOwnRunsRest(t *testing.T) {
	p := newSpendEnv(t, "sqlite")
	p.opts = []ChildOption{MaxSubagents(1), Async()}
	p.limit = core.Usage{InputTokens: 200}
	p.parent = calls(2)
	p.offer("m1", "go")
	p.wakeOf(p.k)
	p.offer("m2", "and now?")
	p.wakeOf(p.k)
	if n := len(p.fold().Turns); n != 2 {
		t.Fatalf("%d runs, want two", n)
	}
	p.wantLimits(input(195), "not created")
	keys, _ := p.subagents()
	p.wakeOf(keys[0])
	p.wakeOf(p.k)
	p.wantLimits(input(195), input(100))
}

// A fork of a subagent has no such limit, and a session delegated by code
// is given none.
func TestWhoIsGivenNoLimit(t *testing.T) {
	p := newSpendEnv(t, "sqlite")
	p.limit = core.Usage{InputTokens: 50} // 45 given: one step, and the second ends it
	p.child = func(n int) Response {
		if n < 4 {
			return callsOf(ToolLookup, toolConfirm)
		}
		return Say("found")
	}
	p.offer("m1", "go")
	p.wakeOf(p.k)
	_, ck := p.research()
	p.wakeOf(ck)
	st, err := p.store.Stat(ctx, ck)
	if err != nil {
		t.Fatal(err)
	}
	fh, err := Fork(ctx, p.store, ck, st.HeadSeq, ForkSpec{ID: "cf", KeyRef: "key2", Salt: forkSalt, Keyring: originRing, Clock: p.clk})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := fh.Ext[ExtLimit]; ok {
		t.Fatalf("the fork's ext %s", fh.Ext)
	}
	fk := journal.SessionKey{Namespace: fh.Namespace, ID: fh.ID}
	for i := range 3 {
		s := p.foldOf(fk)
		for _, id := range s.Pending() {
			if ts := s.Steps[id]; ts.Open() {
				if _, err := (Inbox{Store: p.store}).Decide(ctx, fk, user, fmt.Sprintf("%d", i), DecisionFor(ts.Wait, OutcomeApprove), SigningKey{}); err != nil {
					t.Fatal(err)
				}
			}
		}
		p.wakeOf(fk)
	}
	if s := p.foldOf(fk); len(s.Turn().Models) < 3 {
		t.Fatalf("the fork stopped after %d steps", len(s.Turn().Models))
	}
	child, _, err := Delegator{Store: p.store, Keyring: originRing, Clock: p.clk}.Delegate(ctx, p.k, "job", "find", []string{testChildAgent}, false, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	h, err := journal.ReadHeader(ctx, p.store, journal.SessionKey{Namespace: p.k.Namespace, ID: child})
	if _, ok := h.Ext[ExtLimit]; ok || err != nil {
		t.Fatalf("the delegated session's ext %s, %v", h.Ext, err)
	}
}

// A limit this build does not understand is damage, never no limit.
func TestADamagedHeaderLimit(t *testing.T) {
	for i, raw := range []string{`{}`, `null`, `[]`, `7`, `{"input":0}`, `{"input":-1}`, `{"input":"5"}`, `{"input":null}`, `{"input":5,"total":9}`} {
		t.Run(raw, func(t *testing.T) {
			e := newEnvOn(t, "memory")
			h := e.headerOf(e.k)
			h.ID, h.Gen, h.KeyRef = fmt.Sprintf("d%d", i), "", "key1"
			h.Ext[ExtLimit] = json.RawMessage(raw)
			x, err := journal.Copy(h, LimitProto, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := e.store.Import(ctx, x); err != nil {
				t.Fatal(err)
			}
			k := journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
			if _, _, err := (Inbox{Store: e.store}).Send(ctx, k, user, "m", core.User("go")); err != nil {
				t.Fatal(err)
			}
			for range 2 { // the refused wake gives its lease up
				w := e.worker(nil, nil)
				if err := w.Wake(ctx, k); !errors.Is(err, ErrDamaged) {
					t.Fatalf("wake: %v, want ErrDamaged", err)
				}
				e.clk.Add(time.Millisecond)
			}
		})
	}
}

// A subagent in a test run carries the marks and the limit.
func TestASubagentInATestRunIsGivenTheRest(t *testing.T) {
	p := newSpendEnv(t, "memory")
	marks, err := EvalMarks{Run: "r", Suite: "s", Case: "c", Trial: "1", Replay: "0"}.Ext()
	if err != nil {
		t.Fatal(err)
	}
	h := p.headerOf(p.k)
	h.Gen = ""
	h.Ext[ExtEval] = marks
	if err := p.store.Delete(ctx, p.k); err != nil {
		t.Fatal(err)
	}
	x, err := journal.Copy(h, EvalProto, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.store.Import(ctx, x); err != nil {
		t.Fatal(err)
	}
	p.limit = core.Usage{OutputTokens: 2}
	p.offer("m1", "go")
	p.wakeOf(p.k)
	p.wantLimits(`{"output":1}`)
	_, ck := p.research()
	st, err := p.store.Stat(ctx, ck)
	if err != nil || st.MinReader != LimitProto || string(p.headerOf(ck).Ext[ExtEval]) != string(marks) {
		t.Fatalf("subagent %+v %v, ext %s", st, err, p.headerOf(ck).Ext)
	}
}

// The slot of a call that timed out is held until its subagent reports, and
// is free then.
func TestATimedOutSubagentFreesItsSlot(t *testing.T) {
	p := newSpendEnv(t, "memory")
	p.opts, p.timeout = []ChildOption{MaxSubagents(1)}, time.Minute
	p.limit = core.Usage{InputTokens: 500}
	p.parent = func(n int) Response {
		if n%2 == 1 {
			return callsOf(toolResearch)
		}
		return Say("ok")
	}
	p.offer("m1", "go")
	p.wakeOf(p.k)
	p.clk.Add(time.Minute)
	p.wakeOf(p.k)
	p.offer("m2", "again")
	p.wakeOf(p.k)
	p.wantLimits(`{"input":495}`, "not created")
	keys, _ := p.subagents()
	p.wakeOf(keys[0]) // canceled at the expiry
	p.wakeOf(p.k)
	p.wantLimits(`{"input":495}`, `{"input":495}`)
}

// goneAfterStat deletes session ck right after the first Stat that finds
// it.
type goneAfterStat struct {
	journal.Store
	ck   journal.SessionKey
	done bool
}

func (s *goneAfterStat) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	st, err := s.Store.Stat(ctx, k)
	if k == s.ck && !s.done && err == nil {
		s.done = true
		if _, err := Delete(ctx, s.Store, k); err != nil {
			return st, err
		}
	}
	return st, err
}

// A subagent that is deleted while a repeat after a crash finds it is created
// again with a limit, the least one when nothing is left.
func TestASubagentDeletedBeforeTheRepeatHasALimit(t *testing.T) {
	for later, want := range map[int64]int64{100: 95, 5: 1} {
		for _, b := range backends {
			for _, opts := range [][]ChildOption{nil, {Async()}, {MaxSubagents(1)}} {
				t.Run(fmt.Sprintf("%s/later=%d/opts=%d", b, later, len(opts)), func(t *testing.T) {
					p := newSpendEnv(t, b)
					p.opts = opts
					p.limit = core.Usage{InputTokens: 100}
					p.offer("m1", "go")
					w := p.workerFor(p.k)
					w.Store = &inputLostStore{Store: p.store}
					if err := w.Wake(ctx, p.k); err == nil {
						t.Fatal("the wake that lost the task succeeded")
					}
					p.clk.Add(ttl + 1)
					p.limit.InputTokens = later
					_, ck := p.research()
					w = p.workerFor(p.k)
					gone := &goneAfterStat{Store: p.store, ck: ck}
					w.Store = gone
					if err := w.Wake(ctx, p.k); err != nil || !gone.done {
						t.Fatalf("wake: %v, subagent deleted %v", err, gone.done)
					}
					p.wantLimits(input(want))
				})
			}
		}
	}
}

// What a person's later run in an ended subagent spends is not the run's that
// called it.
func TestALaterRunInASubagentIsNotCounted(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := newSpendEnv(t, b)
			p.opts, p.timeout = []ChildOption{MaxSubagents(1)}, time.Minute
			p.limit = core.Usage{InputTokens: 300}
			p.parent = func(n int) Response {
				if n <= 2 {
					return callsOf(toolResearch)
				}
				return Say("ok")
			}
			p.offer("m1", "go")
			p.wakeOf(p.k)
			_, ck := p.research()
			p.die(ck)
			p.clk.Add(time.Minute + ttl)
			p.child = func(int) Response { return callsOf(toolConfirm) }
			if _, _, err := (Inbox{Store: p.store}).Send(ctx, ck, user, "more", core.User("more")); err != nil {
				t.Fatal(err)
			}
			w := p.workerFor(ck)
			w.Hook = func(bd Boundary) bool {
				s := p.foldOf(ck)
				return bd.Kind == BAppendAfter && len(s.Turns) == 2 && len(s.Turns[1].Models) == 1
			}
			if err := w.Wake(ctx, ck); !errors.Is(err, ErrKilled) {
				t.Fatalf("subagent wake = %v, want killed in its later run", err)
			}
			p.wantReports(p.k)
			p.wakeOf(p.k)
			p.wantLimits(input(295), input(200)) // 5 + 5 + 90 of 300
		})
	}
}

// A background call that was canceled before its receipt reads `unknown`:
// its subagent holds a slot while it may still run, and none when it never
// got its task.
func TestTheSlotOfAnUnknownBackgroundCall(t *testing.T) {
	for _, b := range backends {
		for _, lost := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/lost=%v", b, lost), func(t *testing.T) {
				p := newSpendEnv(t, b)
				p.opts = []ChildOption{MaxSubagents(1), Async()}
				p.limit = core.Usage{InputTokens: 300}
				p.offer("m1", "go")
				w := p.workerFor(p.k)
				if lost {
					w.Store = &inputLostStore{Store: p.store}
				} else {
					w.Hook = func(bd Boundary) bool { return bd.Kind == BChildAfter }
				}
				if err := w.Wake(ctx, p.k); err == nil {
					t.Fatal("the wake that dies succeeded")
				}
				p.clk.Add(ttl + 1)
				if _, err := (Inbox{Store: p.store}).Cancel(ctx, p.k, user, "c1", turnOf("m1")); err != nil {
					t.Fatal(err)
				}
				p.wakeOf(p.k)
				step, ck := p.research()
				if res, ok := p.fold().Steps[step].Settled(); !ok || res.Status != journal.ToolUnknown {
					t.Fatalf("the call reads %+v, want unknown", res)
				}
				p.asks[p.k.ID] = 0
				p.offer("m2", "again")
				p.wakeOf(p.k)
				if lost {
					p.wantLimits(input(295), input(295))
					return
				}
				p.wantLimits(input(295), "not created")
				p.wakeOf(ck) // canceled
				p.wakeOf(p.k)
				p.wantLimits(input(295), input(290)) // after the parent's second step
			})
		}
	}
}

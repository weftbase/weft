package engine_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
)

// A never-started latest attempt is dispatched
// again whatever its class only if no earlier attempt of the call may have
// started. An earlier attempt with a started mark sends the call to its
// class rules (re-run while
// MaxAutoRetries lasts, Reconcile, or unknown), and its `canceled`
// "never started" payload is never written for a call that ran.

// twoCharges asks for two Keyed charge calls, then answers.
func twoCharges(pos, _ int) Response {
	if pos > 0 {
		return Say("done")
	}
	return CallTools(
		Call{ID: "c1", Name: ToolCharge, Args: json.RawMessage(`{"amount":1}`)},
		Call{ID: "c2", Name: ToolCharge, Args: json.RawMessage(`{"amount":2}`)},
	)
}

func chargeWorker(e *env, hook func(Boundary) bool) Worker {
	tool := e.world.KeyedTool(ToolCharge)
	tool.Sequential, tool.Timeout = true, 10*time.Minute
	w := e.worker([]Tool{tool}, hook)
	w.Model = ScriptedModel{World: e.world, Script: twoCharges}
	return w
}

// killAfterFirstAppend kills a wake after its first append: on recovery
// the re-run intents' append, before their (gated) started mark.
func killAfterFirstAppend() func(Boundary) bool {
	n := 0
	return func(b Boundary) bool {
		if b.Kind == BAppendAfter {
			n++
			return n == 1
		}
		return false
	}
}

// c1's attempt 1 ran (mark, no result); each later attempt is killed
// before its mark, until the automatic re-runs are spent. c1 ran, so it
// ends `unknown` by its class, never `canceled` as "never started"; c2
// never started under any attempt and ends `canceled`.
func TestStartedEarlierAttemptKeyed(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			e.offer("msg1", "charge twice")
			killed(t, e, chargeWorker(e, killOn(BToolAfter, "c1")))
			for range MaxAutoRetries {
				killed(t, e, chargeWorker(e, killAfterFirstAppend()))
			}
			s := e.fold()
			for id, ts := range s.Steps {
				if n := len(ts.Intents); n != MaxAutoRetries+1 || ts.Current().Started {
					t.Fatalf("%s: %d intents, latest started %v; want %d, unmarked", id, n, ts.Current().Started, MaxAutoRetries+1)
				}
			}
			e.wake(chargeWorker(e, nil))
			led := e.world.Snapshot()
			got := map[string]string{}
			for id, ts := range e.fold().Steps {
				res, _ := ts.Settled()
				got[callOf(id)] = string(res.Status) + " ran=" + strconv.Itoa(len(led.KeyedCalls[id]))
				// The payload counts c2's attempts, each never started.
				if want := `{"error":"not started: dispatched ` + strconv.Itoa(MaxAutoRetries+1) + ` times and it never started"}`; callOf(id) == "c2" && string(res.Payload) != want {
					t.Errorf("c2 payload %s, want %s", res.Payload, want)
				}
				if callOf(id) == "c1" && strings.Contains(string(res.Payload), "never started") {
					t.Errorf("c1 ran once but its payload says it never started: %s", res.Payload)
				}
			}
			want := map[string]string{"c1": "unknown ran=1", "c2": "canceled ran=0"}
			if len(got) != 2 || got["c1"] != want["c1"] || got["c2"] != want["c2"] {
				t.Fatalf("outcome %v, want %v\njournal %v", got, want, shape(e.read()))
			}
		})
	}
}

// intentM is an intent with a frozen deadline of ttlMs and no started
// mark (started adds one).
func (b *jb) intentM(model, call, name, class string, attempt uint32, ttlMs int64) *jb {
	step, err := journal.ToolStepID(model, call, 1)
	if err != nil {
		panic(err)
	}
	p, err := json.Marshal(IntentPayload{Model: model, Call: call, Name: name})
	if err != nil {
		panic(err)
	}
	return b.add(journal.KindTool, journal.PhaseIntent, step, attempt, journal.FlagCritical,
		journal.ToolIntentHead{Key: "k1:" + step, KeyScheme: "k1", Class: class, TTLMs: ttlMs,
			Holder: "a" + strconv.Itoa(int(attempt)) + "-" + step}, string(p))
}

// started marks attempt of step started.
func (b *jb) started(step string, attempt uint32) *jb {
	return b.add(journal.KindStarted, "", "", 0, 0, journal.StartedHead{Calls: []journal.StepAttempt{{Step: step, Attempt: attempt}}}, `{}`)
}

// The planner's side of the rule, one call per case (m1.c1).
func TestPlanEarlierAttemptStarted(t *testing.T) {
	one := CallTools(Call{ID: "c1", Name: "tool"})
	base := func() *jb { return (&jb{}).turn().model("m1", one) }
	const hour = int64(time.Hour / time.Millisecond)
	cases := []struct {
		name    string
		b       *jb
		inbox   []journal.InboxRow
		now     time.Time
		kind    string // the single action's kind
		status  string // its status, for record_result
		attempt uint32 // the new attempt, for append_intents
	}{
		{name: "never: every attempt unstarted is dispatched again",
			b:    base().intentM("m1", "c1", "tool", journal.ClassNever, 1, hour).intentM("m1", "c1", "tool", journal.ClassNever, 2, hour),
			kind: "append_intents", attempt: 3},
		{name: "never: an earlier attempt with a mark ends unknown",
			b: base().intentM("m1", "c1", "tool", journal.ClassNever, 1, hour).started("m1.c1", 1).
				intentM("m1", "c1", "tool", journal.ClassNever, 2, hour),
			kind: "record_result", status: journal.ToolUnknown},
		{name: "keyed: an earlier attempt with a mark re-runs by its class past the frozen deadline",
			b: base().intentM("m1", "c1", "tool", journal.ClassKeyed, 1, 1000).started("m1.c1", 1).
				intentM("m1", "c1", "tool", journal.ClassKeyed, 2, 1000),
			now: pt0.Add(time.Minute), kind: "append_intents", attempt: 3},
		{name: "keyed: every attempt unstarted past the frozen deadline is canceled",
			b: base().intentM("m1", "c1", "tool", journal.ClassKeyed, 1, 1000).
				intentM("m1", "c1", "tool", journal.ClassKeyed, 2, 1000),
			now: pt0.Add(time.Minute), kind: "record_result", status: journal.ToolCanceled},
		{name: "keyed: re-runs spent after an earlier attempt with a mark end unknown",
			b: base().intentM("m1", "c1", "tool", journal.ClassKeyed, 1, hour).started("m1.c1", 1).
				intentM("m1", "c1", "tool", journal.ClassKeyed, 2, hour).intentM("m1", "c1", "tool", journal.ClassKeyed, 3, hour).
				intentM("m1", "c1", "tool", journal.ClassKeyed, 4, hour),
			kind: "record_result", status: journal.ToolUnknown},
		{name: "cancel: an earlier attempt with a mark ends unknown",
			b: base().intentM("m1", "c1", "tool", journal.ClassKeyed, 1, hour).started("m1.c1", 1).
				intentM("m1", "c1", "tool", journal.ClassKeyed, 2, hour),
			inbox: []journal.InboxRow{row(9, RowCancel, "t1")}, kind: "cancel", status: journal.ToolUnknown},
		{name: "cancel: every attempt unstarted is canceled",
			b: base().intentM("m1", "c1", "tool", journal.ClassKeyed, 1, hour).
				intentM("m1", "c1", "tool", journal.ClassKeyed, 2, hour),
			inbox: []journal.InboxRow{row(9, RowCancel, "t1")}, kind: "cancel", status: journal.ToolCanceled},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			now := c.now
			if now.IsZero() {
				now = pt0
			}
			acts, err := Plan(c.b.fold(t), Exec{Stamp: journal.Stamp{LoopProto: LoopProto}}, c.inbox, now)
			if err != nil {
				t.Fatal(err)
			}
			if len(acts) != 1 || acts[0].Kind.String() != c.kind {
				t.Fatalf("actions %v, want [%s]", kinds(acts), c.kind)
			}
			a := acts[0]
			switch c.kind {
			case "record_result":
				if a.Status != c.status {
					t.Fatalf("status %s (%s), want %s", a.Status, a.Payload, c.status)
				}
			case "cancel":
				if len(a.Settle) != 1 || a.Settle[0].Status != c.status {
					t.Fatalf("settle %+v, want one %s", a.Settle, c.status)
				}
			case "append_intents":
				if len(a.Intents) != 1 || a.Intents[0].Attempt != c.attempt {
					t.Fatalf("intents %+v, want attempt %d", a.Intents, c.attempt)
				}
			}
		})
	}
}

// A keyed call's attempt 1 charged and died before its result. The
// recovering wake writes attempt 2's intent, and that append takes the
// whole deadline: attempt 2 is not dispatched, and the call ends
// `unknown`, never "was not started".
func TestLateRerunOfAStartedCallIsUnknown(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			e.offer("msg1", "charge")
			worker := func(hook func(Boundary) bool) Worker {
				tool := e.world.KeyedTool(ToolCharge)
				tool.Timeout = time.Second
				w := e.worker([]Tool{tool}, hook)
				w.Model = ScriptedModel{World: e.world, Script: func(pos, _ int) Response {
					if pos > 0 {
						return Say("done")
					}
					return CallTools(Call{ID: "c1", Name: ToolCharge, Args: json.RawMessage(`{"amount":1}`)})
				}}
				return w
			}
			killed(t, e, worker(killOn(BToolAfter, "c1")))
			e.wake(worker(func(b Boundary) bool {
				if b.Kind == BToolBefore {
					e.clk.Add(2 * time.Second)
				}
				return false
			}))
			for id, ts := range e.fold().Steps {
				if n := len(e.world.Snapshot().KeyedCalls[id]); n != 1 {
					t.Fatalf("the handler ran %d times, want once: attempt 1's", n)
				}
				if res, _ := ts.Settled(); res.Status != journal.ToolUnknown || !strings.Contains(string(res.Payload), UnknownText) {
					t.Errorf("%s = %s %s, want unknown: attempt 1 ran", callOf(id), res.Status, res.Payload)
				}
			}
		})
	}
}

// A cancel that meets a re-run not dispatched yet settles it by what the
// attempts before it did: `unknown` when one may have started,
// `canceled` when none did or the call is Safe.
func TestPlanCancelOfAFreshRerun(t *testing.T) {
	const hour = int64(time.Hour / time.Millisecond)
	for _, tc := range []struct {
		name, class string
		started     bool
		want        string
	}{
		{"started before", journal.ClassKeyed, true, journal.ToolUnknown},
		{"never started", journal.ClassKeyed, false, journal.ToolCanceled},
		{"safe, started before", journal.ClassSafe, true, journal.ToolCanceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := (&jb{}).turn().model("m1", CallTools(Call{ID: "c1", Name: "tool"})).
				intentM("m1", "c1", "tool", tc.class, 1, hour)
			if tc.started {
				b.started("m1.c1", 1)
			}
			b.intentM("m1", "c1", "tool", tc.class, 2, hour)
			acts, err := Plan(b.fold(t), Exec{Stamp: journal.Stamp{LoopProto: LoopProto}, Local: map[string]Local{"m1.c1": {Attempt: 2, Phase: LocalFresh}}},
				[]journal.InboxRow{row(9, RowCancel, "t1")}, pt0)
			if err != nil {
				t.Fatal(err)
			}
			if a := acts[0].Settle[0]; a.Status != tc.want {
				t.Errorf("settled %s %s, want %s", a.Status, a.Payload, tc.want)
			}
		})
	}
}

// A fork taken while intents wait for their started mark (a kill between
// the intents' append and the first mark) pins each copied call
// `unknown`: the call is the origin's to finish, and a fork's copy gets
// no mark of its own. The fork never runs them; the origin
// runs each once, as calls that never started.
func TestStartedForkOfNeverStarted(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			e.offer("msg1", "send three emails")
			killed(t, e, emailWorker(e, true, 0, killOn(BAppendBefore, "c1")))
			fk := e.fork(uint64(len(e.read())), "f1")
			fs := e.foldOf(fk)
			for id, ts := range fs.Steps {
				if res, ok := ts.Settled(); !ok || res.Status != journal.ToolUnknown || ts.Current().Head.Origin == nil {
					t.Fatalf("fork %s: %+v %v, want a copied intent pinned unknown", id, res, ok)
				}
			}
			if err := forkWorker(emailWorker(e, true, 0, nil)).Wake(ctx, fk); err != nil {
				t.Fatal(err)
			}
			if n := e.ran(); n != 0 {
				t.Fatalf("the fork ran %d calls, want none", n)
			}
			fs = e.foldOf(fk)
			if tr := fs.Turn(); tr == nil || !tr.Ended {
				t.Fatalf("fork turn %+v, want ended", tr)
			}
			e.wake(emailWorker(e, true, 0, nil))
			wantOutcome(t, e, map[string]string{"c1": "ok ran=1", "c2": "ok ran=1", "c3": "ok ran=1"})
		})
	}
}

// A session exported and imported while its intents wait for their
// started mark recovers in the new store as in the old: the marks travel
// with the records, so a call that never
// started runs once and one that ran (a mark, no result) ends `unknown`.
// An import has no wake: the host wakes it.
func TestStartedExportImport(t *testing.T) {
	for _, b := range backends {
		for _, c := range []struct {
			kill string
			want map[string]string
		}{
			{BAppendBefore, map[string]string{"c1": "ok ran=1", "c2": "ok ran=1", "c3": "ok ran=1"}},
			{BToolAfter, map[string]string{"c1": "unknown ran=1", "c2": "ok ran=1", "c3": "ok ran=1"}},
		} {
			t.Run(b+"/"+c.kill, func(t *testing.T) {
				e := newEnvOn(t, b)
				e.offer("msg1", "send three emails")
				killed(t, e, emailWorker(e, true, 0, killOn(c.kill, "c1")))
				var buf bytes.Buffer
				if err := journal.Export(ctx, e.store, e.k, &buf); err != nil {
					t.Fatal(err)
				}
				x, err := journal.ReadExport(&buf)
				if err != nil {
					t.Fatal(err)
				}
				to := memstore.New(func() time.Time { return e.clk.Now() })
				if _, err := to.Import(ctx, x); err != nil {
					t.Fatal(err)
				}
				e.store = to
				e.wake(emailWorker(e, true, 0, nil))
				if got := emailOutcome(t, e); fmt.Sprint(got) != fmt.Sprint(c.want) {
					t.Fatalf("outcome %v, want %v", got, c.want)
				}
			})
		}
	}
}

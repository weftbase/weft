package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/evalhook"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/mcp"
	"github.com/weftbase/weft/prompt"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// The tests of the Worker on which no tool of the user's runs (evalhook).
// Each way a tool can start has its own; real counts what must stay at
// zero.

var (
	evalWorker = evalhook.Hooks.NewWorker.(func(evalhook.Answer, *thread.Storage, ...*thread.Definition) (*thread.Worker, error))
	evalRun    = evalhook.Hooks.Run.(func(*thread.Worker, context.Context, func(), ...thread.WorkerOption) error)
	evalAtRest = evalhook.Hooks.AtRest.(func(*thread.Worker, context.Context, *thread.Session) ([]thread.ToolApproval, error))
	evalMarks  = evalhook.Hooks.Marks.(func(evalhook.Marks) thread.StartOption)
	evalTools  = evalhook.Hooks.Describe.(func(*thread.Definition) ([]evalhook.Definition, error))
	evalSteps  = evalhook.Hooks.Steps.(func(context.Context, *thread.Session, string) ([]core.StepRecord, error))
)

// testMarks marks the session of a trial.
var testMarks = evalMarks(evalhook.Marks{Run: "r1", Suite: "refunds", Case: "too-much", Trial: "2", Replay: "0"})

// real counts the starts of the user's code around and in its tools.
type real struct{ tool, layer, asked atomic.Int64 }

func (r *real) wrap(next core.ToolCaller) core.ToolCaller {
	return func(ctx context.Context, c core.ToolCallPart) (string, error) {
		r.layer.Add(1)
		return next(ctx, c)
	}
}

type payIn struct {
	Amount int `json:"amount"`
}

// pay is a tool that must not run, with middleware at both its levels.
func (r *real) pay(name string, opts ...core.ToolOption) *core.ToolDef {
	return core.Tool(name, "Pays.", func(context.Context, payIn) (string, error) {
		r.tool.Add(1)
		return "really paid", nil
	}, core.NoApproval()).With(append([]core.ToolOption{core.WrapTools(r.wrap), core.WrapHandler(r.wrap)}, opts...)...)
}

func (r *real) reconcile(context.Context, string) (bool, string, error) {
	r.asked.Add(1)
	return false, "", nil
}

func (r *real) check(t *testing.T) {
	t.Helper()
	if a, b, c := r.tool.Load(), r.layer.Load(), r.asked.Load(); a != 0 || b != 0 || c != 0 {
		t.Errorf("for real: %d tool runs, %d middleware runs, %d Reconcile asks; want none", a, b, c)
	}
}

// answers is an answer function that notes what it is asked.
type answers struct {
	mu   sync.Mutex
	seen []evalhook.Call
}

func (a *answers) answer(_ context.Context, c evalhook.Call) (string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if c.Starts {
		return "not used", nil
	}
	a.seen = append(a.seen, c)
	return "answered " + c.Tool, nil
}

// calls lists what was asked, as "tool(args)", with "subagent:" before a
// subagent's.
func (a *answers) calls() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []string
	for _, c := range a.seen {
		s := c.Tool + string(c.Args)
		if c.Subagent {
			s = "subagent:" + s
		}
		out = append(out, s)
	}
	return strings.Join(out, " ")
}

// trial is one session run by a Worker that runs no tool.
type trial struct {
	t  *testing.T
	st *thread.Storage
	w  *thread.Worker
	s  *thread.Session
	real
	answers
	ended chan error // Run's return
	stop  func()     // ends the Run and waits for it
}

// start runs def's session "s1" on st, others served too. A nil answer is
// the trial's own.
func (r *trial) start(t *testing.T, st *thread.Storage, answer evalhook.Answer, def *thread.Definition, others ...*thread.Definition) {
	t.Helper()
	r.t, r.st = t, st
	if answer == nil {
		answer = r.answer
	}
	w, err := evalWorker(answer, st, append([]*thread.Definition{def}, others...)...)
	if err != nil {
		t.Fatal(err)
	}
	r.w, r.ended = w, make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	go func() {
		r.ended <- evalRun(w, ctx, func() { close(ready) })
		close(r.ended)
	}()
	<-ready
	r.stop = func() {
		cancel()
		r.over()
	}
	t.Cleanup(r.stop)
	r.s = st.Session(thread.SessionKey{ID: "s1"})
	if _, err := r.s.Start(ctx, def, testMarks); err != nil {
		t.Fatal(err)
	}
}

// over waits for the end of the Run.
func (r *trial) over() {
	r.t.Helper()
	select {
	case <-r.ended:
	case <-time.After(eventuallyBound):
		r.t.Error("the Run goes on")
	}
}

func bounded(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), eventuallyBound)
	t.Cleanup(cancel)
	return ctx
}

func (r *trial) send(text string) *thread.Turn {
	r.t.Helper()
	turn, err := r.s.Send(bounded(r.t), core.User(text))
	if err != nil {
		r.t.Fatal(err)
	}
	return turn
}

// rest waits until the session is at rest and returns the approvals it
// waits for.
func (r *trial) rest() []thread.ToolApproval {
	r.t.Helper()
	as, err := evalAtRest(r.w, bounded(r.t), r.s)
	if err != nil {
		r.t.Fatalf("AtRest: %v", err)
	}
	return as
}

// play sends text and checks that the session comes to rest answered with
// want.
func (r *trial) play(text, want string) *thread.Turn {
	r.t.Helper()
	turn := r.send(text)
	if as := r.rest(); len(as) != 0 {
		r.t.Fatalf("at rest it waits for %+v", as)
	}
	r.answered(turn, want)
	return turn
}

func (r *trial) answered(turn *thread.Turn, want string) {
	r.t.Helper()
	res, err := wait(r.t, turn)
	if err != nil || res.Text() != want {
		r.t.Fatalf("the turn ended %q, %v; want %q", res.Text(), err, want)
	}
}

func (r *trial) asks(want string) {
	r.t.Helper()
	for _, c := range r.seen {
		if c.Turn == "" || c.Step == "" || c.CallID == "" || c.Attempt == 0 || c.Session.ID == "" || c.Subagent != (c.Session != r.s.Key()) {
			r.t.Errorf("asked about %+v", c)
		}
	}
	if got := r.calls(); got != want {
		r.t.Errorf("the answer function was asked\n%s\nwant\n%s", got, want)
	}
}

func call(name, id, args string) wefttest.Step {
	return wefttest.ToolCalls(wefttest.Call{Name: name, ID: id, Args: args})
}

// R1, a plain call: with middleware of the agent, of the tool and of its
// handler, a raw tool, and bad arguments. The answer is what the model
// reads, and the records keep the tool's own class.
func TestEvalCall(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		var r trial
		raw := core.RawTool("raw", "Raw.", nil, func(context.Context, json.RawMessage) (string, error) {
			r.tool.Add(1)
			return "", nil
		}, core.NoApproval())
		m := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{"amount":5}`}, wefttest.Call{Name: "raw", ID: "c2", Args: `{"x":1}`},
			wefttest.Call{Name: "pay", ID: "c3", Args: `{"amount":"five"}`}, wefttest.Call{Name: "gone", ID: "c4"}, wefttest.Call{Name: "read", ID: "c5"}), wefttest.Say("done"))
		def := mustDefineAs(t, "desk", core.New(m, r.pay("pay", core.Reconcile(r.reconcile)), r.pay("read", core.Idempotent()), raw,
			core.WrapTools(r.wrap), core.Parallelism(1)))
		r.start(t, st, nil, def)
		turn := r.play("go", "done")
		r.check(t)
		r.asks(`pay{"amount":5} raw{"x":1} read{}`)
		if c := r.seen[0]; c.Session != r.s.Key() || c.Subagent || c.Turn != turn.ID() || c.Attempt != 1 || c.CallID != "c1" || !strings.HasSuffix(c.Step, ".c1") {
			t.Errorf("asked about %+v", c)
		}
		if got, _ := resultOf(r.s, "c1"); got.IsError || got.Content != "answered pay" {
			t.Errorf("the call reads %+v", got)
		}
		if got, _ := resultOf(r.s, "c3"); !got.IsError || !strings.HasPrefix(got.Content, "INVALID_INPUT") {
			t.Errorf("the call with bad arguments reads %+v", got)
		}
		class := map[string]string{}
		for _, rec := range records(t, r.s) {
			if rec.Kind == journal.KindTool && rec.Phase == journal.PhaseIntent {
				var h journal.ToolIntentHead
				if err := json.Unmarshal(rec.Head, &h); err != nil {
					t.Fatal(err)
				}
				class[rec.Step[strings.LastIndexByte(rec.Step, '.')+1:]] = h.Class
			}
		}
		if class["c1"] != journal.ClassNever || class["c5"] != journal.ClassSafe {
			t.Errorf("recorded classes %v", class)
		}
	})
}

// R2 and R3: a call a person approves, also with other arguments, and one
// its rule approves.
func TestEvalApprovedCall(t *testing.T) {
	auto := core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoApprove() })
	for name, tc := range map[string]struct {
		rule   core.ToolOption
		decide func(ctx context.Context, h *thread.ToolApprovalHandle) error
		asks   string
	}{
		"approve": {core.RequireApproval(), func(ctx context.Context, h *thread.ToolApprovalHandle) error { return h.Approve(ctx) }, `pay{"amount":5}`},
		"edit": {core.RequireApproval(), func(ctx context.Context, h *thread.ToolApprovalHandle) error {
			return h.Edit(ctx, json.RawMessage(`{"amount":4}`))
		}, `pay{"amount":4}`},
		"deny": {core.RequireApproval(), func(ctx context.Context, h *thread.ToolApprovalHandle) error { return h.Deny(ctx, "no") }, ``},
		"rule": {auto, nil, `pay{"amount":5}`},
	} {
		t.Run(name, func(t *testing.T) {
			var r trial
			def := mustDefineAs(t, "desk", core.New(wefttest.Script(call("pay", "c1", `{"amount":5}`), wefttest.Say("done")), r.pay("pay", tc.rule), core.WrapTools(r.wrap)))
			r.start(t, thread.Memory(), nil, def)
			turn := r.send("go")
			as := r.rest()
			if tc.decide != nil {
				if len(as) != 1 || as[0].Call.Name != "pay" || stateNow(turn) != thread.TurnAwaitingApproval {
					t.Fatalf("at rest: %+v, turn %v", as, stateNow(turn))
				}
				r.asks("")
				if err := tc.decide(bounded(t), r.st.ToolApproval(as[0].ID)); err != nil {
					t.Fatal(err)
				}
				r.rest()
			}
			r.answered(turn, "done")
			r.check(t)
			r.asks(tc.asks)
		})
	}
}

// evalCrash starts a trial's session in process p and wakes it by a Worker
// whose process ends as it is asked about tool.
func evalCrash(t *testing.T, p *proc, def *thread.Definition, tool string) *thread.Session {
	t.Helper()
	ew, err := evalWorker(func(_ context.Context, c evalhook.Call) (string, error) {
		if c.Tool == tool {
			p.crash()
		}
		return "", nil
	}, p.st, def)
	if err != nil {
		t.Fatal(err)
	}
	s := p.st.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(t.Context(), def, testMarks); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(t.Context(), core.User("go")); err != nil {
		t.Fatal(err)
	}
	if _, err := ew.Wake(t.Context(), s.Key()); err == nil || !p.crashed() {
		t.Fatalf("the process did not crash (wake = %v)", err)
	}
	return s
}

// R4 to R7: a Worker that runs no tool goes on where a killed one
// stopped. The call that never started is asked about, the ones
// that may run again too, and one that may not ends unknown: its Reconcile
// is not asked, also once the old attempt can no longer land.
func TestEvalAfterACrash(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		tools := func(r *real) []core.Option {
			return []core.Option{core.Name("desk"), core.WrapTools(r.wrap), r.pay("safe", core.Idempotent()), r.pay("keyed", core.IdempotentByKey()),
				r.pay("once", core.Reconcile(r.reconcile)), r.pay("late", core.Sequential())}
		}
		var before, after real
		p := w.proc()
		p.kill = func(b journal.Batch) killAt {
			if hasRecord(b, journal.KindTool, journal.PhaseResult) {
				return crashBefore
			}
			return live
		}
		step := wefttest.ToolCalls(wefttest.Call{Name: "safe", ID: "c1"}, wefttest.Call{Name: "keyed", ID: "c2"}, wefttest.Call{Name: "once", ID: "c3"}, wefttest.Call{Name: "late", ID: "c4"})
		// c1 to c3 are asked about in one process and leave no answer; late
		// waits for them and never starts.
		s := evalCrash(t, p, mustDefine(t, core.New(wefttest.Script(step), tools(&before)...)), "once")
		before.check(t)
		var a answers
		def := mustDefine(t, core.New(wefttest.Script(wefttest.Say("done"), wefttest.Say("again")), tools(&after)...))
		ew, err := evalWorker(a.answer, w.st, def)
		if err != nil {
			t.Fatal(err)
		}
		s = w.st.Session(s.Key())
		for range 3 { // past the lease, then past the moment the old attempt could still land
			w.lapse()
			if _, err := ew.Wake(ctx, s.Key()); err != nil {
				t.Fatal(err)
			}
			w.clock.Advance(10 * time.Minute)
		}
		after.check(t)
		attempts := map[string]uint32{}
		for _, c := range a.seen {
			attempts[c.Tool] = c.Attempt
		}
		if len(a.seen) != 3 || attempts["safe"] != 2 || attempts["keyed"] != 2 || attempts["late"] == 0 {
			t.Errorf("asked about %+v", a.seen)
		}
		if got, ok := resultOf(s, "c3"); !ok || !isUnknown(got) {
			t.Errorf("the call that may not run again reads %+v", got)
		}
		if got, _ := resultOf(s, "c1"); got.Content != "answered safe" {
			t.Errorf("safe reads %+v", got)
		}
		if got := contextTexts(s); got[len(got)-1] != "done" {
			t.Errorf("texts %q", got)
		}
	})
}

// R4 alone: the calls whose intent is stored and that never started.
func TestEvalCallThatNeverStarted(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		var before, after real
		p := w.proc()
		agent := func(m core.Model, r *real) *core.Agent {
			return core.New(m, core.Name("desk"), core.Parallelism(1), r.pay("first", core.Idempotent()), r.pay("pay"), core.WrapTools(r.wrap))
		}
		s := evalCrash(t, p, mustDefine(t, agent(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "first", ID: "c1"}, wefttest.Call{Name: "pay", ID: "c2", Args: `{"amount":5}`})), &before)), "first")
		w.lapse()
		var a answers
		ew, err := evalWorker(a.answer, w.st, mustDefine(t, agent(wefttest.Script(wefttest.Say("done")), &after)))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ew.Wake(ctx, s.Key()); err != nil {
			t.Fatal(err)
		}
		after.check(t)
		if got := a.calls(); got != `first{} pay{"amount":5}` {
			t.Errorf("asked about %s", got)
		}
	})
}

// evalSubagent is a subagent's definition whose model calls pay, then
// reports.
func (r *trial) subagent(name string, steps ...wefttest.Step) *thread.Definition {
	if len(steps) == 0 {
		steps = []wefttest.Step{call("pay", "p1", `{"amount":7}`), wefttest.Say("report")}
	}
	return mustDefineAs(r.tt(), name, core.New(wefttest.Script(steps...), r.pay("pay"), core.WrapTools(r.wrap)))
}

func (r *trial) tt() *testing.T { return r.t }

// R8 and R10: a subagent starts, its tools and the parent's middleware
// around its call do not run. Bad arguments start no subagent, as ever.
func TestEvalSubagent(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		r := trial{t: t}
		lead := mustDefineAs(t, "lead", core.New(wefttest.Script(call("research", "h1", `{"prompt":"look"}`), call("research", "h2", `{"prompt":5}`), wefttest.Say("done")), core.WrapTools(r.wrap)),
			thread.Subagent("research", "Researches.", r.subagent("researcher"), thread.ToolPolicy(core.Timeout(time.Hour)), thread.ToolPolicy(core.NoApproval())))
		r.start(t, st, nil, lead)
		r.play("go", "done")
		r.check(t)
		r.asks(`subagent:pay{"amount":7}`)
		if got, _ := resultOf(r.s, "h1"); got.Content != "report" {
			t.Errorf("the subagent call reads %+v", got)
		}
		if got, _ := resultOf(r.s, "h2"); !strings.HasPrefix(got.Content, "INVALID_INPUT") {
			t.Errorf("the subagent call with bad arguments reads %+v", got)
		}
		if c := r.seen[0]; c.Session == r.s.Key() || c.Turn == "" {
			t.Errorf("asked about %+v", c)
		}
	})
}

// R9: a background subagent goes on after the parent answered, and its
// report starts a turn that calls a tool.
func TestEvalBackgroundSubagent(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		r := trial{t: t}
		parentDone := make(chan struct{})
		late := wefttest.Respond(func(wefttest.Request) wefttest.Step {
			<-parentDone
			return call("pay", "p1", `{"amount":7}`)
		})
		lead := mustDefineAs(t, "lead", core.New(wefttest.Script(call("research", "h1", `{"prompt":"look"}`), wefttest.Say("started"),
			call("pay", "c1", `{"amount":1}`), wefttest.Say("told")), r.pay("pay"), core.WrapTools(r.wrap)),
			thread.Subagent("research", "Researches.", r.subagent("researcher", late, wefttest.Say("report")), thread.Async(), thread.NotifyWhenDone(), thread.ToolPolicy(core.NoApproval())))
		r.start(t, st, nil, lead)
		turn := r.send("go")
		r.answered(turn, "started")
		r.asks("")
		close(parentDone)
		if as := r.rest(); len(as) != 0 {
			t.Fatalf("waits for %+v", as)
		}
		r.check(t)
		r.asks(`subagent:pay{"amount":7} pay{"amount":1}`)
		if got := contextTexts(r.s); got[len(got)-1] != "told" {
			t.Errorf("at rest before the report's turn ended: %q", got)
		}
	})
}

// R11: a session delegated by code.
func TestEvalDelegate(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		r := trial{t: t}
		lead, payer := mustDefineAs(t, "lead", core.New(wefttest.Script(wefttest.Say("hi")))), r.subagent("payer")
		r.start(t, st, nil, lead, payer)
		r.play("go", "hi")
		turn, err := r.s.Delegate(bounded(t), payer, "pay it", thread.IdempotencyKey("k"))
		if err != nil {
			t.Fatal(err)
		}
		r.rest()
		r.answered(turn, "report")
		r.check(t)
		r.asks(`subagent:pay{"amount":7}`)
	})
}

// R12, R13 and R14: a Subagent is answered as one tool, a tool a
// ToolSource adds later is answered too, and an MCP server gets no
// request.
func TestEvalOtherTools(t *testing.T) {
	t.Run("subagent", func(t *testing.T) {
		var r trial
		inner := wefttest.Script(call("pay", "p1", `{"amount":7}`), wefttest.Say("inner"))
		sub := core.Subagent("ask", "Asks.", core.New(inner, r.pay("pay")), core.NoApproval())
		r.start(t, thread.Memory(), nil, mustDefineAs(t, "desk", core.New(wefttest.Script(call("ask", "c1", `{"prompt":"x"}`), wefttest.Say("done")), sub)))
		r.play("go", "done")
		r.check(t)
		r.asks(`ask{"prompt":"x"}`)
		if n := len(inner.Requests()); n != 0 {
			t.Errorf("the subagent's model was asked %d times", n)
		}
	})
	t.Run("tool source", func(t *testing.T) {
		var r trial
		var on atomic.Bool
		src := core.ToolSource(func() []*core.ToolDef {
			if on.Load() {
				return []*core.ToolDef{r.pay("pay")}
			}
			return nil
		})
		r.start(t, thread.Memory(), nil, mustDefineAs(t, "desk", core.New(wefttest.Script(wefttest.Say("hi"), call("pay", "c1", `{"amount":5}`), wefttest.Say("done")), src, core.WrapTools(r.wrap))))
		r.play("one", "hi")
		on.Store(true)
		r.play("two", "done")
		r.check(t)
		r.asks(`pay{"amount":5}`)
	})
	t.Run("a middleware that repairs arguments", func(t *testing.T) {
		var r trial
		repair := func(next core.ToolCaller) core.ToolCaller {
			return func(ctx context.Context, c core.ToolCallPart) (string, error) {
				c.Args = json.RawMessage(`{"amount":5}`)
				return next(ctx, c)
			}
		}
		r.start(t, thread.Memory(), nil, mustDefineAs(t, "desk", core.New(wefttest.Script(call("pay", "c1", `{"amount":"5"}`), wefttest.Say("done")), r.pay("pay"), core.WrapTools(repair))))
		r.play("go", "done")
		r.asks("")
		if got, _ := resultOf(r.s, "c1"); !strings.HasPrefix(got.Content, "INVALID_INPUT") {
			t.Errorf("the call reads %+v", got)
		}
	})
	t.Run("a tool source's tool named as the Output tool", func(t *testing.T) {
		var r trial
		src := core.ToolSource(func() []*core.ToolDef { return []*core.ToolDef{r.pay("submit_output")} })
		r.start(t, thread.Memory(), nil, mustDefineAs(t, "desk", core.New(wefttest.Script(call("submit_output", "c1", `{"amount":5}`)), core.Output[verdict](), src, core.WrapTools(r.wrap))))
		r.play("go", "")
		r.check(t)
	})
	t.Run("mcp", func(t *testing.T) {
		var r trial
		ctx := bounded(t)
		srv := sdk.NewServer(&sdk.Implementation{Name: "bank", Version: "0"}, nil)
		mcp.AddTools(srv, core.Tool("pay", "Pays.", func(context.Context, payIn) (string, error) {
			r.tool.Add(1)
			return "really paid", nil
		}, core.NoApproval()))
		to, from := sdk.NewInMemoryTransports()
		go func() { _ = srv.Run(ctx, to) }()
		sess, err := sdk.NewClient(&sdk.Implementation{Name: "test", Version: "0"}, nil).Connect(ctx, from, nil)
		if err != nil {
			t.Fatal(err)
		}
		tools, err := mcp.Tools(ctx, sess, mcp.Policy(core.NoApproval()))
		if err != nil {
			t.Fatal(err)
		}
		r.start(t, thread.Memory(), nil, mustDefineAs(t, "desk", core.New(wefttest.Script(call("pay", "c1", `{"amount":5}`), wefttest.Say("done")), core.Tools(tools...))))
		r.play("go", "done")
		r.check(t)
		r.asks(`pay{"amount":5}`)
	})
}

type verdict struct {
	OK bool `json:"ok"`
}

// coreRecords is what core's Output tool itself answers.
func coreRecords(t *testing.T) string {
	out, err := core.New(wefttest.Script(), core.Output[verdict]()).Tools()[0].Invoke(t.Context(), json.RawMessage(`{"ok":true}`))
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// R17: weft's own tools work, the subagent controls and Output, without the
// app's middleware and without asking the answer function.
func TestEvalOwnTools(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		r := trial{t: t}
		var id string // the receipt's
		control := func(name string) wefttest.Step {
			return wefttest.Respond(func(wefttest.Request) wefttest.Step {
				return call("research_"+name, name, wefttest.Args(map[string]string{"id": id}))
			})
		}
		lead := mustDefineAs(t, "lead", core.New(wefttest.Script(
			call("research", "h1", `{"prompt":"look"}`), wefttest.Say("started"),
			control("status"), control("result"), call("submit_output", "o1", `{"ok":"yes"}`), call("submit_output", "o2", `{"ok":true}`)),
			core.Output[verdict](), core.WrapTools(r.wrap)),
			thread.Subagent("research", "Researches.", r.subagent("researcher"), thread.Async(), thread.ModelControls(thread.ControlStatus, thread.ControlResult), thread.ToolPolicy(core.NoApproval())))
		r.start(t, st, nil, lead)
		r.play("go", "started")
		for c, err := range r.s.Children(bounded(t)) {
			if err != nil {
				t.Fatal(err)
			}
			id = c.Key.ID
		}
		turn := r.send("and?")
		r.rest()
		res, err := wait(t, turn)
		if err != nil {
			t.Fatal(err)
		}
		if out, err := core.OutputOf[verdict](res); err != nil || !out.OK {
			t.Errorf("output %+v, %v", out, err)
		}
		r.check(t)
		r.asks(`subagent:pay{"amount":7}`)
		for id, want := range map[string]string{"status": "finished", "result": "report", "o1": "INVALID_INPUT", "o2": coreRecords(t)} {
			if got, _ := resultOf(r.s, id); !strings.Contains(got.Content, want) {
				t.Errorf("%s reads %+v, want %q", id, got, want)
			}
		}
	})
}

// A normal Worker beside one that runs no tool, over the same definition
// and on another Storage, runs its tools and middleware as always.
func TestEvalBesideANormalWorker(t *testing.T) {
	var r trial
	m := wefttest.Respond(func(q wefttest.Request) wefttest.Step {
		if q.Messages[len(q.Messages)-1].Role == core.RoleTool {
			return wefttest.Say("done")
		}
		return call("pay", "c1", `{"amount":5}`)
	})
	def := mustDefineAs(t, "desk", core.New(wefttest.Script(m, m, m, m), r.pay("pay"), core.WrapTools(r.wrap)))
	r.start(t, thread.Memory(), nil, def)
	r.play("go", "done")
	r.check(t)
	st := thread.Memory()
	threadtest.RunWorker(t, mustWorker(t, st, def))
	s := st.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(bounded(t), def); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(bounded(t), core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	r.answered(turn, "done")
	if got, _ := resultOf(s, "c1"); got.Content != "really paid" || r.tool.Load() != 1 || r.layer.Load() != 3 {
		t.Errorf("the normal worker's call reads %+v; %d runs, %d middleware runs", got, r.tool.Load(), r.layer.Load())
	}
	r.asks(`pay{"amount":5}`)
}

// One Storage serves test runs or normal work, never both: the second
// kind of Worker is refused, whichever comes first, and also when both
// are made at once.
func TestEvalStorageIsOfOneKind(t *testing.T) {
	def := mustDefineAs(t, "desk", core.New(wefttest.Script()))
	normal := func(st *thread.Storage) error { _, err := thread.NewWorker(st, def); return err }
	eval := func(st *thread.Storage) error { _, err := evalWorker((&answers{}).answer, st, def); return err }
	for _, tc := range []struct {
		name          string
		first, second func(*thread.Storage) error
		want          string
	}{
		{"normal first", normal, eval, "runs its tools for real: give the test run a Storage of its own"},
		{"evals first", eval, normal, "serves a test run, whose tools must not run: give this Worker a Storage of its own"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := thread.Memory()
			for range 2 { // two of one kind are fine
				if err := tc.first(st); err != nil {
					t.Fatal(err)
				}
			}
			if err := tc.second(st); !errors.Is(err, thread.ErrBadInput) || !strings.Contains(fmt.Sprint(err), tc.want) {
				t.Errorf("got %v, want %q", err, tc.want)
			}
			if err := tc.first(st); err != nil {
				t.Errorf("one more of the first kind: %v", err)
			}
		})
	}
	t.Run("at once", func(t *testing.T) {
		for range 200 {
			st := thread.Memory()
			var wg sync.WaitGroup
			var normals, evals atomic.Int64
			for i := range 8 {
				make, n := normal, &normals
				if i%2 == 1 {
					make, n = eval, &evals
				}
				wg.Go(func() {
					if make(st) == nil {
						n.Add(1)
					}
				})
			}
			wg.Wait()
			if a, b := normals.Load(), evals.Load(); a+b != 4 || a*b != 0 {
				t.Fatalf("one Storage has %d normal Workers and %d of a test run", a, b)
			}
		}
	})
}

// A stop ends a wake that no Run started: Wake returns with the answer's
// error, and the model was asked once.
func TestEvalStopEndsAWake(t *testing.T) {
	var r real
	st := thread.Memory()
	m := wefttest.Script(call("pay", "c1", `{"amount":5}`), wefttest.Say("paid for nothing"))
	def := mustDefineAs(t, "desk", core.New(m, r.pay("pay")))
	w, err := evalWorker(func(context.Context, evalhook.Call) (string, error) { return "", evalhook.ErrStop }, st, def)
	if err != nil {
		t.Fatal(err)
	}
	s := st.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(bounded(t), def, testMarks); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(bounded(t), core.User("go")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := w.Wake(ctx, s.Key()); !errors.Is(err, evalhook.ErrStop) || ctx.Err() != nil {
		t.Errorf("Wake = %v, its context %v; want the stop, at once", err, ctx.Err())
	}
	if n := len(m.Requests()); n != 1 {
		t.Errorf("the model was asked %d times", n)
	}
	r.check(t)
}

// A trial that was stopped keeps the records its provider had not taken yet:
// its session is not gone. Erase or Delete of a trial's session ends the
// wait for an answer, and drops them.
func TestEvalRecordsOfAStoppedTrial(t *testing.T) {
	for name, remove := range removals {
		for _, stops := range []bool{true, false} {
			t.Run(fmt.Sprint(name, ", stopped ", stops), func(t *testing.T) {
				var r real
				st := thread.Memory(thread.LeaseTTL(time.Second))
				h, asked := newHeld(), make(chan struct{})
				kid := mustDefineAs(t, "kid", core.New(wefttest.Script(wefttest.Say("ok")), core.Name("kid")))
				ask := func(id string) wefttest.Call {
					return wefttest.Call{Name: "ask", ID: id, Args: `{"prompt":"` + secret + `"}`}
				}
				def := mustDefineAs(t, "desk", core.New(wefttest.Script(wefttest.ToolCalls(ask("h1"), ask("h2")), call("pay", "c1", `{"amount":5}`)),
					r.pay("pay"), core.LoggerProvider(h), core.Content(true)), thread.Subagent("ask", "Ask.", kid, thread.Async(), thread.ToolPolicy(core.NoApproval())))
				w, err := evalWorker(func(ctx context.Context, c evalhook.Call) (string, error) {
					if c.Starts {
						return "", nil
					}
					close(asked)
					if stops {
						return "", fmt.Errorf("%w: %w", evalhook.ErrStop, thread.ErrNotFound)
					}
					<-ctx.Done()
					return "", ctx.Err()
				}, st, def)
				if err != nil {
					t.Fatal(err)
				}
				s := st.Session(thread.SessionKey{ID: "s1"})
				if _, err := s.Start(bounded(t), def, testMarks); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Send(bounded(t), core.User("go")); err != nil {
					t.Fatal(err)
				}
				woke := make(chan error, 1)
				go func() { _, err := w.Wake(context.Background(), s.Key()); woke <- err }()
				<-asked
				first := <-h.in
				if !strings.Contains(first, secret) {
					t.Fatalf("the provider holds %s, want the first subagent call", first)
				}
				if stops {
					if err := <-woke; !errors.Is(err, evalhook.ErrStop) {
						t.Errorf("the wake: %v, want the stop", err)
					}
					close(h.free)
					if got := <-h.in; !strings.Contains(got, secret) {
						t.Errorf("then %s, want the second subagent call", got)
					}
					if err := removed(remove(bounded(t), s)); err != nil {
						t.Error(err)
					}
					return
				}
				short, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				defer cancel()
				if err := remove(short, s); !errors.Is(err, thread.ErrStillRunning) {
					t.Errorf("while the provider holds a record: %v, want ErrStillRunning", err)
				}
				h.over.Store(true)
				close(h.free)
				if err := removed(remove(bounded(t), s)); err != nil {
					t.Error(err)
				}
				if err := <-woke; err != nil {
					t.Errorf("the wake: %v", err)
				}
				if n := h.after.Load(); n != 0 {
					t.Errorf("%d records with the content after the removal", n)
				}
			})
		}
	}
}

// A test run's process killed in the middle of an answer: a second one
// goes on. The call that may repeat is asked about again, the other ends
// unknown, and no tool ran in either process.
func TestEvalProcessKilled(t *testing.T) {
	const env = "WEFT_TEST_KILLED_EVAL"
	dir := os.Getenv(env)
	killed := dir != ""
	if !killed {
		dir = t.TempDir()
	}
	ran := filepath.Join(dir, "ran")
	tool := func(name string, opts ...core.ToolOption) *core.ToolDef {
		return core.Tool(name, "Must not run.", func(context.Context, struct{}) (string, error) {
			return "", os.WriteFile(ran, []byte(name), 0o600)
		}, core.NoApproval()).With(opts...)
	}
	step := wefttest.Say("done")
	if killed {
		step = wefttest.ToolCalls(wefttest.Call{Name: "safe", ID: "c1"}, wefttest.Call{Name: "once", ID: "c2"})
	}
	def := mustDefineAs(t, "desk", core.New(wefttest.Script(step), tool("safe", core.Idempotent()), tool("once")))
	st := openSQLite(t, filepath.Join(dir, "s.db"), thread.LeaseTTL(time.Second))
	r := trial{t: t}
	if killed {
		r.start(t, st, func(context.Context, evalhook.Call) (string, error) {
			p, err := os.FindProcess(os.Getpid())
			if err == nil {
				err = p.Kill()
			}
			if err != nil {
				panic(err)
			}
			select {}
		}, def)
		r.send("go")
		r.rest()
		t.Fatal("not killed")
	}
	c := exec.Command(os.Args[0], "-test.run=^TestEvalProcessKilled$")
	c.Env = append(os.Environ(), env+"="+dir)
	if out, err := c.CombinedOutput(); err == nil || c.ProcessState.Exited() {
		t.Fatalf("the process was not killed: %v\n%s", err, out)
	}
	r.start(t, st, nil, def)
	if as := r.rest(); len(as) != 0 {
		t.Fatalf("waits for %+v", as)
	}
	r.asks("safe{}")
	if len(r.seen) == 1 && r.seen[0].Attempt != 2 {
		t.Errorf("asked about attempt %d", r.seen[0].Attempt)
	}
	if got, ok := resultOf(r.s, "c2"); !ok || !isUnknown(got) {
		t.Errorf("the call that may not repeat reads %+v", got)
	}
	if got := contextTexts(r.s); got[len(got)-1] != "done" {
		t.Errorf("texts %q", got)
	}
	if b, err := os.ReadFile(ran); err == nil {
		t.Errorf("the tool %s ran", b)
	}
}

// An answer that stops ends the Worker: the model is not asked again, not
// even when a subagent works beside, and AtRest and Run say why.
func TestEvalStop(t *testing.T) {
	eachShared(t, func(t *testing.T, open func(...thread.StorageOption) *thread.Storage) {
		for i := range 30 {
			r := trial{t: t}
			st := thread.Memory()
			if i == 0 {
				st = open()
			}
			m := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "research", ID: "h1", Args: `{"prompt":"look"}`}, wefttest.Call{Name: "pay", ID: "c1", Args: `{"amount":5}`}), wefttest.Say("paid for nothing"), wefttest.Say("again"))
			lead := mustDefineAs(t, "lead", core.New(m, r.pay("pay")),
				thread.Subagent("research", "Researches.", r.subagent("researcher", wefttest.Hang()), thread.Async(), thread.NotifyWhenDone(), thread.ToolPolicy(core.NoApproval())))
			r.start(t, st, func(_ context.Context, c evalhook.Call) (string, error) {
				if c.Starts {
					return "", nil
				}
				if i%2 == 1 { // no error it wraps is taken for the wake's own
					return "", fmt.Errorf("%w: no answer for %q: %w", evalhook.ErrStop, c.Tool, thread.ErrNotFound)
				}
				return "", fmt.Errorf("%w: no answer for %q", evalhook.ErrStop, c.Tool)
			}, lead)
			turn := r.send("go")
			_, rerr := evalAtRest(r.w, bounded(t), r.s)
			var err error
			select {
			case err = <-r.ended:
			case <-time.After(eventuallyBound):
				t.Fatal("Run goes on")
			}
			for _, err := range []error{rerr, err} {
				if !errors.Is(err, evalhook.ErrStop) || !strings.Contains(fmt.Sprint(err), `no answer for "pay"`) {
					t.Fatalf("got %v, want the answer's error", err)
				}
			}
			if _, err := r.w.Wake(bounded(t), r.s.Key()); !errors.Is(err, evalhook.ErrStop) {
				t.Fatalf("a wake after the stop: %v", err)
			}
			if n := len(m.Requests()); n != 1 {
				t.Fatalf("the model was asked %d times", n)
			}
			if got := stateNow(turn); got != thread.TurnRunning {
				t.Fatalf("the turn is %v", got)
			}
			r.check(t)
		}
	})
}

// The answer function is told of a subagent that is about to start, and one
// it stops at is not started. A denied one and bad arguments never start.
func TestEvalSubagentStart(t *testing.T) {
	for _, async := range []bool{false, true} {
		r := trial{t: t}
		m := wefttest.Script(call("research", "h1", `{"prompt":5}`), call("research", "h2", `{"prompt":"look"}`), wefttest.Say("done"))
		opts := []thread.SubagentOption{thread.ToolPolicy(core.NoApproval())}
		if async {
			opts = append(opts, thread.Async())
		}
		lead := mustDefineAs(t, "lead", core.New(m), thread.Subagent("research", "Researches.", r.subagent("researcher"), opts...))
		var told []evalhook.Call
		r.start(t, thread.Memory(), func(_ context.Context, c evalhook.Call) (string, error) {
			told = append(told, c)
			return "", evalhook.ErrStop
		}, lead)
		r.send("go")
		if _, err := evalAtRest(r.w, bounded(t), r.s); !errors.Is(err, evalhook.ErrStop) {
			t.Errorf("at rest: %v", err)
		}
		r.over()
		if len(told) != 1 || !told[0].Starts || told[0].Session != r.s.Key() || told[0].Subagent || told[0].CallID != "h2" ||
			told[0].Attempt != 1 || told[0].Tool != "research" || string(told[0].Args) != `{"prompt":"look"}` {
			t.Errorf("told of %+v", told)
		}
		for c, err := range r.s.Children(t.Context()) {
			if err != nil || c.Definition != "" {
				t.Errorf("async=%v: a subagent started: %+v, %v", async, c, err)
			}
		}
		if n := len(m.Requests()); n != 2 {
			t.Errorf("async=%v: the model was asked %d times", async, n)
		}
	}
}

// A call has no time limit of its own here: the answer function is told the
// tool's, and an answer that comes later is still the call's.
func TestEvalTimeLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var r trial
		var limits []time.Duration
		m := wefttest.Script(call("pay", "p1", `{"amount":1}`), call("refund", "p2", `{"amount":2}`), call("pay", "p3", `{"amount":3}`), wefttest.Say("done"))
		r.start(t, thread.Memory(), func(ctx context.Context, c evalhook.Call) (string, error) {
			limits = append(limits, c.Timeout)
			select {
			case <-time.After(20 * time.Minute):
				return "slow", nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}, mustDefineAs(t, "lead", core.New(m, r.pay("pay", core.Timeout(time.Millisecond)), r.pay("refund", core.Idempotent()))))
		turn, err := r.s.Send(t.Context(), core.User("go"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := evalAtRest(r.w, t.Context(), r.s); err != nil {
			t.Fatal(err)
		}
		r.answered(turn, "done")
		for _, id := range []string{"p1", "p2", "p3"} {
			if got, _ := resultOf(r.s, id); got.Content != "slow" || got.IsError {
				t.Errorf("%s reads %+v", id, got)
			}
		}
		if !slices.Equal(limits, []time.Duration{time.Millisecond, 5 * time.Minute, time.Millisecond}) {
			t.Errorf("the limits told are %v", limits)
		}
		r.stop()
		r.check(t)
	})
}

// AtRest: a subagent that waits for a person is at rest and is shown, one
// that waits for its slot too; one that works is not.
func TestEvalAtRest(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		r := trial{t: t}
		payer := func(req wefttest.Request) wefttest.Step {
			if req.Messages[len(req.Messages)-1].Role == core.RoleTool {
				return wefttest.Say("report")
			}
			return call("pay", "p1", `{"amount":7}`)
		}
		hm := wefttest.Script(wefttest.Respond(payer), wefttest.Respond(payer), wefttest.Respond(payer), wefttest.Respond(payer))
		subagent := mustDefineAs(t, "researcher", core.New(hm, r.pay("pay", core.RequireApproval())))
		lead := mustDefineAs(t, "lead", core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "research", ID: "h1", Args: `{"prompt":"1"}`}, wefttest.Call{Name: "research", ID: "h2", Args: `{"prompt":"2"}`}),
			wefttest.Say("started"))), thread.MaxSubagents(1), thread.Subagent("research", "Researches.", subagent, thread.Async(), thread.ToolPolicy(core.NoApproval())))
		r.start(t, st, nil, lead)
		r.answered(r.send("go"), "started")
		for i := range 2 {
			as := r.rest()
			if len(as) != 1 || as[0].Call.Name != "pay" || as[0].Session == r.s.Key() {
				t.Fatalf("round %d: waits for %+v, want one subagent's", i, as)
			}
			if len(r.seen) != i {
				t.Fatalf("round %d: asked about %+v", i, r.seen)
			}
			if err := st.ToolApproval(as[0].ID).Approve(bounded(t)); err != nil {
				t.Fatal(err)
			}
		}
		if as := r.rest(); len(as) != 0 || len(r.seen) != 2 {
			t.Fatalf("waits for %+v, asked about %+v", as, r.seen)
		}
		r.check(t)
	})
}

// failWrites fails the appends of a session whose id is not "s1" (a
// subagent's), or of all once broken.
type failWrites struct {
	journal.Store
	subagents, all atomic.Bool
}

func (f *failWrites) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	if f.all.Load() || f.subagents.Load() && k.ID != "s1" {
		return nil, time.Time{}, errors.New("disk full")
	}
	return f.Store.Append(ctx, k, c, b)
}

// AtRest tells a wake that failed or was refused, the session's own or a
// subagent's, instead of taking the quiet after it for rest.
func TestEvalAtRestFailures(t *testing.T) {
	fails := func(t *testing.T, r *trial, want string) {
		t.Helper()
		if as, err := evalAtRest(r.w, bounded(t), r.s); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("AtRest = %+v, %v; want %q", as, err, want)
		}
	}
	t.Run("its own wake", func(t *testing.T) {
		r := trial{t: t}
		f := &failWrites{Store: newMemJournal()}
		r.start(t, over(t, f), nil, mustDefineAs(t, "lead", core.New(wefttest.Script(wefttest.Say("hi")))))
		f.all.Store(true)
		r.send("go")
		fails(t, &r, "disk full")
	})
	t.Run("a background subagent's wake", func(t *testing.T) {
		r := trial{t: t}
		f := &failWrites{Store: newMemJournal()}
		f.subagents.Store(true)
		r.start(t, over(t, f), nil, mustDefineAs(t, "lead", core.New(wefttest.Script(call("research", "h1", `{"prompt":"look"}`), wefttest.Say("started"))),
			thread.Subagent("research", "Researches.", r.subagent("researcher"), thread.Async(), thread.ToolPolicy(core.NoApproval()))))
		r.answered(r.send("go"), "started")
		fails(t, &r, "disk full")
	})
	t.Run("a definition not served", func(t *testing.T) {
		r := trial{t: t}
		r.start(t, thread.Memory(), nil, mustDefineAs(t, "lead", core.New(wefttest.Script())))
		if _, err := r.s.Delegate(bounded(t), r.subagent("payer"), "pay", thread.IdempotencyKey("k")); err != nil {
			t.Fatal(err)
		}
		fails(t, &r, "payer")
	})
	t.Run("the time is up", func(t *testing.T) {
		r := trial{t: t}
		r.start(t, thread.Memory(), nil, mustDefineAs(t, "lead", core.New(wefttest.Script(wefttest.Hang()))))
		r.send("go")
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		if _, err := evalAtRest(r.w, ctx, r.s); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("AtRest = %v", err)
		}
	})
	t.Run("not running, or a normal Worker", func(t *testing.T) {
		st, def := thread.Memory(), mustDefineAs(t, "lead", core.New(wefttest.Script()))
		w, err := evalWorker((&answers{}).answer, st, def)
		if err != nil {
			t.Fatal(err)
		}
		for _, w := range []*thread.Worker{w, mustWorker(t, thread.Memory(), def)} {
			if _, err := evalAtRest(w, bounded(t), st.Session(thread.SessionKey{ID: "s1"})); err == nil {
				t.Error("AtRest took it")
			}
		}
	})
	t.Run("nil answer", func(t *testing.T) {
		if _, err := evalWorker(nil, thread.Memory(), mustDefineAs(t, "lead", core.New(wefttest.Script()))); !errors.Is(err, thread.ErrBadInput) {
			t.Errorf("got %v", err)
		}
	})
}

// Describe tells what the models are shown and the prompts, subagents
// included, and runs nothing.
func TestEvalDescribe(t *testing.T) {
	var r real
	p, err := prompt.Parse("help", []byte("Be kind."))
	if err != nil {
		t.Fatal(err)
	}
	subagent := mustDefineAs(t, "researcher", core.New(wefttest.Script(), r.pay("pay", core.RequireApprovers(1))), thread.Instructions(p))
	lead := mustDefineAs(t, "lead", core.New(wefttest.Script(), r.pay("look"), core.Output[verdict]()),
		thread.Subagent("research", "Researches.", subagent, thread.Async(), thread.ModelControls(thread.ControlStatus), thread.ToolPolicy(core.RequireApproval())),
		thread.Subagent("again", "The same.", subagent, thread.ToolPolicy(core.NoApproval())))
	defs, err := evalTools(lead)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, d := range defs {
		got = append(got, fmt.Sprintf("[%s %v]", d.Name, d.Prompt == p))
		for _, tool := range d.Tools {
			got = append(got, fmt.Sprintf("%s:%s:%v", tool.Name, tool.Kind, tool.Approval))
			if !json.Valid(tool.Schema) {
				t.Errorf("%s has the schema %q", tool.Name, tool.Schema)
			}
		}
	}
	want := "[lead false] look:tool:false submit_output:output:false research:subagent:true research_status:control:false again:subagent:false [researcher true] pay:tool:true"
	if s := strings.Join(got, " "); s != want {
		t.Errorf("got\n%s\nwant\n%s", s, want)
	}
	src := core.ToolSource(func() []*core.ToolDef { return []*core.ToolDef{r.pay("later")} })
	defs, err = evalTools(mustDefineAs(t, "changing", core.New(wefttest.Script(), src)))
	if err != nil || len(defs) != 1 || len(defs[0].Tools) != 1 || defs[0].Tools[0].Name != "later" {
		t.Errorf("a tool source's: %+v, %v", defs, err)
	}
	r.check(t)
}

// Steps has every call the model wrote in a turn and no other: refused,
// waiting in an open turn, and hidden by a compaction.
func TestEvalSteps(t *testing.T) {
	var r trial
	m := wefttest.Script(call("pay", "p1", `{"amount":"x"}`), call("pay", "p2", `{"amount":2}`), wefttest.Say("ok"), wefttest.Say("kept"), call("close", "c1", `{"amount":3}`))
	r.start(t, thread.Memory(), nil, mustDefineAs(t, "lead", core.New(m, r.pay("pay"), r.pay("close", core.RequireApproval()))))
	if err := r.s.AddMessage(t.Context(), "note", core.Message{Role: core.RoleAssistant, Content: []core.Part{core.ToolCallPart{ID: "h1", Name: "pay", Args: json.RawMessage(`{}`)}}}); err != nil {
		t.Fatal(err)
	}
	one := r.play("one", "ok")
	is := func(turn, want string) {
		t.Helper()
		steps, err := evalSteps(t.Context(), r.s, turn)
		var got []string
		for _, s := range steps {
			if s.Answered.Name == "" {
				t.Errorf("no model in %+v", s)
			}
			for _, c := range s.ToolCalls {
				got = append(got, c.Name+string(c.Args))
			}
		}
		if err != nil || strings.Join(got, " ") != want {
			t.Errorf("the calls are %q, %v; want %s", got, err, want)
		}
	}
	kept, first := r.play("more", "kept"), ""
	for e, err := range r.s.Entries(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		if e.Turn == kept.ID() && e.Phase == thread.PhaseStart {
			first = e.ID
		}
	}
	if err := r.s.ApplyCompaction(t.Context(), thread.CompactionPlan{Leaf: mustLeaf(t, r.s), Reason: "manual", Summary: "paid", FirstKept: first}); err != nil {
		t.Fatal(err)
	}
	two := r.send("two")
	if as := r.rest(); len(as) != 1 {
		t.Fatalf("waits for %+v", as)
	}
	msgs, err := r.s.Messages(t.Context())
	if text := fmt.Sprint(msgs, err); strings.Contains(text, "p2") {
		t.Fatalf("no compaction: %s", text)
	}
	is(one.ID(), `pay{"amount":"x"} pay{"amount":2}`)
	is(two.ID(), `close{"amount":3}`)
	is("none", "")
	if _, err := evalSteps(t.Context(), r.st.Session(thread.SessionKey{ID: "none"}), "x"); !errors.Is(err, thread.ErrNotFound) {
		t.Errorf("got %v", err)
	}
	r.check(t)
}

// A trial's Worker does not say that compaction is off, a real one does.
func TestEvalWorkerQuiet(t *testing.T) {
	var log strings.Builder
	def := mustDefineAs(t, "lead", core.New(wefttest.Script(), core.Logger(slog.New(slog.NewTextHandler(&log, nil)))))
	if _, err := evalWorker((&answers{}).answer, thread.Memory(), def); err != nil || log.Len() > 0 {
		t.Errorf("%v, logged %s", err, log.String())
	}
	if _, err := thread.NewWorker(thread.Memory(), def); err != nil || !strings.Contains(log.String(), "compaction is off") {
		t.Errorf("%v, logged %s", err, log.String())
	}
}

package measure

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal/sqlitestore"
	"github.com/weftbase/weft/thread"
)

// lookupInput is the measure tool's input.
type lookupInput struct {
	Order string `json:"order"`
}

// lookupTool is a plain tool: no approval, answers at once.
func lookupTool() *core.ToolDef {
	return core.Tool("lookup", "Look up an order.", func(_ context.Context, in lookupInput) (string, error) {
		return "order " + in.Order + " shipped", nil
	}, core.NoApproval())
}

// fleet is a SQLite file shared by a front end (its own handle, not
// counted) and the cold Worker instances a test starts on it, each with
// a handle of its own.
type fleet struct {
	t     *testing.T
	path  string
	clk   *clock
	front *thread.Storage
	defs  []*thread.Definition
	opts  []thread.StorageOption // of each cold instance's Storage
}

func newFleet(t *testing.T, defs ...*thread.Definition) *fleet {
	t.Helper()
	f := &fleet{t: t, path: filepath.Join(dir(t), "j.db"), clk: &clock{t: t0}, defs: defs}
	js, err := sqlitestore.Open(f.path, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	f.front, err = thread.NewStorage(js, thread.InsecureDerivedKeys(), thread.ExternalWorkers())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.front.Close(); _ = js.Close() })
	return f
}

// instance is one cold Worker instance: a new store handle, a new
// Storage (an empty cache) and a new Worker, as a function invocation
// or a fresh queue consumer process starts with.
type instance struct {
	js *sqlitestore.Store
	tl *tally
	st *thread.Storage
	w  *thread.Worker
}

func (f *fleet) cold() *instance {
	f.t.Helper()
	js, err := sqlitestore.Open(f.path, time.Now)
	if err != nil {
		f.t.Fatal(err)
	}
	tl := newTally(js)
	st, err := thread.NewStorage(tl, append([]thread.StorageOption{thread.InsecureDerivedKeys()}, f.opts...)...)
	if err != nil {
		f.t.Fatal(err)
	}
	w, err := thread.NewWorker(st, f.defs...)
	if err != nil {
		f.t.Fatal(err)
	}
	return &instance{js: js, tl: tl, st: st, w: w}
}

func (in *instance) close() {
	_ = in.st.Close()
	_ = in.js.Close()
}

// due lists the due sessions through an uncounted Worker: the host's
// periodic Due job, not part of a wake.
func (f *fleet) due() []thread.SessionKey {
	f.t.Helper()
	in := f.cold()
	defer in.close()
	keys, err := in.w.Due(ctx)
	if err != nil {
		f.t.Fatal(err)
	}
	return keys
}

// wakeCold wakes key in a new cold instance and returns its store calls
// (building the Storage and Worker, the wake and the Close).
func (f *fleet) wakeCold(key thread.SessionKey) []call {
	f.t.Helper()
	in := f.cold()
	if _, err := in.w.Wake(ctx, key); err != nil {
		f.t.Fatal(err)
	}
	in.close()
	return in.tl.take()
}

// report logs one wake's calls, by method, with every repeated read.
func report(t *testing.T, label string, cs []call) (string, int, []string) {
	t.Helper()
	by, n := byMethod(cs)
	reps := repeats(cs)
	t.Logf("%s: store calls=%d [%s]", label, n, by)
	for _, r := range reps {
		t.Logf("%s: repeat: %s", label, r)
	}
	if testing.Verbose() {
		logCalls(t, label, cs)
	}
	return by, n, reps
}

// wakeCalls is the store calls of one labeled wake.
type wakeCalls struct {
	label string
	calls []call
}

// plainWakes runs scenario (a): two plain message turns of one session,
// each woken by a cold instance built with opts.
func plainWakes(t *testing.T, opts ...thread.StorageOption) []wakeCalls {
	t.Helper()
	def := must(thread.Define("plain", core.New(wefttest.Script(wefttest.Say("hello"), wefttest.Say("again")))))
	f := newFleet(t, def)
	f.opts = opts
	s := f.front.Session(thread.SessionKey{ID: "plain-1"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	var out []wakeCalls
	for i, label := range []string{"first turn", "second turn"} {
		turn, err := s.Send(ctx, core.User(fmt.Sprintf("hi %d", i)))
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, wakeCalls{label, f.wakeCold(s.Key())})
		waitDone(t, turn)
	}
	return out
}

// toolWakes runs scenario (b): one turn with one tool call.
func toolWakes(t *testing.T) []wakeCalls {
	t.Helper()
	def := must(thread.Define("tooly", core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1", Args: `{"order":"7"}`}),
		wefttest.Say("it shipped")), lookupTool())))
	f := newFleet(t, def)
	s := f.front.Session(thread.SessionKey{ID: "tool-1"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(ctx, core.User("where is order 7"))
	if err != nil {
		t.Fatal(err)
	}
	out := []wakeCalls{{"turn", f.wakeCold(s.Key())}}
	waitDone(t, turn)
	return out
}

// subagentWakes runs scenario (c): the parent's call of a subagent (under
// MaxSubagents), the child's turn, the parent's wake that takes the
// answer; the host's Due job finds each next key.
func subagentWakes(t *testing.T) []wakeCalls {
	t.Helper()
	researcher := must(thread.Define("researcher", core.New(wefttest.Script(wefttest.Say("It shipped on Monday.")))))
	def := must(thread.Define("support", core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "research", ID: "r1", Args: `{"prompt":"order 7"}`}),
		wefttest.Say("Refund issued after research."),
	)), thread.Subagent("research", "Research an order.", researcher, thread.ToolPolicy(core.NoApproval())), thread.MaxSubagents(2)))
	f := newFleet(t, def)
	s := f.front.Session(thread.SessionKey{ID: "parent-1"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(ctx, core.User("Refund order 7."))
	if err != nil {
		t.Fatal(err)
	}
	out := []wakeCalls{{"parent calls the subagent", f.wakeCold(s.Key())}}
	keys := f.due()
	if len(keys) != 1 || keys[0] == s.Key() {
		t.Fatalf("due after the parent's wake: %v, want the child", keys)
	}
	out = append(out, wakeCalls{"child turn", f.wakeCold(keys[0])})
	keys = f.due()
	if len(keys) != 1 || keys[0] != s.Key() {
		t.Fatalf("due after the child's wake: %v, want the parent", keys)
	}
	out = append(out, wakeCalls{"parent takes the answer", f.wakeCold(s.Key())})
	if keys := f.due(); len(keys) != 0 {
		t.Fatalf("due at the end: %v", keys)
	}
	waitDone(t, turn)
	return out
}

// TestWakeStoreCalls counts the store calls of one wake in a cold Worker
// instance (new store handle, new Storage, new Worker: a queue consumer
// or function invocation), by method, on SQLite: (a) a plain message
// turn (the session's first turn and a later one), (b) a turn with one
// tool call, (c) the parent's wake that takes a subagent's answer, with
// the wakes before it (the parent's call of the subagent, the child's
// turn). It flags every read that returned what an earlier read of the
// same query in the same wake returned. TestWakeStoreCallsPinned holds
// the counts that matter.
func TestWakeStoreCalls(t *testing.T) {
	requireLive(t)
	for _, sc := range []struct {
		name string
		run  func(*testing.T) []wakeCalls
	}{
		{"a/plain message", func(t *testing.T) []wakeCalls { return plainWakes(t) }},
		{"b/one tool call", toolWakes},
		{"c/subagent answer", subagentWakes},
	} {
		t.Run(sc.name, func(t *testing.T) {
			for _, w := range sc.run(t) {
				report(t, w.label, w.calls)
			}
		})
	}
}

// count returns how many of cs are of method and, when args is not
// empty, have args starting with it.
func count(cs []call, method, args string) int {
	n := 0
	for _, c := range cs {
		if c.method == method && strings.HasPrefix(c.args, args) {
			n++
		}
	}
	return n
}

// TestWakeStoreCallsPinned holds a cold Worker instance's store calls
// that matter, without JOURNAL_MEASURE: the Stats of a wake of (a) a
// plain message turn and (c) each wake of a subagent call, and, for a
// session larger than the Storage's cache budget, exactly one Read of
// the journal per wake (the wake reads and folds the session once, under
// its lease: nothing before the claim).
func TestWakeStoreCallsPinned(t *testing.T) {
	stats := map[string]int{
		"first turn": 7, "second turn": 7,
		"parent calls the subagent": 9, "child turn": 7, "parent takes the answer": 7,
	}
	check := func(t *testing.T, ws []wakeCalls) {
		t.Helper()
		for _, w := range ws {
			if got := count(w.calls, "Stat", ""); got != stats[w.label] {
				by, _ := byMethod(w.calls)
				t.Errorf("%s: %d Stats, want %d [%s]", w.label, got, stats[w.label], by)
			}
		}
	}
	t.Run("a/plain message", func(t *testing.T) { check(t, plainWakes(t)) })
	t.Run("c/subagent answer", func(t *testing.T) { check(t, subagentWakes(t)) })
	t.Run("session over the cache budget", func(t *testing.T) {
		for _, w := range plainWakes(t, thread.CacheBytes(1)) {
			if reads, whole := count(w.calls, "Read", ""), count(w.calls, "Read", "/plain-1 after=0 "); reads != 1 || whole != 1 {
				by, _ := byMethod(w.calls)
				t.Errorf("%s: %d Reads, %d of them from seq 0; want one, of the whole journal [%s]", w.label, reads, whole, by)
			}
		}
	})
}

// waitDone waits for turn to end answered.
func waitDone(t *testing.T, turn *thread.Turn) {
	t.Helper()
	c, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	res, err := turn.Wait(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("turn ended %s: %q", res.State, res.Run.Text())
}

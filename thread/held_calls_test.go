package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/wefttest"
)

// faultStore asks fault, when set, before each create, append, offer,
// release and inbox read: an error is the call's answer, and nothing is stored.
type faultStore struct {
	journal.Store
	mu    sync.Mutex
	fault func(op string, b journal.Batch) error
}

func (s *faultStore) set(f func(op string, b journal.Batch) error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fault = f
}

func (s *faultStore) ask(op string, b journal.Batch) error {
	s.mu.Lock()
	f := s.fault
	s.mu.Unlock()
	if f == nil {
		return nil
	}
	return f(op, b) // unlocked: f may offer a row itself
}

func (s *faultStore) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	if err := s.ask("append", b); err != nil {
		return nil, time.Time{}, err
	}
	return s.Store.Append(ctx, k, c, b)
}

func (s *faultStore) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	if err := s.ask("create", journal.Batch{}); err != nil {
		return journal.Header{}, err
	}
	return s.Store.Create(ctx, h)
}

func (s *faultStore) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	op := "inbox"
	if k.ID != "stop" { // stopRig's session
		op = "child inbox"
	}
	if err := s.ask(op, journal.Batch{}); err != nil {
		return nil, err
	}
	return s.Store.Inbox(ctx, k, limit)
}

func (s *faultStore) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	if err := s.ask("offer", journal.Batch{}); err != nil {
		return journal.InboxRow{}, err
	}
	return s.Store.Offer(ctx, k, m)
}

func (s *faultStore) Release(ctx context.Context, k journal.SessionKey, token string, wake time.Time) error {
	if err := s.ask("release", journal.Batch{}); err != nil {
		return err
	}
	return s.Store.Release(ctx, k, token, wake)
}

// finish wakes the session until its turn has ended, the lease of a wake
// that died run out before the next.
func (r *stopRig) finish(t *testing.T) {
	t.Helper()
	for range 40 {
		ended := slices.ContainsFunc(records(t, r.back.Session(r.k)), func(e journal.StoredRecord) bool {
			return e.Kind == journal.KindTurn && e.Phase == journal.PhaseEnd
		})
		if ended {
			return
		}
		r.clock.Advance(2 * thread.DefaultLeaseTTL)
		due, err := r.w.Due(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range due {
			_, _ = r.w.Wake(t.Context(), k) // a failed wake is followed by the next
		}
		as, _ := r.back.Session(r.k).ToolApprovals(t.Context()) // it reads the inbox too, and may be the read that fails
		for _, a := range as {
			_ = r.back.ToolApproval(a.ID).Approve(t.Context()) // refused if a cancel closed it
		}
	}
	t.Fatal("the turn has not ended after 40 wakes")
}

// ran is how often each call started, those the test has read included.
func (r *stopRig) ran(read ...string) map[string]int {
	n := map[string]int{}
	for _, id := range read {
		n[id]++
	}
	for len(r.started) > 0 {
		n[<-r.started]++
	}
	return n
}

// The result of a call that ended is stored before the messages that
// wait, also when the next call was held back behind it: a process that
// dies after that append loses no answer.
func TestResultStoredBeforeWaitingSteers(t *testing.T) {
	gone := errors.New("the process is gone")
	for _, c := range []struct {
		name  string
		topts []core.ToolOption
		aopts []core.Option
	}{
		{"Sequential", []core.ToolOption{core.Sequential()}, nil},
		{"Parallelism(1)", nil, []core.Option{core.Parallelism(1)}},
	} {
		for appends := range 5 {
			t.Run(fmt.Sprintf("%s/dies after %d appends", c.name, appends), func(t *testing.T) {
				clock := newFakeClock()
				js := &faultStore{Store: memstore.New(clock.Now)}
				r := newStopRig(t, js, clock, 3, c.topts, c.aopts...)
				woke := r.wake(t.Context())
				first := <-r.started
				for i := range 3 {
					if err := r.front.Session(r.k).Turn(r.turn.ID()).Steer(t.Context(), core.User(fmt.Sprint("steer ", i))); err != nil {
						t.Fatal(err)
					}
				}
				left, dead := appends, false
				js.set(func(op string, _ journal.Batch) error {
					if op == "append" {
						dead = dead || left == 0
						left--
					}
					if dead {
						return gone
					}
					return nil
				})
				close(r.release)
				if err := <-woke; !errors.Is(err, gone) {
					t.Fatalf("Wake = %v, want the store's error", err)
				}
				js.set(nil)
				r.finish(t)
				ran := r.ran(first)
				want := journal.ToolOK
				if appends == 0 { // its result was never stored
					want = journal.ToolUnknown
				}
				res := results(t, r.back.Session(r.k))
				if got := res["c1"]; ran["c1"] != 1 || len(got) != 1 || got[0].Status != want {
					t.Fatalf("c1 ran %d times and is %+v, want once and %s", ran["c1"], got, want)
				}
				for id, rs := range res {
					if ran[id] == 0 && rs[0].Status == journal.ToolUnknown {
						t.Errorf("%s never ran and is %+v", id, rs)
					}
				}
			})
		}
	}
}

// One inbox read of a turn fails, each in its turn: no call that never
// ran ends unknown, and the turn is answered by the wakes that follow.
func TestFailedInboxReadLeavesNoCallUnknown(t *testing.T) {
	busy := errors.New("disk busy")
	for _, c := range []struct {
		name  string
		calls int
		topts []core.ToolOption
		aopts []core.Option
	}{
		{"one", 1, nil, nil},
		{"together", 3, nil, nil},
		{"Sequential", 3, []core.ToolOption{core.Sequential()}, nil},
		{"Parallelism(1)", 3, nil, []core.Option{core.Parallelism(1)}},
		{"Parallelism(2)", 5, nil, []core.Option{core.Parallelism(2)}},
	} {
		t.Run(c.name, func(t *testing.T) {
			failed := 0
			for at := 1; ; at++ {
				clock := newFakeClock()
				js := &faultStore{Store: memstore.New(clock.Now)}
				r := newStopRig(t, js, clock, c.calls, c.topts, c.aopts...)
				close(r.release)
				n := 0
				js.set(func(op string, _ journal.Batch) error {
					if op != "inbox" {
						return nil
					}
					if n++; n == at {
						return busy
					}
					return nil
				})
				r.finish(t)
				js.set(nil)
				if n < at {
					break // every read has failed once
				}
				failed++
				ran := r.ran()
				for id, rs := range results(t, r.back.Session(r.k)) {
					if ran[id] != 1 || len(rs) != 1 || rs[0].Status != journal.ToolOK {
						t.Errorf("read %d failed: %s ran %d times and is %+v, want once and ok", at, id, ran[id], rs)
					}
				}
			}
			if failed < 5 {
				t.Fatalf("only %d reads failed", failed)
			}
		})
	}
}

// Calls whose started mark is stored beside calls and children that wait,
// also of an earlier step: one inbox read fails, or a cancel lands before
// it, each read in its turn. No call that never ran ends unknown, and
// none runs twice.
func TestNoMarkedCallIsLeftUnknown(t *testing.T) {
	call := func(id, name string) wefttest.Call {
		if name == "kid" || name == "later" {
			return wefttest.Call{ID: id, Name: name, Args: `{"prompt":"x"}`}
		}
		return wefttest.Call{ID: id, Name: name, Args: `{}`}
	}
	kids := []wefttest.Call{call("h1", "later"), call("h2", "later")}
	for name, steps := range map[string][][]wefttest.Call{
		"call and child":                   {{call("c1", "slow"), call("h1", "kid")}},
		"call and two children in a row":   {{call("c1", "slow"), call("h1", "kid"), call("h2", "kid")}},
		"call and two async children":      {{call("c1", "slow"), call("h1", "later"), call("h2", "later")}},
		"async children, then a call":      {kids, {call("c1", "slow")}},
		"async children, then three calls": {kids, {call("c1", "slow"), call("c2", "slow"), call("c3", "slow")}},
		"async children, then an approval": {kids, {call("c1", "slow"), call("c2", "ask")}},
		"call and approval":                {{call("c1", "slow"), call("c2", "ask")}},
		"all kinds":                        {{call("c1", "slow"), call("c2", "seq"), call("c3", "ask"), call("h1", "kid")}},
	} {
		for _, stop := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stop=%v", name, stop), func(t *testing.T) {
				at := 1
				for ; mixedCalls(t, steps, at, stop); at++ {
				}
				if at < 8 {
					t.Fatalf("only %d reads", at-1)
				}
			})
		}
	}
}

// mixedCalls runs a turn of steps in which inbox read number at fails or,
// with stop, finds a cancel. It is false when there was no such read.
func mixedCalls(t *testing.T, steps [][]wefttest.Call, at int, stop bool) bool {
	t.Helper()
	ctx := t.Context()
	clock := newFakeClock()
	js := &faultStore{Store: memstore.New(clock.Now)}
	r := &stopRig{js: js, clock: clock, k: thread.SessionKey{ID: "stop"}, started: make(chan string, 20)}
	r.back = over(t, js, thread.WithClock(clock))
	tool := func(name string, opts ...core.ToolOption) *core.ToolDef {
		return core.Tool(name, "Work.", func(ctx context.Context, _ struct{}) (string, error) {
			c, _ := core.CallFromContext(ctx)
			r.started <- c.CallID
			return "done", nil
		}, opts...)
	}
	kid := mustDefineAs(t, "kid", core.New(perRequest(func(wefttest.Request) wefttest.Step { return wefttest.Say("found") }), core.Name("kid")))
	model := perRequest(func(q wefttest.Request) wefttest.Step {
		b, err := json.Marshal(q.Messages)
		if err != nil {
			t.Error(err)
		}
		for _, step := range steps {
			if !strings.Contains(string(b), `"`+step[0].ID+`"`) {
				return wefttest.ToolCalls(step...)
			}
		}
		return wefttest.Say("next")
	})
	def := mustDefine(t, core.New(model, core.Name("parent"), tool("slow", core.NoApproval()),
		tool("seq", core.NoApproval(), core.Sequential()), tool("ask", core.RequireApproval())),
		thread.MaxSubagents(1),
		thread.Subagent("kid", "Ask.", kid, thread.ToolPolicy(core.NoApproval())),
		thread.Subagent("later", "Ask.", kid, thread.ToolPolicy(core.NoApproval()), thread.Async()))
	r.w = mustWorker(t, r.back, def)
	s := r.back.Session(r.k)
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	reads := 0
	js.set(func(op string, _ journal.Batch) error {
		if !strings.HasSuffix(op, "inbox") {
			return nil
		}
		if reads++; reads != at {
			return nil
		}
		if stop {
			_ = turn.Cancel(ctx) // refused once the turn has ended
			return nil
		}
		return errors.New("disk busy")
	})
	// The session's own wake first and alone: an async child keeps its slot.
	_, _ = r.w.Wake(ctx, r.k)
	r.finish(t)
	js.set(nil)
	ran := r.ran()
	for id, rs := range results(t, s) {
		if id[0] != 'c' {
			continue
		}
		if ran[id] > 1 {
			t.Errorf("read %d: %s ran %d times", at, id, ran[id])
		}
		for _, x := range applied(rs) {
			if ran[id] == 0 && x.Status == journal.ToolUnknown || !stop && x.Status != journal.ToolOK {
				t.Errorf("read %d: %s ran %d times and is %+v", at, id, ran[id], x)
			}
		}
	}
	return reads >= at
}

// perRequest is a model that answers each request by fn, whatever came before.
type perRequest func(wefttest.Request) wefttest.Step

func (perRequest) Info() core.ModelInfo {
	return core.ModelInfo{Provider: "wefttest", Name: "script"}
}

func (fn perRequest) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return wefttest.Script(wefttest.Respond(fn)).Stream(ctx, req)
}

// A look for a stop that fails beside a call that runs holds back no
// call: the next one starts at once, inside its own deadline.
func TestFailedLookBesideALongCall(t *testing.T) {
	third := make(chan struct{})
	r, quickRan := newLongRig(t, func() error { // ends only once the call behind the first has started
		select {
		case <-third:
			return nil
		case <-time.After(20 * time.Second):
			return errors.New("the third call was held back")
		}
	}, third)
	failed := false
	r.js.(*faultStore).set(func(op string, _ journal.Batch) error {
		if op == "inbox" && quickRan.Load() == 1 && !failed {
			failed = true
			return errors.New("disk busy")
		}
		return nil
	})
	if err := <-r.wake(t.Context()); err != nil {
		t.Fatal(err)
	}
	res := results(t, r.back.Session(r.k))
	for _, id := range []string{"c1", "c2", "c3"} {
		if rs := res[id]; len(rs) != 1 || rs[0].Status != journal.ToolOK {
			t.Errorf("%s = %+v, want one ok", id, rs)
		}
	}
}

// A cancel before each read of the same turn: the calls that ran are ok,
// the others canceled.
func TestStopBesideALongCall(t *testing.T) {
	for at := 1; ; at++ {
		r, _ := newLongRig(t, func() error { time.Sleep(5 * time.Millisecond); return nil }, make(chan struct{}))
		var reads atomic.Int32
		r.js.(*faultStore).set(func(op string, _ journal.Batch) error {
			if op == "inbox" && int(reads.Add(1)) == at {
				_ = r.turn.Cancel(t.Context()) // refused once the turn has ended
			}
			return nil
		})
		r.finish(t)
		if int(reads.Load()) < at {
			if at < 8 {
				t.Fatalf("only %d reads", at-1)
			}
			return
		}
		ran := r.ran()
		for id, rs := range results(t, r.back.Session(r.k)) {
			want := journal.ToolCanceled
			if ran[id] == 1 {
				want = journal.ToolOK
			}
			if ran[id] > 1 || len(rs) != 1 || rs[0].Status != want {
				t.Errorf("read %d: %s ran %d times and is %+v, want one %s", at, id, ran[id], rs, want)
			}
		}
	}
}

// A stop the wake has read starts nothing any more, also when the read
// after that one fails: no call and no child, whatever still ran when the
// stop was found.
func TestSeenStopStartsNothing(t *testing.T) {
	for _, c := range []struct {
		name string
		step []wefttest.Call
	}{
		{"calls", []wefttest.Call{{ID: "c1", Name: "quick", Args: `{}`}, {ID: "c2", Name: "long", Args: `{}`}, {ID: "c3", Name: "quick", Args: `{}`}, {ID: "c4", Name: "quick", Args: `{}`}}},
		{"a child", []wefttest.Call{{ID: "c1", Name: "quick", Args: `{}`}, {ID: "c2", Name: "long", Args: `{}`}, {ID: "h1", Name: "kid", Args: `{"prompt":"x"}`}, {ID: "h2", Name: "kid", Args: `{"prompt":"x"}`}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			for at := 1; ; at++ {
				ctx := t.Context()
				clock := newFakeClock()
				js := &faultStore{Store: memstore.New(clock.Now)}
				r := &stopRig{js: js, clock: clock, k: thread.SessionKey{ID: "stop"}}
				r.back = over(t, js, thread.WithClock(clock))
				answered := make(chan struct{}) // the first child has its answer
				quick := core.Tool("quick", "Work.", func(ctx context.Context, _ struct{}) (string, error) {
					if c, _ := core.CallFromContext(ctx); c.CallID == "c1" {
						defer close(answered)
						due, err := r.w.Due(ctx)
						if err != nil {
							return "", err
						}
						for _, k := range due {
							if k != r.k {
								_, _ = r.w.Wake(ctx, k)
							}
						}
					}
					return "done", nil
				}, core.NoApproval())
				long := core.Tool("long", "Take a while.", func(context.Context, struct{}) (string, error) {
					<-answered
					time.Sleep(10 * time.Millisecond) // the wake looks while this runs
					return "done", nil
				}, core.NoApproval())
				kid := mustDefineAs(t, "kid", core.New(perRequest(func(wefttest.Request) wefttest.Step { return wefttest.Say("found") }), core.Name("kid")))
				def := mustDefine(t, core.New(wefttest.Script(wefttest.ToolCalls(c.step...), wefttest.Say("next"), wefttest.Say("next")),
					core.Name("parent"), quick, long, core.Parallelism(2)),
					thread.MaxSubagents(1), thread.Subagent("kid", "Ask.", kid, thread.ToolPolicy(core.NoApproval())))
				r.w = mustWorker(t, r.back, def)
				s := r.back.Session(r.k)
				if _, err := s.Start(ctx, def); err != nil {
					t.Fatal(err)
				}
				turn, err := s.Send(ctx, core.User("go"))
				if err != nil {
					t.Fatal(err)
				}
				other := over(t, js.Store, thread.WithClock(clock), thread.ExternalWorkers()).Session(r.k)
				var mu sync.Mutex
				reads, open := 0, true
				var after []string
				js.set(func(op string, b journal.Batch) error {
					mu.Lock()
					defer mu.Unlock()
					switch op {
					case "inbox":
						reads++
						if reads == at {
							open = other.Turn(turn.ID()).Cancel(ctx) == nil // this read finds it
						}
						if reads == at+1 {
							return errors.New("disk busy")
						}
					case "create":
						if reads >= at {
							after = append(after, "a child")
						}
					case "append":
						if reads >= at && slices.ContainsFunc(b.Records, func(rec journal.Record) bool { return rec.Kind == journal.KindStarted }) {
							after = append(after, "a call")
						}
					}
					return nil
				})
				r.finish(t)
				js.set(nil)
				if reads < at || !open {
					if at < 8 {
						t.Fatalf("only %d reads", at-1)
					}
					return
				}
				if len(after) > 0 {
					t.Errorf("read %d found the stop, and then started: %v", at, after)
				}
			}
		})
	}
}

// A stop that was seen and is gone when the inbox is read holds nothing
// back: the calls run and the turn is answered, in one wake.
func TestSeenStopThatIsGone(t *testing.T) {
	r, _ := newLongRig(t, func() error { time.Sleep(5 * time.Millisecond); return nil }, make(chan struct{}))
	js := &goneStop{Store: r.js}
	r.back = over(t, js, thread.WithClock(r.clock))
	r.w = mustWorker(t, r.back, r.def)
	js.turn = r.turn.ID()
	if err := <-r.wake(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.turn.Wait(t.Context()); err != nil || !js.shown.Load() {
		t.Fatalf("Wait = %v (a stop was shown: %v), want the answer", err, js.shown.Load())
	}
	if ran := r.ran(); ran["c1"] != 1 || ran["c2"] != 1 || ran["c3"] != 1 {
		t.Fatalf("ran %v, want each call once", ran)
	}
}

// goneStop shows a cancel of turn in the first inbox read after a tool
// result is stored, and in no other.
type goneStop struct {
	journal.Store
	turn   string
	result atomic.Bool
	shown  atomic.Bool
}

func (g *goneStop) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	seqs, at, err := g.Store.Append(ctx, k, c, b)
	for _, rec := range b.Records {
		if rec.Kind == journal.KindTool && rec.Phase == journal.PhaseResult {
			g.result.Store(true)
		}
	}
	return seqs, at, err
}

func (g *goneStop) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	rows, err := g.Store.Inbox(ctx, k, limit)
	if err == nil && g.result.Load() && g.shown.CompareAndSwap(false, true) {
		var cancel journal.InboxRow
		cancel.Seq, cancel.Kind, cancel.Target = 1<<40, journal.OfferCancel, g.turn
		rows = append(slices.Clone(rows), cancel)
	}
	return rows, err
}

// newLongRig is a session of one turn that asks for a quick call, one
// that runs long, and a quick one that Parallelism(2) holds back; third is
// closed when that one runs.
func newLongRig(t *testing.T, long func() error, third chan struct{}) (*stopRig, *atomic.Int32) {
	t.Helper()
	clock := newFakeClock()
	js := &faultStore{Store: memstore.New(clock.Now)}
	r := &stopRig{js: js, clock: clock, k: thread.SessionKey{ID: "stop"}, started: make(chan string, 9)}
	r.back = over(t, js, thread.WithClock(clock))
	quickRan := new(atomic.Int32)
	tool := func(name string, run func() error) *core.ToolDef {
		return core.Tool(name, "Work.", func(ctx context.Context, _ struct{}) (string, error) {
			c, _ := core.CallFromContext(ctx)
			r.started <- c.CallID
			return "done", run()
		}, core.NoApproval())
	}
	quick := tool("quick", func() error {
		if quickRan.Add(1) == 2 {
			close(third)
		}
		return nil
	})
	def := mustDefine(t, core.New(wefttest.Script(wefttest.ToolCalls(
		wefttest.Call{ID: "c1", Name: "quick", Args: `{}`},
		wefttest.Call{ID: "c2", Name: "long", Args: `{}`},
		wefttest.Call{ID: "c3", Name: "quick", Args: `{}`}), wefttest.Say("next")), core.Name("long"), quick, tool("long", long), core.Parallelism(2)))
	r.w, r.def = mustWorker(t, r.back, def), def
	s := r.back.Session(r.k)
	if _, err := s.Start(t.Context(), def); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(t.Context(), core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	r.turn = turn
	return r, quickRan
}

// A cancel that lands while the result of a finished call is being stored
// holds back the next call too.
func TestStopWhileResultIsStored(t *testing.T) {
	clock := newFakeClock()
	js := &faultStore{Store: memstore.New(clock.Now)}
	r := newStopRig(t, js, clock, 3, []core.ToolOption{core.Sequential()})
	canceled := false
	js.set(func(op string, b journal.Batch) error {
		if canceled || op != "append" || !slices.ContainsFunc(b.Records, func(rec journal.Record) bool {
			return rec.Kind == journal.KindTool && rec.Phase == journal.PhaseResult
		}) {
			return nil
		}
		canceled = true
		return r.front.Session(r.k).Turn(r.turn.ID()).Cancel(t.Context())
	})
	close(r.release)
	if err := <-r.wake(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.turn.Wait(t.Context()); !errors.Is(err, thread.ErrCanceled) {
		t.Fatalf("Wait = %v, want ErrCanceled", err)
	}
	var got []string
	res := results(t, r.back.Session(r.k))
	for _, id := range []string{"c1", "c2", "c3"} {
		for _, x := range res[id] {
			got = append(got, id+" "+x.Status)
		}
	}
	if s := strings.Join(got, ", "); s != "c1 ok, c2 canceled, c3 canceled" || r.startedN.Load() != 1 {
		t.Fatalf("%d calls started, results %s", r.startedN.Load(), s)
	}
}

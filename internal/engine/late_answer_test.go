package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"log/slog"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
)

// brokenStore refuses every Append, or every Offer, while told to.
type brokenStore struct {
	journal.Store
	noAppend, noOffer atomic.Bool
}

var errBroken = errors.New("the store is away")

func (s *brokenStore) Append(cx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	if s.noAppend.Load() {
		return nil, time.Time{}, errBroken
	}
	return s.Store.Append(cx, k, c, b)
}

func (s *brokenStore) Offer(cx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	if s.noOffer.Load() {
		return journal.InboxRow{}, errBroken
	}
	return s.Store.Offer(cx, k, m)
}

// lateCall is a call of the tool pay whose handler outlives its deadline
// in a wake that fails before it recorded the call `unknown`.
type lateCall struct {
	*env
	store   *brokenStore
	tool    Tool
	runs    atomic.Int32
	keys    [2]string     // the key of the first two runs
	answer  chan struct{} // closed: the first run answers "receipt 1"
	offered chan struct{} // its answer reached the inbox
}

func newLateCall(t *testing.T, class string, reconcile func(context.Context, ToolCall) (bool, json.RawMessage, error)) *lateCall {
	c := &lateCall{env: newEnvOn(t, "memory"), answer: make(chan struct{}), offered: make(chan struct{}, 1)}
	c.store = &brokenStore{Store: c.env.store}
	c.offer("msg1", "pay")
	entered := make(chan struct{})
	c.tool = Tool{Name: "pay", Class: class, Schema: []byte(`{"type":"object"}`), Timeout: time.Second, Reconcile: reconcile,
		Run: func(_ context.Context, call ToolCall) (json.RawMessage, error) {
			n := c.runs.Add(1)
			if n <= 2 {
				c.keys[n-1] = call.Key
			}
			if n > 1 {
				return json.RawMessage(`"receipt 2"`), nil
			}
			close(entered)
			<-c.answer // ignores its context
			return json.RawMessage(`"receipt 1"`), nil
		}}
	w := c.worker()
	w.Store = c.store
	w.LateAnswer = func() { c.offered <- struct{}{} }
	errc := make(chan error, 1)
	go func() { errc <- w.Wake(ctx, c.k) }()
	recv(t, entered, "the handler")
	c.store.noAppend.Store(true)
	c.clk.Add(time.Second)
	if err := recv(t, errc, "the wake"); !errors.Is(err, errBroken) {
		t.Fatalf("the wake = %v, want the store's error", err)
	}
	return c
}

func (c *lateCall) worker() Worker {
	w := c.env.worker([]Tool{c.tool}, nil)
	w.Model = modelFunc(func(_ context.Context, req Request) (Response, error) {
		if len(toolResults(req.Transcript)) > 0 {
			return Say("done"), nil
		}
		return CallTools(Call{ID: "c1", Name: "pay", Args: json.RawMessage(`{}`)}), nil
	})
	return w
}

// next is the next worker's wake, once the lost wake's lease has lapsed.
func (c *lateCall) next() {
	c.t.Helper()
	c.clk.Add(2 * ttl)
	c.wakeOK(c.worker())
}

// returns lets the first run answer and waits until its answer is offered.
func (c *lateCall) returns() {
	c.t.Helper()
	close(c.answer)
	recv(c.t, c.offered, "the late answer")
}

// want checks the call's result, that the turn ended, and the runs.
func (c *lateCall) want(status, text string, runs int32) {
	c.t.Helper()
	s := c.fold()
	r, ok := stepByName(c.t, s, "pay").Settled()
	if !ok || r.Status != status || !strings.Contains(string(r.Payload), text) {
		c.t.Fatalf("pay %+v (%s), want %s with %q", r, r.Payload, status, text)
	}
	if n := c.runs.Load(); n != runs || !s.Turn().Ended {
		c.t.Fatalf("%d runs, want %d; the turn %+v", n, runs, s.Turn())
	}
}

// A wake that fails between a call's deadline and the record of its
// `unknown` leaves the call to the next wake, and the inbox to the
// handler: its answer is applied whenever it comes, and with none the
// next wake settles the call by its class. No call without a key, and
// none whose Reconcile found its effect, runs twice.
func TestLateAnswerAfterAFailedWake(t *testing.T) {
	ask := func(found bool) func(context.Context, ToolCall) (bool, json.RawMessage, error) {
		return func(context.Context, ToolCall) (bool, json.RawMessage, error) {
			return found, json.RawMessage(`"found"`), nil
		}
	}
	for _, class := range []string{journal.ClassNever, journal.ClassKeyed} {
		t.Run(class+" answers before the next wake", func(t *testing.T) {
			c := newLateCall(t, class, nil)
			c.returns()
			c.next()
			c.want(journal.ToolOK, "receipt 1", 1)
		})
	}
	t.Run("never answers after the next wake", func(t *testing.T) {
		c := newLateCall(t, journal.ClassNever, nil)
		c.next()
		c.want(journal.ToolUnknown, "", 1) // and so it stays if no answer comes
		c.returns()
		c.next()
		c.want(journal.ToolOK, "receipt 1", 1)
	})
	t.Run("keyed answers after the next wake", func(t *testing.T) {
		c := newLateCall(t, journal.ClassKeyed, nil)
		c.next()
		c.want(journal.ToolOK, "receipt 2", 2)
		if c.keys[0] == "" || c.keys[0] != c.keys[1] {
			t.Fatalf("the keys %q, want one key twice", c.keys)
		}
		c.returns()
		c.next()
		c.want(journal.ToolOK, "receipt 2", 2)
	})
	t.Run("reconcile finds it", func(t *testing.T) {
		c := newLateCall(t, journal.ClassNever, ask(true))
		c.next()
		c.want(journal.ToolOK, "found", 1)
		c.returns()
		c.next()
		c.want(journal.ToolOK, "found", 1)
	})
	t.Run("reconcile is not asked once it answered", func(t *testing.T) {
		c := newLateCall(t, journal.ClassNever, ask(false))
		c.returns()
		c.next()
		c.want(journal.ToolOK, "receipt 1", 1)
	})
	t.Run("safe", func(t *testing.T) {
		c := newLateCall(t, journal.ClassSafe, nil)
		c.next()
		c.want(journal.ToolError, "timed out", 1)
		close(c.answer)
	})
}

// lineWriter sends each log line.
type lineWriter chan string

func (w lineWriter) Write(b []byte) (int, error) { w <- string(b); return len(b), nil }

// An answer the store does not confirm is logged with the session, the
// step and the tool, and not the answer. Not parallel: it swaps slog's
// default logger.
func TestUnconfirmedLateAnswerIsLogged(t *testing.T) {
	lines := make(lineWriter, 16)
	// SetDefault points package log at the handler as well, and does not
	// take that back: a later test's warnings would fill the channel.
	old, out, flags := slog.Default(), log.Writer(), log.Flags()
	slog.SetDefault(slog.New(slog.NewTextHandler(lines, nil)))
	t.Cleanup(func() { slog.SetDefault(old); log.SetOutput(out); log.SetFlags(flags) })
	c := newLateCall(t, journal.ClassNever, nil)
	c.store.noOffer.Store(true)
	close(c.answer)
	line := recv(t, lines, "the warning")
	for _, want := range []string{"level=WARN", "session=ns~s1", "step=" + stepByName(t, c.fold(), "pay").Step, "tool=pay", "may be lost", errBroken.Error()} {
		if !strings.Contains(line, want) {
			t.Errorf("the warning lacks %q: %s", want, line)
		}
	}
	if strings.Contains(line, "receipt") {
		t.Errorf("the warning holds the answer: %s", line)
	}
	c.next()
	c.want(journal.ToolUnknown, "", 1)
}

// roomless refuses the first append of a tool's result with the
// segment_records cap, as a row that took the last room makes a store do.
type roomless struct {
	journal.Store
	refused atomic.Bool
}

func (s *roomless) Append(cx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	if b.Records[0].Kind == journal.KindTool && b.Records[0].Phase == journal.PhaseResult && s.refused.CompareAndSwap(false, true) {
		return nil, time.Time{}, journal.CapSegmentRecords.Check(int64(journal.CapSegmentRecords.Limit()) + 1)
	}
	return s.Store.Append(cx, k, c, b)
}

// The wake folds its state again while handlers run: they read none of it
// (a check for the race detector).
func TestHandlersReadNoWakeState(t *testing.T) {
	for range 20 {
		e := newEnvOn(t, "memory")
		e.offer("msg1", "go")
		tool := func(name string) Tool {
			return Tool{Name: name, Class: journal.ClassNever, Schema: []byte(`{"type":"object"}`),
				Run: func(context.Context, ToolCall) (json.RawMessage, error) { return json.RawMessage(`"ok"`), nil }}
		}
		w := e.worker([]Tool{tool("a"), tool("b")}, nil)
		w.Store = &roomless{Store: e.store}
		w.Model = modelFunc(func(_ context.Context, req Request) (Response, error) {
			if len(toolResults(req.Transcript)) > 0 {
				return Say("done"), nil
			}
			return CallTools(Call{ID: "c1", Name: "a", Args: json.RawMessage(`{}`)}, Call{ID: "c2", Name: "b", Args: json.RawMessage(`{}`)}), nil
		})
		e.wakeOK(w)
		s := e.fold()
		if !w.Store.(*roomless).refused.Load() || !s.Turn().Ended {
			t.Fatal("no append was refused, or the turn did not end")
		}
	}
}

// A person's cancel, and the host's shutdown, end a wake whose handler is
// past its deadline without waiting for it; the answer still reaches the
// session's inbox, and then nothing of the call is left running.
func TestCancelBeforeALateAnswer(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		e, before := newEnvOn(t, "memory"), runs()
		e.offer("msg1", "pay")
		entered, answer, offered := make(chan struct{}), make(chan struct{}), make(chan struct{}, 1)
		w := e.worker([]Tool{{Name: "pay", Class: journal.ClassNever, Schema: []byte(`{"type":"object"}`), Timeout: time.Second,
			Run: func(context.Context, ToolCall) (json.RawMessage, error) {
				close(entered)
				<-answer
				return json.RawMessage(`"receipt"`), nil
			}}}, nil)
		asked := make(chan struct{}, 1)
		w.LateAnswer = func() { offered <- struct{}{} }
		w.Model = modelFunc(func(cx context.Context, req Request) (Response, error) {
			if len(toolResults(req.Transcript)) == 0 {
				return CallTools(Call{ID: "c1", Name: "pay", Args: json.RawMessage(`{}`)}), nil
			}
			asked <- struct{}{} // the call is recorded `unknown`, its handler still runs
			if shutdown {
				<-cx.Done()
				return Response{}, cx.Err()
			}
			return Say("done"), nil
		})
		host, stop := context.WithCancel(ctx)
		defer stop()
		errc := make(chan error, 1)
		go func() { errc <- w.Wake(host, e.k) }()
		recv(t, entered, "the handler")
		if !shutdown {
			e.cancel("stop")
		}
		e.clk.Add(time.Second)
		if shutdown {
			recv(t, asked, "the model call after the deadline")
			stop()
		}
		if err := recv(t, errc, "the wake"); err != nil && !shutdown {
			t.Fatal(err)
		}
		close(answer)
		recv(t, offered, "the late answer")
		if rows := e.inbox(); len(rows) != 1 || rows[0].Kind != RowToolResult {
			t.Errorf("shutdown %v: the inbox %+v, want the late answer", shutdown, rows)
		}
		for end := time.Now().Add(30 * time.Second); runs() > before; time.Sleep(time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("shutdown %v: a goroutine of the call is left", shutdown)
			}
		}
	}
}

// runs counts the goroutines that run a call or wait for its late answer.
func runs() int {
	b := make([]byte, 4<<20)
	return strings.Count(string(b[:runtime.Stack(b, true)]), "engine.run.")
}

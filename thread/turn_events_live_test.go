package thread_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// streamed scripts a model step that streams parts as text deltas, one
// per part, then stops.
func streamed(parts ...string) wefttest.Step {
	evs := make([]core.ModelEvent, 0, len(parts)+1)
	for _, p := range parts {
		evs = append(evs, core.ModelTextDelta{Text: p})
	}
	return wefttest.Raw(append(evs, core.ModelFinish{Reason: core.StopEndTurn, Usage: core.Usage{InputTokens: 10, OutputTokens: 5}})...)
}

// listening returns the channel that receives once each time a reader
// of a turn on s has read all there is and is about to wait: once it
// has, it is listening for the turn's live events.
func listening(s *thread.Session) <-chan struct{} {
	c := make(chan struct{}, 1)
	thread.SetTestHookWaiting(s, func() {
		select {
		case c <- struct{}{}:
		default:
		}
	})
	return c
}

// collectEvents receives the events of a follow until it ends, failing the
// test on an error or past the guard.
func collectEvents(t *testing.T, got <-chan thread.TurnEvent, done <-chan error) []thread.TurnEvent {
	t.Helper()
	var out []thread.TurnEvent
	timeout := time.After(guard)
	for {
		select {
		case ev := <-got:
			out = append(out, ev)
		case err := <-done:
			for {
				select {
				case ev := <-got:
					out = append(out, ev)
					continue
				default:
				}
				break
			}
			if err != nil {
				t.Fatalf("Events: %v (after %v)", err, eventKinds(out))
			}
			return out
		case <-timeout:
			t.Fatalf("the reader did not end: %v", eventKinds(out))
		}
	}
}

// split returns the events of evs with Seq 0 (live only) and those with
// a Seq (recorded).
func split(evs []thread.TurnEvent) (live, rec []thread.TurnEvent) {
	for _, ev := range evs {
		if ev.Seq == 0 {
			live = append(live, ev)
		} else {
			rec = append(rec, ev)
		}
	}
	return live, rec
}

// texts concatenates the TextDelta texts of evs.
func texts(evs []thread.TurnEvent) string {
	var b strings.Builder
	for _, ev := range evs {
		if d, ok := ev.Event.(core.TextDelta); ok {
			b.WriteString(d.Text)
		}
	}
	return b.String()
}

// A reader in the process whose Worker runs the turn, listening before
// the model is asked, gets the step's text as the model streams it: the
// deltas in order, each with Seq 0 and the turn's RunID, between the
// step's StepStart and its StepFinish, and no whole text after them.
// The deltas put together are the recorded answer.
func TestEventsStreamDeltasInTheWorkersProcess(t *testing.T) {
	ctx := context.Background()
	parts := []string{"Hel", "lo, ", "wor", "ld."}
	s := mustCreateManual(t, ctx, over(t, memstore.New(time.Now)), core.New(wefttest.Script(streamed(parts...)), core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("hi"))
	if err != nil {
		t.Fatal(err)
	}
	got, done := follow(turn.Events(ctx))
	threadtest.WaitListening(t, turn)
	wakeOK(t, s)
	evs := collectEvents(t, got, done)
	want := []string{"RunStart", "StepStart", "TextDelta", "TextDelta", "TextDelta", "TextDelta", "StepFinish", "RunFinish"}
	if k := eventKinds(evs); !reflect.DeepEqual(k, want) {
		t.Fatalf("events %v, want %v", k, want)
	}
	live, _ := split(evs)
	if len(live) != len(parts) {
		t.Fatalf("%d live events, want the %d deltas", len(live), len(parts))
	}
	for i, ev := range live {
		if d := ev.Event.(core.TextDelta); d.Text != parts[i] || d.RunID != turn.ID() {
			t.Errorf("delta %d = %+v, want %q of run %s", i, d, parts[i], turn.ID())
		}
	}
	res, err := wait(t, turn)
	if err != nil {
		t.Fatal(err)
	}
	if got := texts(evs); got != res.Text() || got != "Hello, world." || reduce(evs) != got {
		t.Errorf("deltas put together %q (the client rule: %q), answer %q, want %q", got, reduce(evs), res.Text(), "Hello, world.")
	}
}

// A reader in another process (a second Storage over the store, no
// Worker of its own) gets the recorded events alone: no delta, the
// step's text whole once its answer is recorded, no error. Its events
// are the recorded events the worker's process yields, with the same
// Seqs, plus the whole text the streaming reader got as deltas.
func TestEventsElsewhereYieldRecordsOnly(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	s := mustCreateManual(t, ctx, over(t, js), core.New(wefttest.Script(streamed("a", "b", "c")), core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("hi"))
	if err != nil {
		t.Fatal(err)
	}
	other := over(t, js).Session(s.Key())
	here, hereDone := follow(turn.Events(ctx))
	there, thereDone := follow(other.Turn(turn.ID()).Events(ctx))
	threadtest.WaitListening(t, turn)
	threadtest.WaitListening(t, other.Turn(turn.ID()))
	wakeOK(t, s)
	evsHere, evsThere := collectEvents(t, here, hereDone), collectEvents(t, there, thereDone)
	liveThere, recThere := split(evsThere)
	if len(liveThere) != 0 {
		t.Fatalf("the other process got live events %v", eventKinds(liveThere))
	}
	want := []string{"RunStart", "StepStart", "TextDelta", "StepFinish", "RunFinish"}
	if k := eventKinds(recThere); !reflect.DeepEqual(k, want) {
		t.Fatalf("the other process got %v, want %v", k, want)
	}
	if texts(recThere) != "abc" {
		t.Errorf("whole text %q, want %q", texts(recThere), "abc")
	}
	if reduce(evsHere) != "abc" || reduce(evsThere) != "abc" {
		t.Errorf("the client rule makes %q here, %q there, want %q", reduce(evsHere), reduce(evsThere), "abc")
	}
	liveHere, recHere := split(evsHere)
	if texts(liveHere) != "abc" {
		t.Errorf("the worker's process streamed %q, want %q", texts(liveHere), "abc")
	}
	var recNoText []thread.TurnEvent
	for _, ev := range recThere {
		if _, ok := ev.Event.(core.TextDelta); !ok {
			recNoText = append(recNoText, ev)
		}
	}
	if !reflect.DeepEqual(recHere, recNoText) {
		t.Errorf("recorded events here %v, there (whole text left out) %v", recHere, recNoText)
	}
}

// gateTool is a tool that reports its start on entered and answers once
// release is closed.
func gateTool() (tool *core.ToolDef, entered, release chan struct{}) {
	entered, release = make(chan struct{}, 1), make(chan struct{})
	tool = core.Tool("gate", "Wait.", func(ctx context.Context, _ struct{}) (string, error) {
		entered <- struct{}{}
		<-release
		return "open", nil
	}, core.Idempotent(), core.NoApproval())
	return tool, entered, release
}

// A reader that resumes with After mid-turn yields nothing at or below
// that Seq again, and gets the deltas of the model calls that start
// while it listens; the answered step before it is not yielded again in
// any form.
func TestEventsResumedMidTurnStreamOnlyLaterCalls(t *testing.T) {
	ctx := context.Background()
	gate, entered, release := gateTool()
	agent := core.New(wefttest.Script(
		wefttest.Raw(core.ModelTextDelta{Text: "a"}, core.ModelTextDelta{Text: "b"}, core.ModelToolCall{ID: "c1", Name: "gate", Args: []byte(`{}`)},
			core.ModelFinish{Reason: core.StopToolCalls}),
		streamed("c", "d"),
	), gate, core.Name("test-agent"))
	s := mustCreateManual(t, ctx, over(t, memstore.New(time.Now)), agent)
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	woke := make(chan error, 1)
	go func() { woke <- wakeOnce(ctx, s) }()
	<-entered
	sofar := recorded(t, s, turn.ID()) // up to the gate's ToolStart
	var last uint64
	for _, ev := range sofar {
		if _, ok := ev.Event.(core.StepFinish); ok {
			last = ev.Seq
		}
	}
	got, done := follow(turn.Events(ctx, thread.After(last)))
	threadtest.WaitListening(t, turn)
	close(release)
	if err := <-woke; err != nil {
		t.Fatal(err)
	}
	evs := collectEvents(t, got, done)
	want := []string{"ToolStart", "ToolFinish", "StepStart", "TextDelta", "TextDelta", "StepFinish", "RunFinish"}
	if k := eventKinds(evs); !reflect.DeepEqual(k, want) {
		t.Fatalf("resumed events %v, want %v", k, want)
	}
	live, rec := split(evs)
	if texts(live) != "cd" || len(live) != 2 {
		t.Errorf("live events %v (%q), want the second call's two deltas", eventKinds(live), texts(live))
	}
	for _, ev := range rec {
		if ev.Seq <= last {
			t.Errorf("event %T at Seq %d, at or below After(%d)", ev.Event, ev.Seq, last)
		}
	}
	var client reducer
	client.apply(sofar...)
	client.apply(evs...)
	if want := recordedText(t, s, turn.ID()); client.text() != want || want != "ab|cd" {
		t.Errorf("the client rule makes %q across the two reads, recorded %q, want %q", client.text(), want, "ab|cd")
	}
}

// A reader that does not read never holds the wake back, and falling
// behind costs it no error: an unpaced 10,000-delta answer runs on while
// the reader sits on its first event, its unread live events are
// dropped, and once it reads again it is given the call's output so far
// (when the call is still under way) or the step's whole text (when the
// answer is recorded), with a StepStart first; the client rule makes the
// answer of it, once.
func TestEventsSlowReaderCatchesUp(t *testing.T) {
	const n = 10000 // far past the hub's 1,024 unread events per reader
	parts := make([]string, n)
	for i := range parts {
		parts[i] = "x"
	}
	want := strings.Repeat("x", n)
	for _, midCall := range []bool{true, false} {
		ctx := context.Background()
		m := newPausing(n/2, parts...)
		if !midCall {
			m.at = n // never pauses
		}
		s := mustCreateManual(t, ctx, over(t, memstore.New(time.Now)), core.New(m, core.Name("test-agent")))
		turn, err := s.Send(ctx, core.User("go"))
		if err != nil {
			t.Fatal(err)
		}
		ready := listening(s)
		next, stop := iter.Pull2(turn.Events(ctx))
		type pulled struct {
			ev  thread.TurnEvent
			err error
			ok  bool
		}
		first := make(chan pulled, 1)
		go func() {
			ev, err, ok := next()
			first <- pulled{ev, err, ok}
		}()
		<-ready
		woke := make(chan error, 1)
		go func() { woke <- wakeOnce(ctx, s) }()
		p := <-first // the reader is in the hub and sits on this event
		if !p.ok || p.err != nil {
			t.Fatalf("first event: %v, %v", p.ok, p.err)
		}
		if midCall {
			<-m.paused // n/2 deltas streamed to nobody reading
		} else if err := <-woke; err != nil {
			t.Fatal(err)
		}
		have := []thread.TurnEvent{p.ev}
		var caughtUp int
		for {
			ev, err, ok := next()
			if !ok {
				break
			}
			if err != nil {
				t.Fatalf("midCall %v: the slow reader got %v", midCall, err)
			}
			have = append(have, ev)
			if d, ok := ev.Event.(core.TextDelta); ok && ev.Seq == 0 && len(d.Text) > 1 && caughtUp == 0 {
				caughtUp = len(d.Text)
				if midCall {
					close(m.resume)
				}
			}
		}
		stop()
		if midCall {
			if err := <-woke; err != nil {
				t.Fatal(err)
			}
			if caughtUp == 0 || caughtUp > n/2 {
				t.Errorf("caught up with %d bytes mid-call, want what streamed so far (up to %d)", caughtUp, n/2)
			}
		}
		if got := reduce(have); got != want || got != recordedText(t, s, turn.ID()) {
			t.Fatalf("midCall %v: the client rule makes %d bytes, want %d", midCall, len(got), n)
		}
		if r := thread.HubReaders(thread.StorageOf(s)); r != 0 {
			t.Errorf("%d readers left in the hub", r)
		}
	}
}

// Every reader listening gets the same events; a reader that breaks off
// mid-stream and one whose ctx ends leave the hub at once (the second
// with ctx's error as its last element), and the hub is empty once the
// readers are gone.
func TestEventsManyReadersAndLeaving(t *testing.T) {
	ctx := context.Background()
	s := mustCreateManual(t, ctx, over(t, memstore.New(time.Now)), core.New(wefttest.Script(streamed("one ", "two ", "three")), core.Name("test-agent")))
	st := thread.StorageOf(s)
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	const readers = 5
	ready := make(chan struct{}, readers+2)
	thread.SetTestHookWaiting(s, func() {
		select {
		case ready <- struct{}{}:
		default:
		}
	})
	type read struct {
		got  <-chan thread.TurnEvent
		done <-chan error
	}
	var all []read
	for range readers {
		got, done := follow(turn.Events(ctx))
		all = append(all, read{got, done})
	}
	broke := make(chan int, 1)
	go func() {
		n := 0
		for ev := range turn.Events(ctx) {
			n++
			if ev.Seq == 0 {
				break // mid-stream, at the first delta
			}
		}
		broke <- n
	}()
	cctx, cancel := context.WithCancel(ctx)
	canceled := make(chan error, 1)
	go func() {
		var last error
		for _, err := range turn.Events(cctx) {
			last = err
		}
		canceled <- last
	}()
	for range readers + 2 {
		<-ready
	}
	if n := thread.HubReaders(st); n != readers+2 {
		t.Fatalf("%d readers in the hub, want %d", n, readers+2)
	}
	cancel()
	if err := <-canceled; !errors.Is(err, context.Canceled) {
		t.Fatalf("a reader whose ctx ended: %v, want context.Canceled", err)
	}
	wakeOK(t, s)
	var first []thread.TurnEvent
	for i, r := range all {
		evs := collectEvents(t, r.got, r.done)
		if i == 0 {
			first = evs
			if live, _ := split(evs); texts(live) != "one two three" || reduce(evs) != recordedText(t, s, turn.ID()) {
				t.Fatalf("reader 0 streamed %q, the client rule makes %q", texts(live), reduce(evs))
			}
			continue
		}
		if !reflect.DeepEqual(evs, first) {
			t.Errorf("reader %d got %v, reader 0 %v", i, eventKinds(evs), eventKinds(first))
		}
	}
	if n := <-broke; n < 3 {
		t.Errorf("the reader that broke off saw %d events, want RunStart, StepStart and a delta", n)
	}
	if n := thread.HubReaders(st); n != 0 {
		t.Fatalf("%d readers left in the hub", n)
	}
}

// crashOnceModel streams "lost" on its first call, reports it on
// streaming and waits for its context (the wake is cut off mid-step);
// every later call streams "a", "b" and answers.
type crashOnceModel struct {
	calls     atomic.Int32
	streaming chan struct{}
}

func (m *crashOnceModel) Stream(ctx context.Context, _ core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	first := m.calls.Add(1) == 1
	return func(yield func(core.ModelEvent, error) bool) {
		if first {
			if !yield(core.ModelTextDelta{Text: "lost"}, nil) {
				return
			}
			m.streaming <- struct{}{}
			<-ctx.Done()
			yield(nil, ctx.Err())
			return
		}
		for _, p := range []string{"a", "b"} {
			if !yield(core.ModelTextDelta{Text: p}, nil) {
				return
			}
		}
		yield(core.ModelFinish{Reason: core.StopEndTurn}, nil)
	}
}

// A wake cut off mid-step leaves the step's call unanswered; once its
// lease lapses another Worker asks the model again. The reader gets the
// dead call's deltas, then a second StepStart of the same Index, which
// voids them, the new call's deltas and exactly one StepFinish: the
// deltas after the last StepStart are the recorded answer.
func TestEventsCrashedWakeRerunsTheStep(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	st := thread.Memory(thread.WithClock(clk), thread.LeaseTTL(recTTL))
	t.Cleanup(func() { _ = st.Close() })
	model := &crashOnceModel{streaming: make(chan struct{}, 1)}
	def := mustDefine(t, core.New(model, core.Name("test-agent")))
	first, second := mustWorker(t, st, def), mustWorker(t, st, def) // the process's Workers: the cut one, the one that asks again
	s := st.Session(thread.SessionKey{ID: thread.NewSessionID()})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	got, done := follow(turn.Events(ctx))
	threadtest.WaitListening(t, turn)
	cut, stop := context.WithCancel(ctx)
	woke := make(chan error, 1)
	go func() {
		_, err := first.Wake(cut, s.Key())
		woke <- err
	}()
	<-model.streaming
	// The wake is cut off once the reader got the dead call's delta: a
	// reader still behind when the call is asked again is given only the
	// new call's output (the hub drops the events of a voided call).
	var evs []thread.TurnEvent
	for {
		ev := recv(t, got, "the dead call's delta reaches the reader")
		evs = append(evs, ev)
		if _, ok := ev.Event.(core.TextDelta); ok {
			break
		}
	}
	stop()
	if err := <-woke; err == nil {
		t.Fatal("the wake cut off mid-step returned no error")
	}
	clk.Advance(recTTL + time.Second)
	if _, err := second.Wake(ctx, s.Key()); err != nil {
		t.Fatal(err)
	}
	evs = append(evs, collectEvents(t, got, done)...)
	want := []string{"RunStart", "StepStart", "TextDelta", "StepStart", "TextDelta", "TextDelta", "StepFinish", "RunFinish"}
	if k := eventKinds(evs); !reflect.DeepEqual(k, want) {
		t.Fatalf("events %v, want %v", k, want)
	}
	if a, b := evs[1], evs[3]; a.Seq == 0 || b.Seq <= a.Seq || a.Event.(core.StepStart).Index != 0 || b.Event.(core.StepStart).Index != 0 {
		t.Fatalf("the two StepStarts %+v, %+v: want both recorded, of step 0", a, b)
	}
	if texts(evs[2:3]) != "lost" || texts(evs[4:]) != "ab" {
		t.Fatalf("deltas %q then %q, want the dead call's then the new one's", texts(evs[2:3]), texts(evs[4:]))
	}
	res, err := wait(t, turn)
	if err != nil || res.Text() != "ab" || reduce(evs) != "ab" || recordedText(t, s, turn.ID()) != "ab" {
		t.Fatalf("answer %v, %v, the client rule makes %q; want ab", res, err, reduce(evs))
	}
}

// A reader follows one life: once the session is deleted and imported
// again (the same turn id, another life) and the new life streams, the
// old reader ends with ErrNotFound having yielded nothing of the new
// life, deltas included; a reader of the new life gets them.
func TestEventsDeltasStayInTheirLife(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	st := over(t, js, thread.CacheIdleTTL(time.Hour))
	agent, _ := refundAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"1"}`}),
		streamed("new ", "life"),
	)
	a := mustCreateManual(t, ctx, st, agent)
	turn, err := a.Send(ctx, core.User("refund"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, a)
	var export bytes.Buffer
	if err := a.Export(ctx, &export); err != nil {
		t.Fatal(err)
	}
	next, stop := iter.Pull2(turn.Events(ctx))
	defer stop()
	if ev, err, ok := next(); !ok || err != nil || ev.Seq == 0 {
		t.Fatalf("first event of the old life: %v, %v, %v", ev, err, ok)
	}
	if err := a.Delete(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Import(ctx, bytes.NewReader(export.Bytes())); err != nil {
		t.Fatal(err)
	}
	ready := listening(a)
	newGot, newDone := follow(a.Turn(turn.ID()).Events(ctx))
	<-ready
	decide(t, ctx, a, approveCall("c1"))
	wakeOK(t, a)
	var end error
	for {
		ev, err, ok := next()
		if !ok {
			break
		}
		if err != nil {
			end = err
			continue
		}
		if ev.Seq == 0 {
			t.Errorf("the old life's reader yielded a live event %+v", ev)
		}
	}
	if !errors.Is(end, thread.ErrNotFound) {
		t.Fatalf("the old life's reader ended with %v, want ErrNotFound", end)
	}
	newEvs := collectEvents(t, newGot, newDone)
	if live, _ := split(newEvs); texts(live) != "new life" || reduce(newEvs) != recordedText(t, a, turn.ID()) {
		t.Fatalf("the new life's reader streamed %q, the client rule makes %q, want %q", texts(live), reduce(newEvs), "new life")
	}
}

// Fifty turns run at once by one Worker, each with readers joining
// before and during the turn and some breaking off: every reader that
// reads to the end puts the step's text together, from deltas or whole,
// and the hub is empty once they are done.
func TestEventsConcurrentTurnsAndReaders(t *testing.T) {
	ctx := context.Background()
	st := over(t, memstore.New(time.Now))
	const turns = 50
	scripts := make([]wefttest.Step, turns)
	for i := range scripts {
		scripts[i] = streamed("al", "pha", " ", "beta")
	}
	def := mustDefine(t, core.New(wefttest.Script(scripts...), core.Name("test-agent")))
	w := mustWorker(t, st, def)
	threadtest.RunWorker(t, w)
	errs := make(chan error, 4*turns)
	for range turns {
		s := st.Session(thread.SessionKey{ID: thread.NewSessionID()})
		if _, err := s.Start(ctx, def); err != nil {
			t.Fatal(err)
		}
		readAll := func(tu *thread.Turn) {
			var client reducer
			for ev, err := range tu.Events(ctx) {
				if err != nil {
					errs <- err
					return
				}
				client.apply(ev)
			}
			if client.text() != "alpha beta" {
				errs <- fmt.Errorf("the client rule makes %q", client.text())
				return
			}
			errs <- nil
		}
		go func() {
			tu, err := s.Send(ctx, core.User("go"))
			if err != nil {
				errs <- err
				errs <- err
				errs <- err
				return
			}
			go readAll(tu)
			go readAll(s.Turn(tu.ID()))
			go func() {
				for ev := range tu.Events(ctx) {
					if ev.Seq == 0 {
						break
					}
				}
				errs <- nil
			}()
		}()
	}
	for range 3 * turns {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	threadtest.WaitIdle(t, w)
	if n := thread.HubReaders(st); n != 0 {
		t.Fatalf("%d readers left in the hub", n)
	}
}

package thread_test

import (
	"context"
	"iter"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// reducer is the one client rule of Turn.Events, as a front end applies
// it: a StepStart drops what was shown for its step (Index), and a
// step's text is the TextDeltas after its last StepStart, whatever
// their Seq.
type reducer struct {
	steps []string
	cur   int
}

func (r *reducer) apply(evs ...thread.TurnEvent) {
	for _, ev := range evs {
		switch e := ev.Event.(type) {
		case core.StepStart:
			for len(r.steps) <= e.Index {
				r.steps = append(r.steps, "")
			}
			r.steps[e.Index], r.cur = "", e.Index
		case core.TextDelta:
			r.steps[r.cur] += e.Text
		}
	}
}

// text is the steps' texts, in Index order, joined by "|".
func (r *reducer) text() string { return strings.Join(r.steps, "|") }

// reduce is what the client rule makes of evs.
func reduce(evs []thread.TurnEvent) string {
	var r reducer
	r.apply(evs...)
	return r.text()
}

// recordedText is what the client rule makes of turn id's recorded
// events, read once the turn has ended: each step's text, whole.
func recordedText(t *testing.T, s *thread.Session, id string) string {
	t.Helper()
	return reduce(recorded(t, s, id))
}

// pausingModel answers one call: it streams parts, pausing before
// parts[at] (reporting on paused) until resume is closed.
type pausingModel struct {
	parts          []string
	at             int
	paused, resume chan struct{}
}

func newPausing(at int, parts ...string) *pausingModel {
	return &pausingModel{parts: parts, at: at, paused: make(chan struct{}, 1), resume: make(chan struct{})}
}

func (m *pausingModel) Stream(ctx context.Context, _ core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(yield func(core.ModelEvent, error) bool) {
		for i, p := range m.parts {
			if i == m.at {
				m.paused <- struct{}{}
				select {
				case <-m.resume:
				case <-ctx.Done():
					yield(nil, ctx.Err())
					return
				}
			}
			if !yield(core.ModelTextDelta{Text: p}, nil) {
				return
			}
		}
		yield(core.ModelFinish{Reason: core.StopEndTurn, Usage: core.Usage{InputTokens: 1, OutputTokens: 1}}, nil)
	}
}

// A reader that joins while the model call is under way, at any point of
// it, gets what the call produced so far at once and the rest live, as
// it streams; the client rule makes the recorded answer of it, with no
// text twice.
func TestEventsLateReaderGetsTheRestLive(t *testing.T) {
	parts := []string{"a", "b", "c", "d", "e"}
	for _, at := range []int{0, 1, 3} {
		ctx := context.Background()
		m := newPausing(at, parts...)
		s := mustCreateManual(t, ctx, over(t, memstore.New(time.Now)), core.New(m, core.Name("test-agent")))
		turn, err := s.Send(ctx, core.User("go"))
		if err != nil {
			t.Fatal(err)
		}
		woke := make(chan error, 1)
		go func() { woke <- wakeOnce(ctx, s) }()
		<-m.paused // the call is under way, parts[:at] streamed
		got, done := follow(turn.Events(ctx))
		threadtest.WaitListening(t, turn)
		close(m.resume)
		if err := <-woke; err != nil {
			t.Fatal(err)
		}
		evs := collectEvents(t, got, done)
		if r := reduce(evs); r != "abcde" || r != recordedText(t, s, turn.ID()) {
			t.Fatalf("joined after %d deltas: the client rule makes %q, want %q (%v)", at, r, "abcde", eventKinds(evs))
		}
		live, rec := split(evs)
		var tail []string
		for _, ev := range live {
			if d, ok := ev.Event.(core.TextDelta); ok {
				tail = append(tail, d.Text)
			}
		}
		if len(tail) < len(parts)-at || strings.Join(tail[len(tail)-(len(parts)-at):], ",") != strings.Join(parts[at:], ",") {
			t.Fatalf("joined after %d deltas: live text %q, want the rest %q streamed one by one", at, tail, parts[at:])
		}
		if texts(rec) != "" {
			t.Fatalf("joined after %d deltas: the whole text came again (%q)", at, texts(rec))
		}
	}
}

// A client that shows a step's deltas, loses its connection and
// resumes with After(the last Seq above 0) inside that step (here, or on
// another Storage: another process) keeps one rule: the read gives it a
// StepStart before any more of the step's text, so what it shows is the
// answer once.
func TestEventsResumedInsideAStepNeverDuplicates(t *testing.T) {
	for _, where := range []string{"same storage", "another storage"} {
		ctx := context.Background()
		js := memstore.New(time.Now)
		m := newPausing(1, "he", "llo")
		s := mustCreateManual(t, ctx, over(t, js), core.New(m, core.Name("test-agent")))
		turn, err := s.Send(ctx, core.User("go"))
		if err != nil {
			t.Fatal(err)
		}
		first, cancel := context.WithCancel(ctx)
		got, done := follow(turn.Events(first))
		threadtest.WaitListening(t, turn)
		woke := make(chan error, 1)
		go func() { woke <- wakeOnce(ctx, s) }()
		<-m.paused
		var client reducer
		var last uint64
		for seen := false; !seen; {
			select {
			case ev := <-got:
				client.apply(ev)
				last = max(last, ev.Seq)
				seen = ev.Seq == 0
			case err := <-done:
				t.Fatalf("%s: the first read ended with %v before a delta", where, err)
			case <-time.After(guard):
				t.Fatalf("%s: no delta", where)
			}
		}
		cancel() // the connection drops after "he"
		<-done
		reader := s
		if where == "another storage" {
			reader = over(t, js).Session(s.Key())
		}
		again := listening(reader)
		got2, done2 := follow(reader.Turn(turn.ID()).Events(ctx, thread.After(last)))
		<-again
		close(m.resume)
		if err := <-woke; err != nil {
			t.Fatal(err)
		}
		client.apply(collectEvents(t, got2, done2)...)
		if client.text() != "hello" {
			t.Fatalf("%s: the client shows %q, want %q", where, client.text(), "hello")
		}
	}
}

// reAskModel answers its first call with "cut" and a tool call cut off
// at the token limit, which core asks again within the step (rule 11);
// it answers the second "fu", pauses as pausingModel does, then "ll".
type reAskModel struct {
	calls int
	*pausingModel
}

func (m *reAskModel) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	m.calls++
	if m.calls > 1 {
		return m.pausingModel.Stream(ctx, req)
	}
	return func(yield func(core.ModelEvent, error) bool) {
		_ = yield(core.ModelTextDelta{Text: "cut"}, nil) &&
			yield(core.ModelToolCall{ID: "c1", Name: "lookup", Args: []byte(`{}`)}, nil) &&
			yield(core.ModelFinish{Reason: core.StopMaxTokens}, nil)
	}
}

// A step the output limit cut while it wrote a tool call is a step like
// any other: its text is recorded, and the model's next answer is the next
// step. A reader listening from the start streams both; one joining during
// the second call is given the first from the records. The client rule
// makes the recorded text of both.
func TestEventsOfACutStep(t *testing.T) {
	ctx := context.Background()
	m := &reAskModel{pausingModel: newPausing(1, "fu", "ll")}
	s := mustCreateManual(t, ctx, over(t, memstore.New(time.Now)), core.New(m, core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	early, earlyDone := follow(turn.Events(ctx))
	threadtest.WaitListening(t, turn)
	woke := make(chan error, 1)
	go func() { woke <- wakeOnce(ctx, s) }()
	<-m.paused
	late, lateDone := follow(turn.Events(ctx))
	until(t, "the late reader is in the hub", func() bool { return thread.HubReaders(thread.StorageOf(s)) == 2 })
	close(m.resume)
	if err := <-woke; err != nil {
		t.Fatal(err)
	}
	evsEarly, evsLate := collectEvents(t, early, earlyDone), collectEvents(t, late, lateDone)
	kinds := []string{"RunStart", "StepStart", "TextDelta", "StepFinish", "ToolStart", "ToolFinish", "StepStart", "TextDelta", "StepFinish", "RunFinish"}
	if got := eventKinds(recorded(t, s, turn.ID())); !slices.Equal(got, kinds) {
		t.Fatalf("recorded events %v, want %v", got, kinds)
	}
	want := recordedText(t, s, turn.ID())
	if want != "cut|full" || reduce(evsEarly) != want || reduce(evsLate) != want {
		t.Fatalf("recorded %q; the client rule makes %q from the start (%v), %q joining late (%v); want %q",
			want, reduce(evsEarly), eventKinds(evsEarly), reduce(evsLate), eventKinds(evsLate), "cut|full")
	}
	if live, _ := split(evsEarly); texts(live) != "cutfull" {
		t.Errorf("the reader from the start streamed %q, want %q", texts(live), "cutfull")
	}
	if live, _ := split(evsLate); texts(live) != "full" {
		t.Errorf("the late reader streamed %q, want the new answer alone", texts(live))
	}
}

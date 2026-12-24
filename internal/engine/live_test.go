package engine_test

import (
	"context"
	"sync"
	"testing"

	"github.com/weftbase/weft/core"
	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
)

// liveLog is a Live that logs every call it is offered, every call that
// ended and, when listening, every event a call sends.
type liveLog struct {
	listen bool
	mu     sync.Mutex
	calls  []LiveCall
	ended  []string                // model steps, as their calls ended
	events map[string][]core.Event // by model step
}

// Tool streams no tool call's progress.
func (l *liveLog) Tool(LiveCall) func(core.Event) { return nil }

func (l *liveLog) Open(c LiveCall) (func(core.Event), func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, c)
	end := func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.ended = append(l.ended, c.Step)
	}
	if !l.listen {
		return nil, end
	}
	return func(ev core.Event) {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.ended != nil && l.ended[len(l.ended)-1] == c.Step {
			panic("an event after the call ended")
		}
		if l.events == nil {
			l.events = map[string][]core.Event{}
		}
		l.events[c.Step] = append(l.events[c.Step], ev)
	}, end
}

// Worker.Live is offered every model call of a wake, once its model
// intent is recorded: the session, the life the claim was taken in, the
// turn and the intent's step. What Open returns is the call's
// Request.Live (the model sends to it); a nil answer, or no Live, leaves
// Request.Live nil. Each call's end is called once, after the model
// returned, and before the next call is offered.
func TestLiveIsOfferedEveryModelCall(t *testing.T) {
	for _, listen := range []bool{true, false} {
		e := newEnv(t)
		e.offer("m1", "question")
		w := e.worker(ScenarioATools(e.world), nil)
		model := w.Model
		var mu sync.Mutex
		var streamed []bool
		w.Model = modelFunc(func(c context.Context, req Request) (Response, error) {
			mu.Lock()
			streamed = append(streamed, req.Live != nil)
			mu.Unlock()
			if req.Live != nil {
				req.Live(core.TextDelta{Text: req.Step})
			}
			return model.Respond(c, req)
		})
		log := &liveLog{listen: listen}
		w.Live = log
		e.wake(w)
		st, err := e.store.Stat(ctx, e.k)
		if err != nil {
			t.Fatal(err)
		}
		recs, err := e.store.Read(ctx, e.k, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		var steps []string
		for _, r := range recs {
			if r.Kind == journal.KindModel && r.Phase == journal.PhaseIntent {
				steps = append(steps, r.Step)
			}
		}
		if len(steps) < 2 || len(log.calls) != len(steps) || len(streamed) != len(steps) {
			t.Fatalf("listen %v: %d model intents, %d calls offered, %d asked", listen, len(steps), len(log.calls), len(streamed))
		}
		if len(log.ended) != len(steps) {
			t.Fatalf("listen %v: %d calls ended, want %d", listen, len(log.ended), len(steps))
		}
		for i, c := range log.calls {
			if log.ended[i] != c.Step {
				t.Errorf("listen %v: call %d (%s) ended as %s", listen, i, c.Step, log.ended[i])
			}
			want := LiveCall{Key: e.k, Life: st.Incarnation, Turn: turnOf("m1"), Step: steps[i]}
			if c != want || streamed[i] != listen {
				t.Errorf("listen %v: call %d offered %+v (Request.Live set: %v), want %+v", listen, i, c, streamed[i], want)
			}
			if got := log.events[steps[i]]; listen && (len(got) != 1 || got[0] != (core.TextDelta{Text: steps[i]})) {
				t.Errorf("call %d sent %v", i, got)
			}
		}
	}

	e := newEnv(t)
	e.offer("m1", "question")
	w := e.worker(ScenarioATools(e.world), nil)
	model := w.Model
	w.Model = modelFunc(func(c context.Context, req Request) (Response, error) {
		if req.Live != nil {
			t.Error("a worker with no Live set Request.Live")
		}
		return model.Respond(c, req)
	})
	e.wake(w)
}

// FollowKicked runs step again, with the Stats it last gave, each time
// kick receives while it waits, and with no change to the session: a
// kick reads no Stat.
func TestFollowKickedRunsStepOnAKick(t *testing.T) {
	f := newAwaitFx(t)
	k := f.create(f.raw, "k1")
	kick := make(chan struct{}, 1)
	steps := make(chan journal.Stat)
	done := make(chan error, 1)
	go func() {
		n := 0
		done <- f.v.FollowKicked(ctx, []journal.SessionKey{k}, true, kick, func(sts []journal.Stat) (bool, error) {
			steps <- sts[0]
			n++
			return n == 3, nil
		})
	}()
	first := <-steps
	f.cnt.drain()
	before := f.cnt.n.Load()
	for range 2 {
		kick <- struct{}{}
		if st := <-steps; !SameStat(st, first) {
			t.Fatalf("a kick ran step with %+v, want the last Stats %+v", st, first)
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := f.cnt.n.Load() - before; n != 0 {
		t.Fatalf("the kicks read %d Stats, want none", n)
	}
}

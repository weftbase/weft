package thread_test

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// A front end in another process than the Worker reads a turn's
// recorded events only: each step's text whole. To give it the model's
// token deltas, the application forwards them over its own bus (Redis,
// NATS; here a channel) from the Worker's process, where Turn.Events on
// the Worker's Storage yields them live.
//
// The worker process does not learn by itself that a turn started:
// weft has no hook for it. The front end knows, since Send returns the
// turn, so it announces the turn's id on the bus, and the worker process
// ranges that turn's Events on its own Storage and publishes each event
// under the turn's id until the turn ends. The front end applies the one
// client rule to what it receives: on a StepStart it drops what it
// showed for that step.
//
// Only the Storage whose Worker runs the turn's model call yields its
// live deltas (Seq 0), so the forwarder must run where the model call
// runs. Several worker processes each forwarding into one topic do not
// work: the front end receives every recorded event once per forwarder
// and a StepStart from each, and by the client rule a StepStart from a
// forwarder that is not running the call wipes the text shown so far.
// Recorded events (Seq above 0) can be de-duplicated by Seq; live ones
// (Seq 0) cannot. With this example's bus the first forwarder to end
// also closes the topic for the others. Deploy one of these shapes:
// one worker process; or a session's wakes routed to one process; or
// one topic per forwarder, the front end following the one whose
// stream carries live events (Seq 0).
//
// Each forwarder is one Events read on the Worker's Storage: a write
// through that Storage wakes it at once, and while the turn rests
// (awaiting an approval) it costs the Storage's poll, one Stat per
// second for the session.
//
// A subscriber that joins the bus late misses what was published
// before it. Reading Events itself in its own process does not catch
// it up to the bus: that read follows the turn to its end and yields
// recorded events only. Instead it announces the turn again under a
// topic of its own, and the worker process starts a new Events read
// for it on the Worker's Storage: a read that begins late yields the
// turn's recorded events from its start, then the model call's text so
// far as one TextDelta after a StepStart, then the rest live.
func ExampleTurn_Events_forward() {
	ctx := context.Background()
	js := memstore.New(time.Now) // the store both processes share
	front, err := thread.NewStorage(js, thread.InsecureDerivedKeys(), thread.ExternalWorkers())
	if err != nil {
		panic(err)
	}
	back, err := thread.NewStorage(js, thread.InsecureDerivedKeys())
	if err != nil {
		panic(err)
	}
	model := &typist{parts: []string{"Hello", " there."}, typed: make(chan struct{}), more: make(chan struct{})}
	def := assistant(core.New(model, core.Name("assistant")))
	worker, err := thread.NewWorker(back, def)
	if err != nil {
		panic(err)
	}
	bus := newBus()

	// The worker process: forward every announced turn.
	announced := bus.subscribe("turns")
	go func() {
		for msg := range announced {
			a := msg.(announce)
			go forward(ctx, back.Session(a.key).Turn(a.turn), bus)
		}
	}()

	// The front end: start the session, send, announce, show.
	s := front.Session(thread.SessionKey{ID: "chat-1"})
	if _, err := s.Start(ctx, def); err != nil {
		panic(err)
	}
	turn, err := s.Send(ctx, core.User("hi"))
	if err != nil {
		panic(err)
	}
	events := bus.subscribe("turn/" + turn.ID()) // before the announcement: nothing is missed
	bus.publish("turns", announce{key: s.Key(), turn: turn.ID()})

	woke := make(chan error, 1)
	go func() { _, err := worker.Wake(ctx, s.Key()); woke <- err }() // Worker.Run in production

	text := map[int]string{} // by step index: the client rule's state
	step := 0
	for msg := range events {
		ev := msg.(thread.TurnEvent)
		switch e := ev.Event.(type) {
		case core.StepStart:
			step, text[e.Index] = e.Index, ""
			fmt.Println("step", e.Index)
		case core.TextDelta:
			text[step] += e.Text
			fmt.Printf("delta %q\n", e.Text)
			if text[step] == "Hello" {
				close(model.more) // the front end has the text so far: let the model go on
			}
		case core.RunFinish:
			fmt.Printf("done: %q\n", text[step])
		}
	}
	<-woke
	bus.close("turns")
	// Output:
	// step 0
	// delta "Hello"
	// delta " there."
	// done: "Hello there."
}

// announce is the bus message of a turn that started: the session and
// the turn's id.
type announce struct {
	key  thread.SessionKey
	turn string
}

// forward publishes the events of turn, read on the Worker's Storage,
// under the turn's id until the turn ends, then closes that topic.
func forward(ctx context.Context, turn *thread.Turn, b *bus) {
	defer b.close("turn/" + turn.ID())
	for ev, err := range turn.Events(ctx) {
		if err != nil {
			return // a subscriber goes on with Events(After(its last Seq above 0)): recorded events only
		}
		b.publish("turn/"+turn.ID(), ev)
	}
}

// bus is an in-memory publish/subscribe bus standing in for the
// application's own (Redis, NATS): each subscriber of a topic gets every
// message published after it subscribed.
type bus struct {
	mu   sync.Mutex
	subs map[string][]chan any
}

func newBus() *bus { return &bus{subs: map[string][]chan any{}} }

func (b *bus) subscribe(topic string) <-chan any {
	b.mu.Lock()
	defer b.mu.Unlock()
	ch := make(chan any, 64)
	b.subs[topic] = append(b.subs[topic], ch)
	return ch
}

func (b *bus) publish(topic string, msg any) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, ch := range b.subs[topic] {
		ch <- msg
	}
}

func (b *bus) close(topic string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, ch := range b.subs[topic] {
		close(ch)
	}
	delete(b.subs, topic)
}

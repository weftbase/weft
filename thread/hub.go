package thread

import (
	"context"
	"slices"
	"strings"
	"sync"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// liveBuffer is the most live events a reader of Turn.Events may leave
// unread. A reader that leaves more is behind: its unread events are
// dropped and it is given the call's output so far again (resync), so
// it never waits on the model and the model never waits on it.
const liveBuffer = 1024

// hub is a Storage's in-process event hub: it hands what the model
// calls of its Workers' wakes stream (engine.Live), and the progress
// their tool calls report (core.ToolProgress, and core.Nested for a
// Subagent's child run), to the readers of those
// turns' events on the same Storage (Turn.Events). A tool call's
// progress has no slot: it goes to the turn's readers of the moment,
// and nothing of it is kept for a reader that joins later.
//
// Each model call in flight has a slot holding its text and reasoning so
// far, one copy of each, freed when the call returns: a reader that
// joins mid-call is given that output at once, then the rest as it
// streams. So the hub's memory is one copy of each in-flight answer of
// the process, plus at most liveBuffer unread events per reader. It
// starts no goroutine and never holds a wake back.
type hub struct {
	mu    sync.Mutex
	subs  map[liveKey][]*liveSub
	slots map[liveKey]*slot
	// joined, when set, is closed (and cleared) at the next join: the
	// wait of listening (the test kit's) for a reader to attach.
	joined chan struct{}
}

// liveKey is a turn: the session, its life (Stat.Incarnation) and the
// turn's id.
type liveKey struct {
	key  journal.SessionKey
	life string
	turn string
}

// slot is one model call in flight: what it streamed so far and the
// readers it streams to.
type slot struct {
	turn string
	step string // the call's model step id

	mu        sync.Mutex
	text      strings.Builder
	reasoning strings.Builder
	subs      []*liveSub
	ended     bool
}

// liveItem is one thing a reader receives for a model call: begin (the
// reader receives every event the call streams from here on, after the
// call's output so far, text and reasoning), or one event the call
// streamed; or, with call set, a tool call's progress or an event of its
// child run.
type liveItem struct {
	step            string // the call's model step id
	call            string // a tool call's id: ev is its ToolProgress, or a Nested of its child run
	begin           bool
	text, reasoning string // with begin: the call's output so far
	ev              core.Event
}

// liveSub is one reader's place in the hub: its unread items, in the
// order they were sent, at most liveBuffer events among them (and a
// begin per model call).
type liveSub struct {
	key  liveKey
	kick chan struct{} // capacity 1: a send wakes the reader

	mu     sync.Mutex
	q      []liveItem
	events int  // the items of q that are events
	behind bool // an event did not fit: q was dropped until the reader resyncs
	left   bool // the reader or its session is gone: nothing is kept for it
}

// Open implements engine.Live: the model call c gets a slot, which every
// reader of its turn joins now (and every later reader at its join),
// and the functions that feed and free it. A turn has one call in
// flight: a call opened again (a wake asking again after one was cut
// off) takes the turn's slot, and the older call streams on to the
// readers it had.
func (h *hub) Open(c engine.LiveCall) (send func(core.Event), end func()) {
	k := liveKey{key: c.Key, life: c.Life, turn: c.Turn}
	sl := &slot{turn: c.Turn, step: c.Step}
	h.mu.Lock()
	if h.slots == nil {
		h.slots = map[liveKey]*slot{}
	}
	h.slots[k] = sl
	for _, s := range h.subs[k] {
		sl.attach(s)
	}
	h.mu.Unlock()
	return sl.send, func() {
		h.mu.Lock()
		if h.slots[k] == sl {
			delete(h.slots, k)
		}
		h.mu.Unlock()
		sl.end()
	}
}

// Tool implements engine.Live: the progress tool call c reports, and the
// events of the child run a Subagent call starts, go to
// the readers of its turn at that moment, as an event of
// the turn's run; it never blocks (a reader that is behind drops it, as
// it drops a model call's events).
func (h *hub) Tool(c engine.LiveCall) func(core.Event) {
	k := liveKey{key: c.Key, life: c.Life, turn: c.Turn}
	return func(ev core.Event) {
		var call string
		switch e := ev.(type) {
		case core.ToolProgress:
			call = e.CallID
		case core.Nested:
			call = e.CallID
		default:
			return
		}
		h.mu.Lock()
		subs := slices.Clone(h.subs[k])
		h.mu.Unlock()
		if len(subs) == 0 {
			return
		}
		it := liveItem{call: call, ev: ofTurn(ev, c.Turn)}
		for _, s := range subs {
			s.put(it)
		}
	}
}

// attach makes s a reader of sl, given sl's output so far. h.mu is held.
func (sl *slot) attach(s *liveSub) {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	if sl.ended {
		return
	}
	sl.subs = append(sl.subs, s)
	s.begin(liveItem{step: sl.step, begin: true, text: sl.text.String(), reasoning: sl.reasoning.String()})
}

// send records ev, one event the call streamed, in the slot and hands
// it to the slot's readers as an event of the turn's run (RunID the
// turn's id).
func (sl *slot) send(ev core.Event) {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	if sl.ended {
		return
	}
	switch e := ev.(type) {
	case core.TextDelta:
		sl.text.WriteString(e.Text)
	case core.ReasoningDelta:
		sl.reasoning.WriteString(e.Text)
	}
	if len(sl.subs) == 0 {
		return
	}
	it := liveItem{step: sl.step, ev: ofTurn(ev, sl.turn)}
	for _, s := range sl.subs {
		s.put(it)
	}
}

// end frees the slot: the call returned.
func (sl *slot) end() {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	sl.ended, sl.subs = true, nil
	sl.text, sl.reasoning = strings.Builder{}, strings.Builder{}
}

// ofTurn is ev, a model call's live event, as an event of the turn's run:
// its RunID the turn's id.
func ofTurn(ev core.Event, turn string) core.Event {
	switch e := ev.(type) {
	case core.TextDelta:
		e.RunID = turn
		return e
	case core.ReasoningDelta:
		e.RunID = turn
		return e
	case core.ToolArgsDelta:
		e.RunID = turn
		return e
	case core.ToolProgress:
		e.RunID = turn
		return e
	case core.Nested:
		e.RunID = turn
		return e
	}
	return ev
}

// join adds a reader of turn k, woken through kick, given the output so
// far of the turn's call in flight, if any.
func (h *hub) join(k liveKey, kick chan struct{}) *liveSub {
	s := &liveSub{key: k, kick: kick}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.subs == nil {
		h.subs = map[liveKey][]*liveSub{}
	}
	h.subs[k] = append(h.subs[k], s)
	if sl := h.slots[k]; sl != nil {
		sl.attach(s)
	}
	if h.joined != nil {
		close(h.joined)
		h.joined = nil
	}
	return s
}

// listening returns once a reader of turn of session key (any life) is
// in the hub, or with ctx's error once ctx ends first: from then on
// that reader gets every live event of the turn's model calls and tool
// progress sent in this process.
func (h *hub) listening(ctx context.Context, key journal.SessionKey, turn string) error {
	for {
		h.mu.Lock()
		found := false
		for k, subs := range h.subs {
			if k.key == key && k.turn == turn && len(subs) > 0 {
				found = true
				break
			}
		}
		if h.joined == nil {
			h.joined = make(chan struct{})
		}
		joined := h.joined
		h.mu.Unlock()
		if found {
			return nil
		}
		select {
		case <-joined:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// resync gives s, behind, the output so far of its turn's call in flight
// in place of what it dropped, and the call's events from there on.
func (h *hub) resync(s *liveSub) {
	h.mu.Lock()
	defer h.mu.Unlock()
	sl := h.slots[s.key]
	if sl == nil {
		s.mu.Lock()
		s.behind = false
		s.mu.Unlock()
		return
	}
	sl.mu.Lock()
	defer sl.mu.Unlock()
	if !slices.Contains(sl.subs, s) {
		sl.subs = append(sl.subs, s)
	}
	s.begin(liveItem{step: sl.step, begin: true, text: sl.text.String(), reasoning: sl.reasoning.String()})
}

// leave removes reader s: nothing is kept for it any more.
func (h *hub) leave(s *liveSub) {
	h.mu.Lock()
	subs := slices.DeleteFunc(h.subs[s.key], func(o *liveSub) bool { return o == s })
	if len(subs) == 0 {
		delete(h.subs, s.key)
	} else {
		h.subs[s.key] = subs
	}
	if sl := h.slots[s.key]; sl != nil {
		sl.mu.Lock()
		sl.subs = slices.DeleteFunc(sl.subs, func(o *liveSub) bool { return o == s })
		sl.mu.Unlock()
	}
	h.mu.Unlock()
	s.end()
}

// drop ends the readers of session key's turns, erased or deleted: what
// they have not read yet is gone, and nothing more is kept for them (over).
func (h *hub) drop(key journal.SessionKey) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for k, subs := range h.subs {
		if k.key != key {
			continue
		}
		for _, s := range subs {
			s.end()
		}
	}
}

// readers is the number of readers in the hub.
func (h *hub) readers() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, subs := range h.subs {
		n += len(subs)
	}
	return n
}

// end drops what s holds, for good.
func (s *liveSub) end() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.left, s.behind, s.q, s.events = true, false, nil, 0
}

// over reports that s's session is erased or deleted (hub.drop).
func (s *liveSub) over() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.left
}

// begin queues it, a begin item, for s and wakes s: s is no longer
// behind.
func (s *liveSub) begin(it liveItem) {
	s.mu.Lock()
	if s.left {
		s.mu.Unlock()
		return
	}
	s.behind = false
	s.q = append(s.q, it)
	s.mu.Unlock()
	s.wake()
}

// put queues it, an event, for s and wakes s. An event past liveBuffer
// unread ones makes s behind: its queue is dropped, and so is every event
// until it resyncs. It never blocks.
func (s *liveSub) put(it liveItem) {
	s.mu.Lock()
	switch {
	case s.left, s.behind:
		s.mu.Unlock()
		return
	case s.events >= liveBuffer:
		s.behind, s.q, s.events = true, nil, 0
	default:
		s.q = append(s.q, it)
		s.events++
	}
	s.mu.Unlock()
	s.wake()
}

// wake signals s's reader, never waiting.
func (s *liveSub) wake() {
	select {
	case s.kick <- struct{}{}:
	default:
	}
}

// take appends to into the items of s, in order, up to the first model
// call's item known does not know (it and the rest stay queued: a call
// whose StepStart the read has not passed), and reports whether s is
// behind. A tool call's progress whose ToolStart the read has not passed
// stays queued without holding back the items after it: a call the read
// never sees start cannot stall the read's live events.
func (s *liveSub) take(into []liveItem, known func(liveItem) bool) ([]liveItem, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.behind {
		return into, true
	}
	kept := 0 // s.q[:kept] stays queued
	i := 0
	for ; i < len(s.q); i++ {
		it := s.q[i]
		if !known(it) {
			if it.call == "" {
				break
			}
			s.q[kept] = it
			kept++
			continue
		}
		if !it.begin {
			s.events--
		}
		into = append(into, it)
	}
	kept += copy(s.q[kept:], s.q[i:])
	clear(s.q[kept:])
	s.q = s.q[:kept]
	return into, false
}

package engine

import (
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// Live receives the live output of a wake's model calls (Worker.Live):
// what a call streams before its answer is recorded, and what its tool
// calls tell while they run (Tool). Nothing it receives is
// recorded, so it is seen only by the process that runs the wake.
type Live interface {
	// Open is called once per model call, on the wake's goroutine, after
	// the call's model intent is recorded and before the model is asked.
	// It returns send, the function the call's live events go to
	// (Request.Live; a nil send streams nothing, so a reader that joins
	// mid-call gets nothing of it: thread's hub always returns one), and
	// end, never nil, which the wake calls once the call returned,
	// answered or not (the wake cut off included), after which send is not
	// called. Neither may block.
	Open(c LiveCall) (send func(core.Event), end func())
	// Tool is called once per tool call the wake dispatches, before its
	// handler starts (c.Step the call's tool step), and returns the
	// function the call's live events (core.ToolProgress, and core.Nested for a
	// Subagent's child run) go to (the
	// ToolCall's Live), called from the handler's goroutines until the
	// handler returns; nil streams nothing. It may not block.
	Tool(c LiveCall) (send func(core.Event))
}

// LiveCall names one model call of a wake.
type LiveCall struct {
	Key journal.SessionKey
	// Life is the life of the session the wake claimed
	// (journal.Lease.Incarnation, the Stat's Incarnation).
	Life string
	// Turn is the id of the turn the call is a step of.
	Turn string
	// Step is the call's model step id: its model intent's Step.
	Step string
}

// toolLive is the function tool step's call sends its live events to:
// nil when the worker has no Live.
func (x *wake) toolLive(step string) func(core.Event) {
	t := x.st.Turn()
	if x.w.Live == nil || t == nil {
		return nil
	}
	return x.w.Live.Tool(LiveCall{Key: x.k, Life: x.life, Turn: t.ID, Step: step})
}

// live is the function the model call of step sends its live events to
// and the function to call once it returned: nil and a no-op when the
// worker has no Live.
func (x *wake) live(step string) (send func(core.Event), end func()) {
	t := x.st.Turn()
	if x.w.Live == nil || t == nil {
		return nil, func() {}
	}
	return x.w.Live.Open(LiveCall{Key: x.k, Life: x.life, Turn: t.ID, Step: step})
}

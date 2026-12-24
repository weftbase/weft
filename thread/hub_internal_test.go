package thread

import (
	"slices"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// all knows every step.
func all(liveItem) bool { return true }

// A model call nobody reads costs its slot one append per delta and no
// item; a reader that joins mid-call is given the call's output so far
// in its begin item, then every later event as the turn's run; once the
// call ends its slot is gone and the hub keeps nothing.
func TestHubSlotKeepsTheCallSoFar(t *testing.T) {
	var h hub
	c := engine.LiveCall{Key: journal.SessionKey{ID: "s1"}, Life: "life", Turn: "t1", Step: "m1"}
	send, end := h.Open(c)
	ev := core.Event(core.TextDelta{RunID: "core run", Text: "x"})
	if allocs := testing.AllocsPerRun(10000, func() { send(ev) }); allocs > 0.01 {
		t.Fatalf("a delta with no reader: %v allocations, want an amortised append", allocs)
	}
	end()
	send, end = h.Open(c)
	send(core.ReasoningDelta{Text: "think"})
	send(core.TextDelta{Text: "he"})
	other := h.join(liveKey{key: c.Key, life: "another life", turn: c.Turn}, make(chan struct{}, 1))
	s := h.join(liveKey{key: c.Key, life: c.Life, turn: c.Turn}, make(chan struct{}, 1))
	send(core.TextDelta{RunID: "core run", Text: "llo"})
	got, behind := s.take(nil, all)
	if behind || len(got) != 2 || !got[0].begin || got[0].text != "he" || got[0].reasoning != "think" ||
		got[1].ev != (core.TextDelta{RunID: "t1", Text: "llo"}) {
		t.Fatalf("the late reader got %+v (behind %v), want begin with %q/%q, then llo of run t1", got, behind, "he", "think")
	}
	if got, _ := other.take(nil, all); len(got) != 0 {
		t.Fatalf("a reader of another life got %+v", got)
	}
	end()
	send(core.TextDelta{Text: "after"})
	if got, _ := s.take(nil, all); len(got) != 0 || len(h.slots) != 0 {
		t.Fatalf("after the call ended: %+v, %d slots", got, len(h.slots))
	}
	h.leave(s)
	h.leave(other)
	if n := h.readers(); n != 0 || len(h.subs) != 0 {
		t.Fatalf("after the last reader left: %d readers, %d turns", n, len(h.subs))
	}
}

// A reader that leaves liveBuffer events unread and gets one more is
// behind: its queue is dropped, the publisher goes on, and a resync
// gives it the call's output so far, after which it gets the events.
func TestHubReaderBehindResyncs(t *testing.T) {
	var h hub
	c := engine.LiveCall{Key: journal.SessionKey{ID: "s1"}, Life: "life", Turn: "t1", Step: "m1"}
	k := liveKey{key: c.Key, life: c.Life, turn: c.Turn}
	s := h.join(k, make(chan struct{}, 1))
	send, end := h.Open(c)
	defer end()
	for range liveBuffer {
		send(core.TextDelta{Text: "x"})
	}
	if _, behind := s.take(nil, func(liveItem) bool { return false }); behind {
		t.Fatal("behind with the buffer full, not past it")
	}
	for range 3 * liveBuffer {
		send(core.TextDelta{Text: "y"})
	}
	if _, behind := s.take(nil, all); !behind || s.q != nil {
		t.Fatalf("past the buffer: behind %v, %d items kept; want behind and none", behind, len(s.q))
	}
	h.resync(s)
	send(core.TextDelta{Text: "z"})
	got, behind := s.take(nil, all)
	if behind || len(got) != 2 || !got[0].begin || len(got[0].text) != 4*liveBuffer || got[1].ev.(core.TextDelta).Text != "z" {
		t.Fatalf("after the resync: %d items (behind %v), want begin with all %d bytes, then z", len(got), behind, 4*liveBuffer)
	}
	h.leave(s)
}

// A model step asked again after a wake was cut off has a second
// StepStart in the records while the cut-off call may still stream: what
// that call streams after the read passed the new StepStart, and before
// the new call's begin, is void and never shown; the new call's output
// is.
func TestLiveMergeDropsASupersededCall(t *testing.T) {
	var h hub
	c := engine.LiveCall{Key: journal.SessionKey{ID: "s1"}, Life: "life", Turn: "t1", Step: "m1"}
	var m liveMerge
	m.listen(&h, liveKey{key: c.Key, life: c.Life, turn: c.Turn}, make(chan struct{}, 1))
	defer h.leave(m.sub)
	var texts, ever []string
	yield := func(ev TurnEvent, _ error) bool {
		switch e := ev.Event.(type) {
		case core.StepStart:
			texts = nil
		case core.TextDelta:
			texts, ever = append(texts, e.Text), append(ever, e.Text)
		}
		return true
	}
	ask := func(seq uint64) []scanned {
		return []scanned{{TurnEvent: TurnEvent{Seq: seq << eventShift, Event: core.StepStart{RunID: "t1"}}, shown: true, step: "m1", mark: markAsk}}
	}
	sendCut, endCut := h.Open(c) // the call of the wake that is cut off
	m.merge(ask(1), yield)
	sendCut(core.TextDelta{Text: "first"})
	m.merge(nil, yield)
	sendCut(core.TextDelta{Text: "void"}) // still streaming as the step is asked again
	m.merge(ask(2), yield)
	send, end := h.Open(c) // the next wake's call
	send(core.TextDelta{Text: "fresh"})
	m.merge(nil, yield)
	endCut()
	end()
	if len(texts) != 1 || texts[0] != "fresh" || slices.Contains(ever, "void") {
		t.Fatalf("the read showed %q, %q at the end; want the void text never shown, and the new call's %q", ever, texts, "fresh")
	}
}

// A tool call's progress goes to the turn's readers of the moment, as an
// event of the turn's run; one whose call the read has not seen start
// stays queued without holding back the items after it.
func TestHubToolProgress(t *testing.T) {
	var h hub
	c := engine.LiveCall{Key: journal.SessionKey{ID: "s1"}, Life: "life", Turn: "t1", Step: "k1"}
	send := h.Tool(c)
	send(core.ToolProgress{CallID: "c1", Data: []byte(`1`)}) // no reader yet: kept for nobody
	s := h.join(liveKey{key: c.Key, life: c.Life, turn: c.Turn}, make(chan struct{}, 1))
	send(core.ToolProgress{RunID: "k1", CallID: "c1", Data: []byte(`2`)})
	sendModel, end := h.Open(engine.LiveCall{Key: c.Key, Life: c.Life, Turn: c.Turn, Step: "m2"})
	defer end()
	sendModel(core.TextDelta{Text: "x"})
	known := func(it liveItem) bool { return it.call == "" }
	got, behind := s.take(nil, known)
	if behind || len(got) != 2 || !got[0].begin || got[1].ev.(core.TextDelta).Text != "x" {
		t.Fatalf("took %+v: want the model call's items past the unknown call's progress", got)
	}
	got, _ = s.take(nil, all)
	if len(got) != 1 || got[0].call != "c1" {
		t.Fatalf("took %+v: want the progress once its call is known", got)
	}
	if p := got[0].ev.(core.ToolProgress); p.RunID != "t1" || string(p.Data) != "2" {
		t.Errorf("progress %+v: want the turn's RunID and the second report only", p)
	}
}

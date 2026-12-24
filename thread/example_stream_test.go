package thread_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"net/http"
	"net/http/httptest"
	"strconv"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/thread"
)

// A front end streams a turn's events to the browser as server-sent
// events. Here the browser connects while the model is mid-answer: it
// gets the step's StepStart, the text so far in one delta, then the rest
// as the model writes it, each delta with Seq 0.
//
// The browser keeps one rule: on a step event it drops what it showed
// for that step; a step's text is the deltas after its last step event.
// An event with a Seq above 0 carries it as its id and a live one
// carries none, so a browser that reconnects resumes after the last
// recorded event it saw (Last-Event-ID) and the rule keeps its text
// whole: a step it was showing starts again with a step event. The data
// is JSON, so a newline in the text cannot break the framing.
func ExampleTurn_Events_serverSentEvents() {
	ctx := context.Background()
	model := &typist{parts: []string{"Hello", " there."}, typed: make(chan struct{}), more: make(chan struct{})}
	s, worker := local(thread.Memory(), core.New(model, core.Name("assistant")))
	sent, _ := s.Send(ctx, core.User("hi"))
	woke := make(chan error, 1)
	go func() { _, err := worker.Wake(ctx, s.Key()); woke <- err }()
	<-model.typed // "Hello" is out; the model waits to write the rest

	mux := http.NewServeMux()
	mux.HandleFunc("GET /turns/{turn}/events", func(w http.ResponseWriter, r *http.Request) {
		turn := s.Turn(r.PathValue("turn"))
		last, _ := strconv.ParseUint(r.Header.Get("Last-Event-ID"), 10, 64)
		w.Header().Set("Content-Type", "text/event-stream")
		for ev, err := range turn.Events(r.Context(), thread.After(last)) {
			if err != nil {
				return // the browser reconnects with Last-Event-ID
			}
			switch e := ev.Event.(type) {
			case core.StepStart:
				sse(w, ev.Seq, "step", map[string]int{"index": e.Index})
			case core.TextDelta:
				sse(w, ev.Seq, "delta", map[string]string{"text": e.Text})
			case core.ToolFinish:
				sse(w, ev.Seq, "tool", map[string]string{"name": e.Name})
			case core.RunFinish:
				sse(w, ev.Seq, "done", map[string]string{})
			}
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/turns/" + sent.ID() + "/events")
	if err != nil {
		panic(err)
	}
	defer func() { _ = resp.Body.Close() }()
	lines := bufio.NewScanner(resp.Body)
	for lines.Scan() {
		line := lines.Text()
		fmt.Println(line)
		if line == `data: {"text":"Hello"}` {
			close(model.more) // the browser has the text so far: let the model go on
		}
	}
	<-woke
	// Output:
	// id: 2097152
	// event: step
	// data: {"index":0}
	//
	// event: delta
	// data: {"text":"Hello"}
	//
	// event: delta
	// data: {"text":" there."}
	//
	// id: 4194304
	// event: done
	// data: {}
	//
}

// sse writes one server-sent event and flushes it to the browser. A
// live event (Seq 0, never replayed) carries no id, so the browser's
// Last-Event-ID stays the last recorded event's.
func sse(w http.ResponseWriter, seq uint64, event string, data any) {
	b, _ := json.Marshal(data)
	if seq > 0 {
		_, _ = fmt.Fprintf(w, "id: %d\n", seq)
	}
	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}

// typist is a scripted model that writes its first part, reports it on
// typed and writes the rest once more is closed.
type typist struct {
	parts       []string
	typed, more chan struct{}
}

func (m *typist) Stream(ctx context.Context, _ core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(yield func(core.ModelEvent, error) bool) {
		for i, p := range m.parts {
			if i == 1 {
				close(m.typed)
				select {
				case <-m.more:
				case <-ctx.Done():
					yield(nil, ctx.Err())
					return
				}
			}
			if !yield(core.ModelTextDelta{Text: p}, nil) {
				return
			}
		}
		yield(core.ModelFinish{Reason: core.StopEndTurn, Usage: core.Usage{InputTokens: 1, OutputTokens: 2}}, nil)
	}
}

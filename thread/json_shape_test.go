package thread_test

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/thread"
)

// The package's values read and write one JSON convention: lowercase
// snake_case keys, a meaningless zero left out, and a value read back
// equal to the one written.
func TestJSONShape(t *testing.T) {
	cases := []struct {
		name string
		v    any
		into func() any
		keys []string
	}{
		{"Result", thread.Result{State: thread.TurnAnswered, Run: &core.RunResult{ID: "t1", Messages: []core.Message{core.User("hi")}}},
			func() any { return new(thread.Result) }, []string{`"state":"answered"`, `"run":`}},
		{"Result steered", thread.Result{State: thread.TurnSteered},
			func() any { return new(thread.Result) }, []string{`{"state":"steered"}`}},
		{"Status", thread.Status{OpenTurn: "t1", QueueLen: 2, OpenToolApprovals: 1, Head: 9, DueSince: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)},
			func() any { return new(thread.Status) }, []string{`"open_turn":"t1"`, `"queue_len":2`, `"open_tool_approvals":1`, `"head":9`, `"due_since":"2026-01-02T03:04:05Z"`}},
		{"Status idle", thread.Status{Head: 3},
			func() any { return new(thread.Status) }, []string{`{"queue_len":0,"open_tool_approvals":0,"head":3}`}},
		{"UnknownCall", thread.UnknownCall{ID: "u1.x", Session: thread.SessionKey{ID: "s1"}, Call: core.ToolCallPart{ID: "c1", Name: "refund", Args: json.RawMessage(`{}`)}, StartedAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), State: thread.UnknownCallClosed,
			Answer: &thread.UnknownCallAnswer{Outcome: thread.UnknownCallNotDone, By: "lea", At: time.Date(2026, 1, 2, 3, 4, 6, 0, time.UTC), Text: "none"}},
			func() any { return new(thread.UnknownCall) }, []string{`"state":"closed"`, `"started_at":"2026-01-02T03:04:05Z"`, `"answer":{"outcome":"not_done","by":"lea","at":"2026-01-02T03:04:06Z","text":"none"}`}},
		{"QueuedTurn", thread.QueuedTurn{Turn: "t2", Message: core.User("next")},
			func() any { return new(thread.QueuedTurn) }, []string{`"turn":"t2"`, `"message":`}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			b, err := json.Marshal(c.v)
			if err != nil {
				t.Fatal(err)
			}
			for _, k := range c.keys {
				if !strings.Contains(string(b), k) {
					t.Errorf("%s does not hold %s", b, k)
				}
			}
			back := c.into()
			if err := json.Unmarshal(b, back); err != nil {
				t.Fatal(err)
			}
			if got := reflect.ValueOf(back).Elem().Interface(); !reflect.DeepEqual(got, c.v) {
				t.Fatalf("read back %+v, wrote %+v", got, c.v)
			}
		})
	}
}

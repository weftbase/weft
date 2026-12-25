package core

import (
	"math/rand/v2"
	"reflect"
	"strconv"
	"testing"
)

// TestCanonicalNeedsNoRepair: a transcript canonical accepts is one rebuild
// leaves as it is, on random transcripts of every shape; and the shape a run
// writes is accepted.
func TestCanonicalNeedsNoRepair(t *testing.T) {
	rnd := rand.New(rand.NewPCG(1, 2))
	roles := []Role{RoleUser, RoleAssistant, RoleTool, RoleAssistant, RoleTool, "other"}
	accepted, withCalls := 0, 0
	for range 200_000 {
		msgs := make([]Message, rnd.IntN(5))
		calls := false
		for i := range msgs {
			msgs[i].Role = roles[rnd.IntN(len(roles))]
			for range rnd.IntN(4) {
				id := strconv.Itoa(rnd.IntN(3))
				var p Part = TextPart{Text: "t"}
				switch k := rnd.IntN(8); {
				case k < 5 && msgs[i].Role == RoleTool:
					p = ToolResultPart{CallID: id, Content: "r"}
				case k < 5 && msgs[i].Role == RoleAssistant, k == 5:
					p = ToolCallPart{ID: id, Name: "n"}
				case k == 6:
					p = ToolResultPart{CallID: id}
				}
				msgs[i].Content = append(msgs[i].Content, p)
			}
			calls = calls || msgs[i].Role == RoleTool
		}
		if !canonical(msgs) {
			continue
		}
		accepted++
		if calls {
			withCalls++
		}
		if got := rebuild(msgs, false); !reflect.DeepEqual(got, msgs) {
			t.Fatalf("canonical, but repair changes it:\n%#v\nto\n%#v", msgs, got)
		}
	}
	if accepted < 1000 || withCalls < 100 {
		t.Fatalf("%d accepted, %d with tool messages: the test covers too little", accepted, withCalls)
	}
	wide := Message{Role: RoleAssistant}
	answers := Message{Role: RoleTool}
	for i := range maxCanonicalCalls {
		wide.Content = append(wide.Content, ToolCallPart{ID: strconv.Itoa(i)})
		answers.Content = append(answers.Content, ToolResultPart{CallID: strconv.Itoa(i)})
	}
	if !canonical([]Message{User("x"), wide, answers, Assistant("y")}) {
		t.Error("a run's own shape is not canonical")
	}
	wide.Content = append(wide.Content, ToolCallPart{ID: "one more"})
	answers.Content = append(answers.Content, ToolResultPart{CallID: "one more"})
	if canonical([]Message{wide, answers}) {
		t.Error("more calls than canonical compares")
	}
}

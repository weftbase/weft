package core

import (
	"encoding/json"
	"strings"
	"testing"
)

// TestWireFormsEncodeAlike: the forms records encode are byte for byte the
// json.Marshal of the values they stand for, an error where that is one.
func TestWireFormsEncodeAlike(t *testing.T) {
	texts := []string{"", "word ", "a <b> & \"c\" \\ \u2028 \u2029 é 🙂 \x00\t\r\n\xff\xc3 \ufffd", strings.Repeat("<", 9000)}
	args := []json.RawMessage{nil, {}, []byte("  "), []byte(`{}`), []byte(` { "a" : "<\u003c\u2028" , "a":1.50e2, "b":[ ] } `), []byte(`{"cut":`), []byte("\xff"), []byte("\"\xff\"")}
	alike := func(want, wire any) {
		t.Helper()
		w, werr := json.Marshal(want)
		g, gerr := recordJSON(wire)
		if (werr == nil) != (gerr == nil) || werr == nil && string(w) != g {
			t.Errorf("%#v encodes as\n%s (%v)\nwant\n%s (%v)", want, g, gerr, w, werr)
		}
	}
	alike([]Message(nil), messagesWire(nil))
	alike([]Message{}, messagesWire([]Message{}))
	alike([]Message{{Role: "x"}, {Content: []Part{}}, {Content: []Part{nil, &TextPart{Text: "<"}}}},
		messagesWire([]Message{{Role: "x"}, {Content: []Part{}}, {Content: []Part{nil, &TextPart{Text: "<"}}}}))
	for _, s := range texts {
		for _, ev := range []Event{
			RunStart{ID: s}, StepStart{RunID: s, Index: 1}, TextDelta{RunID: s, Text: s}, ReasoningDelta{RunID: s, Text: s},
			ToolArgsDelta{RunID: s, Name: s, Args: s}, ToolFinish{RunID: s, Seq: 3, CallID: s, Name: s, Content: s, IsError: s != ""},
			Steered{Messages: []Message{User(s)}}, Nested{Event: TextDelta{Text: s}}, &TextDelta{Text: s},
		} {
			alike(ev, eventWire(ev))
		}
		for _, a := range args {
			alike(ToolStart{Args: a, Name: s}, eventWire(ToolStart{Args: a, Name: s}))
			msgs := []Message{User(s), {Role: RoleAssistant, Content: []Part{
				ReasoningPart{Text: s, Signature: s, Provider: s}, TextPart{Text: s}, ToolCallPart{ID: s, Name: s, Args: a, Signature: s, Provider: s},
				ToolResultPart{CallID: s, Name: s, Content: s, IsError: true}, FilePart{MediaType: s, Data: a, URL: s}}}}
			alike(msgs, messagesWire(msgs))
		}
	}
}

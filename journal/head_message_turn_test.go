package journal

import (
	"encoding/json"
	"testing"
)

// A steer or note head naming the message's turn decodes in this
// reader. A reader built before message_turn_id decodes the same bytes
// into its own head, which has no such field, with no error and the
// other fields intact: head decoding accepts fields it does not know
// (docs/journal-format.md §4), so the key needs no min_reader.
func TestMessageTurnIDIsAdditive(t *testing.T) {
	recs := goldenRecords(t)
	for _, name := range []string{"record_steer_message", "record_note_message"} {
		b, err := CanonicalEnvelope(recs[name])
		if err != nil {
			t.Fatal(err)
		}
		r, err := DecodeEnvelope(b)
		if err != nil {
			t.Fatalf("%s: DecodeEnvelope: %v", name, err)
		}
		switch r.Kind {
		case KindSteer:
			var h SteerHead
			if err := json.Unmarshal(r.Head, &h); err != nil || h != (SteerHead{TurnID: "t1", InputID: "4", MessageTurnID: "t2"}) {
				t.Fatalf("%s: %+v, %v", name, h, err)
			}
			var prev struct {
				TurnID  string `json:"turn_id,omitempty"`
				InputID string `json:"input_id,omitempty"`
			}
			if err := json.Unmarshal(r.Head, &prev); err != nil || prev.TurnID != "t1" || prev.InputID != "4" {
				t.Fatalf("%s in the previous reader: %+v, %v", name, prev, err)
			}
		case KindInbox:
			var h NoteHead
			if err := json.Unmarshal(r.Head, &h); err != nil || h != (NoteHead{InputID: "6", Reason: NoteBusy, MessageTurnID: "t3"}) {
				t.Fatalf("%s: %+v, %v", name, h, err)
			}
			var prev struct {
				InputID string `json:"input_id,omitempty"`
				Reason  string `json:"reason,omitempty"`
			}
			if err := json.Unmarshal(r.Head, &prev); err != nil || prev.InputID != "6" || prev.Reason != NoteBusy {
				t.Fatalf("%s in the previous reader: %+v, %v", name, prev, err)
			}
		default:
			t.Fatalf("%s: kind %s", name, r.Kind)
		}
	}
}

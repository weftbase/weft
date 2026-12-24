package engine_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
)

// pairedShape is the transcript rule every provider's request needs and
// a delivery must keep: an assistant message with tool calls is followed
// at once by one tool message answering each of its calls, once; a tool
// message follows such an assistant message; nothing (a steer, a
// delivery notice, a turn's input) sits between a call and its result.
func pairedShape(tr []core.Message) error {
	for i, m := range tr {
		switch m.Role {
		case core.RoleAssistant:
			var calls []string
			for _, p := range m.Content {
				if c, ok := p.(core.ToolCallPart); ok {
					calls = append(calls, c.ID)
				}
			}
			if len(calls) == 0 {
				continue
			}
			if i+1 >= len(tr) || tr[i+1].Role != core.RoleTool {
				return fmt.Errorf("message %d calls %v and message %d is not their results", i, calls, i+1)
			}
			var got []string
			for _, p := range tr[i+1].Content {
				if r, ok := p.(core.ToolResultPart); ok {
					got = append(got, r.CallID)
				}
			}
			if strings.Join(got, ",") != strings.Join(calls, ",") {
				return fmt.Errorf("message %d calls %v, message %d answers %v", i, calls, i+1, got)
			}
		case core.RoleTool:
			if i == 0 || tr[i-1].Role != core.RoleAssistant {
				return fmt.Errorf("tool message %d does not follow an assistant message", i)
			}
		}
	}
	return nil
}

// shapeModel is a parent's model that calls the Async child tool
// ("research it"), a lookup that waits for approval ("look it up"), or
// both in one step (anything else); it says "noted" when a
// delivery notice is the last thing it was shown and "done" after
// results; it keeps every transcript it is asked with.
type shapeModel struct{ asked [][]core.Message }

func (m *shapeModel) Respond(_ context.Context, req Request) (Response, error) {
	m.asked = append(m.asked, CloneMessages(req.Transcript))
	last := req.Transcript[len(req.Transcript)-1]
	switch {
	case last.Role == core.RoleUser && strings.HasPrefix(last.Text(), "[weft] "):
		return Say("noted"), nil
	case last.Role == core.RoleTool:
		return Say("done"), nil
	}
	research := Call{ID: "r1", Name: toolResearch, Args: json.RawMessage(researchArgs)}
	lookup := Call{ID: "l1", Name: ToolLookup, Args: json.RawMessage(`{"q":"order 7"}`)}
	switch last.Text() {
	case "research it":
		return CallTools(research), nil
	case "look it up":
		return CallTools(lookup), nil
	}
	return CallTools(research, lookup), nil
}

// shapeEnv is a deliverEnv whose parent's step also calls a lookup that
// waits for a person, so the child can answer while a call of the same
// step is unanswered.
func shapeEnv(t *testing.T, b string) (*delegEnv, *shapeModel) {
	p := deliverEnv(t, b, true)
	lookup := p.world.SafeTool(ToolLookup)
	lookup.Approval = true
	p.parentTools = append(p.parentTools, lookup)
	m := &shapeModel{}
	p.parentResponder = modelFunc(m.Respond)
	return p, m
}

// A delivery never sits between a tool call and its result, whatever the
// parent is doing when the child answers (design §2.10): every
// transcript the parent's model is asked with keeps each call paired
// with its result, the notice reaches the model as a user message after
// them, and a delivered turn starts after a turn that ended on a final
// answer or was canceled with a call waiting.
func TestDeliveryKeepsCallsPaired(t *testing.T) {
	cases := map[string]func(t *testing.T, p *delegEnv){
		// The child answers while the step's lookup waits for approval:
		// the notice is a steer of the parked turn, shown after the
		// step's results once the lookup ran.
		"steer_with_a_call_unanswered": func(t *testing.T, p *delegEnv) {
			p.offer("m1", "research and look it up")
			if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
				t.Fatal(err)
			}
			_, ck := p.childOf()
			p.answered(ck)
			if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
				t.Fatal(err)
			}
			if s := p.fold(); s.Turn() == nil || s.Turn().Ended || len(s.Turn().Steers) != 1 {
				tr := s.Turn()
				t.Fatalf("turn %+v, want the open turn steered once", tr)
			}
			ws := p.waitsOf(p.k)
			if len(ws) != 1 {
				t.Fatalf("waits %d, want the lookup's", len(ws))
			}
			if _, err := (Inbox{Store: p.store}).Decide(ctx, p.k, user, "d1", DecisionFor(ws[0], OutcomeApprove), SigningKey{}); err != nil {
				t.Fatal(err)
			}
			p.drive()
		},
		// A later turn is canceled while its lookup waits; the child's
		// answer then starts a delivered turn after a turn that ended on
		// its call with no final answer.
		"turn_start_after_a_canceled_turn": func(t *testing.T, p *delegEnv) {
			_, ck := p.started()
			p.offer("m2", "look it up")
			if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
				t.Fatal(err)
			}
			if _, err := (Inbox{Store: p.store}).Cancel(ctx, p.k, user, "c2", turnOf("m2")); err != nil {
				t.Fatal(err)
			}
			if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
				t.Fatal(err)
			}
			if s := p.fold(); len(s.Turns) != 2 || !s.Turns[1].Ended {
				t.Fatalf("turns %d, want the second one ended", len(s.Turns))
			}
			p.answered(ck)
			p.drive()
		},
		// The parent rests on a final answer when the child answers: the
		// delivered turn starts right after it.
		"turn_start_after_a_final_answer": func(t *testing.T, p *delegEnv) {
			_, ck := p.started()
			p.answered(ck)
			p.drive()
		},
	}
	for name, run := range cases {
		for _, b := range backends {
			t.Run(name+"/"+b, func(t *testing.T) {
				p, m := shapeEnv(t, b)
				run(t, p)
				var noticed bool
				for i, tr := range m.asked {
					if err := pairedShape(tr); err != nil {
						t.Fatalf("ask %d: %v\n%s", i, err, dump(tr))
					}
					last := tr[len(tr)-1]
					if last.Role == core.RoleUser && strings.HasPrefix(last.Text(), "[weft] Subagent ") {
						noticed = true
					}
				}
				if !noticed {
					t.Fatalf("no ask ended on the delivery notice:\n%v", m.asked)
				}
			})
		}
	}
}

// dump is a transcript, one message per line, for a failure message.
func dump(tr []core.Message) string {
	var b strings.Builder
	for i, m := range tr {
		fmt.Fprintf(&b, "%d %s:", i, m.Role)
		for _, p := range m.Content {
			switch p := p.(type) {
			case core.ToolCallPart:
				fmt.Fprintf(&b, " call(%s)", p.ID)
			case core.ToolResultPart:
				fmt.Fprintf(&b, " result(%s)", p.CallID)
			case core.TextPart:
				fmt.Fprintf(&b, " %q", p.Text)
			}
		}
		b.WriteByte('\n')
	}
	return b.String()
}

// The notice's text is what the adapter conformance rows require
// verbatim in a user message (core/wefttest/conformance, delivery.go):
// a change here changes the rows' deliveryNotice in the same commit.
func TestDeliveryNoticeText(t *testing.T) {
	const child = "c68125bb637d890566b6336f5ae89d0c5"
	want := `[weft] Subagent "research" (session ` + child + `) has finished. Call research_result with id "` + child + `" to read its answer.`
	if got := DeliveryNotice("research", child, "ok").Text(); got != want {
		t.Fatalf("notice %q, want %q", got, want)
	}
}

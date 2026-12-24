package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
)

// The delivery rows (design §2.10): weft/thread tells a parent's model
// that a background subagent finished with a user-role notice, as a steer
// of the open turn or as the input of a turn it starts. Each row feeds
// one transcript shape a delivery produces to the model through the
// public API and checks what the model was asked: at the model seam for
// every model, and in the request the adapter built when Caps.Wire is
// set. The rules are the ones every provider's API states for message
// order: a call is answered at once by its results and nothing sits
// between them, every result answers a call of the message before it, no
// message or text block is empty, and the notice reaches the model
// verbatim as user content (not dropped, not moved into the system text,
// not attributed to the assistant).

// WirePartKind is the kind of a WirePart.
type WirePartKind string

// The part kinds of a WireRequest.
const (
	// WireText is text the message carries.
	WireText WirePartKind = "text"
	// WireCall is a tool call the assistant made.
	WireCall WirePartKind = "call"
	// WireResult is a tool call's result.
	WireResult WirePartKind = "result"
)

// WireRequest is one provider request in the suite's neutral form: what
// an adapter's test reads back from the body it sent, so the delivery
// rows can check the order of its messages without knowing the vendor's
// wire format.
type WireRequest struct {
	// System is the system text as sent; "" when none.
	System string
	// Messages are the request's messages in order.
	Messages []WireMessage
}

// WireMessage is one message of a WireRequest.
type WireMessage struct {
	// Role is "user", "assistant" or "tool" (a provider whose tool
	// results travel in user messages reports "user"; Gemini's "model"
	// is "assistant").
	Role string
	// Parts are the message's blocks in order: images, reasoning and
	// other blocks the rows do not check are left out.
	Parts []WirePart
}

// WirePart is one block of a WireMessage.
type WirePart struct {
	Kind WirePartKind
	// ID is a call's id (WireCall) or the id of the call a result answers
	// (WireResult).
	ID string
	// Text is a text block's text (WireText) or a result's content
	// (WireResult).
	Text string
}

// WireModel wraps a model whose requests a RecordingFixtureServer
// captured, with the adapter's reader of one request body, so the
// delivery rows can check the request the adapter built. An adapter that
// sets Caps.Wire returns one from newModel for every delivery row.
type WireModel struct {
	Model  core.Model
	Bodies func() []string
	// Read turns one recorded request body into the neutral form.
	Read func(body string) (WireRequest, error)
	// Golden, when set, is the directory of the rows' golden request
	// files: each row's body, indented, is compared with <Golden>/<row>.json
	// (wefttest.Golden; `go test ./... -update` writes them).
	Golden string
}

// Stream implements core.Model by forwarding.
func (m WireModel) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return m.Model.Stream(ctx, req)
}

// Info forwards the wrapped model's identity.
func (m WireModel) Info() core.ModelInfo { return core.InfoOf(m.Model) }

// RecordedBodies exposes the captured request bodies, in request order.
func (m WireModel) RecordedBodies() []string { return m.Bodies() }

// deliveryChild is the child session the rows' notices name.
const deliveryChild = "c68125bb637d890566b6336f5ae89d0c5"

// deliveryNotice is the notice weft/thread writes when the child of a
// "research" subagent call finishes (engine.DeliveryNotice, pinned by the
// engine's tests): the text the rows require verbatim in a user message.
const deliveryNotice = `[weft] Subagent "research" (session ` + deliveryChild + `) has finished. Call research_result with id "` + deliveryChild + `" to read its answer.`

// deliveryRow is one transcript shape a delivery produces.
type deliveryRow struct {
	name string
	// transcript is what the model is asked with.
	transcript []core.Message
	// wantResults are the call ids whose results the request must carry
	// right after their call, in this order; a result core synthesises
	// for a dangling call included.
	wantResults []string
}

func call(id, name, args string) core.Part {
	return core.ToolCallPart{ID: id, Name: name, Args: json.RawMessage(args)}
}

func result(id, name, content string, isErr bool) core.Part {
	return core.ToolResultPart{CallID: id, Name: name, Content: content, IsError: isErr}
}

func msg(role core.Role, parts ...core.Part) core.Message {
	return core.Message{Role: role, Content: parts}
}

// deliveryRows are the shapes: a steer after a step's results, a steer
// the engine could only have misplaced (core's repair must still keep
// the request valid), a delivered turn start after a final answer, after
// a turn that ended on a tool result, after a turn cut off with a call
// unanswered, after a user message no answer followed, and the whole
// round trip of an Async subagent (receipt, notice, research_result).
func deliveryRows() []deliveryRow {
	ask := core.User("Research the options, and look up order 7.")
	receipt := result("r1", "research", "background task accepted; receipt "+deliveryChild, false)
	research := call("r1", "research", `{"prompt":"the options"}`)
	probe := call("p1", "probe", `{"n":7}`)
	notice := core.User(deliveryNotice)
	return []deliveryRow{
		{
			// A delivery steer of an open turn: after the step's calls
			// and their results, before the next model call.
			name: "delivery_steer",
			transcript: []core.Message{
				ask,
				msg(core.RoleAssistant, research, probe),
				msg(core.RoleTool, receipt, result("p1", "probe", `{"n":7,"doubled":14}`, false)),
				notice,
			},
			wantResults: []string{"r1", "p1"},
		},
		{
			// The steer landed while p1 was unanswered. The engine shows
			// it after the step's results (its tests pin that it never
			// places it between); were it misplaced, core's repair answers
			// the calls before it and drops the stray results, so the
			// adapter is never asked with a message between a call and
			// its result.
			name: "delivery_steer_before_results",
			transcript: []core.Message{
				ask,
				msg(core.RoleAssistant, research, probe),
				notice,
				msg(core.RoleTool, receipt, result("p1", "probe", `{"n":7,"doubled":14}`, false)),
			},
			wantResults: []string{"r1", "p1"},
		},
		{
			// A delivered turn start after a turn that ended on a final
			// answer.
			name: "delivery_turn_start",
			transcript: []core.Message{
				ask,
				msg(core.RoleAssistant, research),
				msg(core.RoleTool, receipt),
				core.Assistant("Started the research."),
				notice,
			},
			wantResults: []string{"r1"},
		},
		{
			// After a turn that ended on a tool result (canceled after its
			// calls answered): results, then the notice.
			name: "delivery_turn_start_after_tool_result",
			transcript: []core.Message{
				ask,
				msg(core.RoleAssistant, research),
				msg(core.RoleTool, receipt),
				core.Assistant("Started the research."),
				core.User("Look up order 7."),
				msg(core.RoleAssistant, probe),
				msg(core.RoleTool, result("p1", "probe", "canceled: the turn was canceled", true)),
				notice,
			},
			wantResults: []string{"r1", "p1"},
		},
		{
			// After a turn cut off with a call unanswered: core's repair
			// answers it before the notice.
			name: "delivery_turn_start_dangling_call",
			transcript: []core.Message{
				ask,
				msg(core.RoleAssistant, research),
				msg(core.RoleTool, receipt),
				core.Assistant("Started the research."),
				core.User("Look up order 7."),
				msg(core.RoleAssistant, probe),
				notice,
			},
			wantResults: []string{"r1", "p1"},
		},
		{
			// After a turn whose model never answered: two user messages
			// in a row.
			name: "delivery_turn_start_after_user",
			transcript: []core.Message{
				ask,
				msg(core.RoleAssistant, research),
				msg(core.RoleTool, receipt),
				core.Assistant("Started the research."),
				core.User("And the price?"),
				notice,
			},
			wantResults: []string{"r1"},
		},
		{
			// The round trip: the Async call's receipt, later the notice,
			// then the model's research_result call and its answer.
			name: "delivery_round_trip",
			transcript: []core.Message{
				ask,
				msg(core.RoleAssistant, research),
				msg(core.RoleTool, receipt),
				core.Assistant("Started the research."),
				notice,
				msg(core.RoleAssistant, call("x1", "research_result", `{"id":"`+deliveryChild+`"}`)),
				msg(core.RoleTool, result("x1", "research_result", "Three options fit; the second is cheapest.", false)),
			},
			wantResults: []string{"r1", "x1"},
		},
	}
}

// runDelivery runs the delivery rows.
func runDelivery(t *testing.T, caps Caps, newModel func(t *testing.T, name string) core.Model, detector *contractDetector) {
	t.Helper()
	for _, row := range deliveryRows() {
		t.Run(row.name, func(t *testing.T) {
			m := newModel(t, row.name)
			wm, wired := m.(WireModel)
			if caps.Wire && !caps.Live && !wired {
				t.Fatal("an adapter with Caps.Wire must return a conformance.WireModel for the delivery rows")
			}
			var seen []core.ModelRequest
			record := func(next core.Model) core.Model {
				return seamModel{next: next, seen: &seen}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			_, err := core.New(m, probeTool(), core.WrapModel(record)).Generate(ctx, core.Messages(row.transcript...))
			detector.check(err)
			if err != nil {
				t.Fatalf("the model refused the delivery shape: %v", err)
			}
			if len(seen) != 1 {
				t.Fatalf("%d model requests, want 1", len(seen))
			}
			// The model seam: what the adapter is given.
			if err := checkDelivery(seamWire(seen[0]), row.wantResults); err != nil {
				t.Fatalf("the adapter's input: %v", err)
			}
			if !caps.Wire || caps.Live {
				return
			}
			bodies := wm.RecordedBodies()
			if len(bodies) != 1 {
				t.Fatalf("%d request bodies recorded, want 1", len(bodies))
			}
			req, err := wm.Read(bodies[0])
			if err != nil {
				t.Fatalf("reading the request body: %v\n%s", err, bodies[0])
			}
			if err := checkDelivery(req, row.wantResults); err != nil {
				t.Fatalf("the request the adapter built: %v\n%s", err, bodies[0])
			}
			if wm.Golden != "" {
				var b bytes.Buffer
				if err := json.Indent(&b, []byte(bodies[0]), "", "  "); err != nil {
					t.Fatalf("the request body is not JSON: %v", err)
				}
				b.WriteByte('\n')
				wefttest.Golden(t, filepath.Join(wm.Golden, row.name+".json"), b.Bytes())
			}
		})
	}
}

// seamModel records each request it forwards: what the adapter is asked.
type seamModel struct {
	next core.Model
	seen *[]core.ModelRequest
}

func (m seamModel) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	*m.seen = append(*m.seen, req)
	return m.next.Stream(ctx, req)
}

// seamWire is a model request in the neutral form.
func seamWire(req core.ModelRequest) WireRequest {
	out := WireRequest{System: req.System}
	for _, m := range req.Messages {
		wm := WireMessage{Role: string(m.Role)}
		for _, p := range m.Content {
			switch p := p.(type) {
			case core.TextPart:
				wm.Parts = append(wm.Parts, WirePart{Kind: WireText, Text: p.Text})
			case core.ToolCallPart:
				wm.Parts = append(wm.Parts, WirePart{Kind: WireCall, ID: p.ID})
			case core.ToolResultPart:
				wm.Parts = append(wm.Parts, WirePart{Kind: WireResult, ID: p.CallID, Text: p.Content})
			}
		}
		out.Messages = append(out.Messages, wm)
	}
	return out
}

// checkDelivery checks req against the rules every provider states, and
// that the notice reaches the model as user content: wantResults are the
// call ids whose results must follow their calls, in order.
func checkDelivery(req WireRequest, wantResults []string) error {
	if strings.Contains(req.System, deliveryNotice) {
		return fmt.Errorf("the notice was moved into the system text")
	}
	var (
		answered []string
		noticed  bool
	)
	for i := 0; i < len(req.Messages); i++ {
		m := req.Messages[i]
		if len(m.Parts) == 0 {
			return fmt.Errorf("message %d (%s) is empty", i, m.Role)
		}
		var calls []string
		for _, p := range m.Parts {
			switch p.Kind {
			case WireText:
				if p.Text == "" {
					return fmt.Errorf("message %d (%s) holds an empty text block", i, m.Role)
				}
				if strings.Contains(p.Text, deliveryNotice) {
					if m.Role != "user" {
						return fmt.Errorf("the notice is in a %s message (%d), not a user one", m.Role, i)
					}
					noticed = true
				}
			case WireCall:
				if m.Role != "assistant" {
					return fmt.Errorf("a call in a %s message (%d)", m.Role, i)
				}
				calls = append(calls, p.ID)
			case WireResult:
				return fmt.Errorf("message %d (%s): result for %q answers no call of the message before it", i, m.Role, p.ID)
			}
		}
		if len(calls) == 0 {
			continue
		}
		// The calls' results come next, before anything else: in the
		// tool messages that follow (one per result, or one batch), or
		// at the head of the next user message.
		pending := slices.Clone(calls)
		for len(pending) > 0 {
			i++
			if i >= len(req.Messages) || req.Messages[i].Role == "assistant" {
				return fmt.Errorf("calls %v are not answered right after the message that made them", pending)
			}
			rm := req.Messages[i]
			if len(rm.Parts) == 0 {
				return fmt.Errorf("message %d (%s) is empty", i, rm.Role)
			}
			j := 0
			for ; j < len(rm.Parts) && rm.Parts[j].Kind == WireResult && len(pending) > 0; j++ {
				k := slices.Index(pending, rm.Parts[j].ID)
				if k < 0 {
					return fmt.Errorf("message %d: result for %q answers no call still open (%v)", i, rm.Parts[j].ID, pending)
				}
				answered = append(answered, rm.Parts[j].ID)
				pending = slices.Delete(pending, k, k+1)
			}
			if j == 0 {
				return fmt.Errorf("message %d (%s) sits between calls %v and their results", i, rm.Role, pending)
			}
			// Text may follow the last result in the same user message
			// (a provider that merges turns); nothing else may.
			for _, p := range rm.Parts[j:] {
				switch {
				case len(pending) > 0:
					return fmt.Errorf("message %d mixes other content into calls %v's results", i, pending)
				case p.Kind != WireText:
					return fmt.Errorf("message %d holds a %s after its results", i, p.Kind)
				case p.Text == "":
					return fmt.Errorf("message %d (%s) holds an empty text block", i, rm.Role)
				case strings.Contains(p.Text, deliveryNotice):
					if rm.Role != "user" {
						return fmt.Errorf("the notice is in a %s message (%d), not a user one", rm.Role, i)
					}
					noticed = true
				}
			}
		}
	}
	if wantResults != nil && !noticed {
		return fmt.Errorf("the notice is missing: no user message carries it verbatim")
	}
	if wantResults != nil && !slices.Equal(answered, wantResults) {
		return fmt.Errorf("results answered %v, want %v", answered, wantResults)
	}
	return nil
}

package core_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
)

// EditToolCall runs a parked call on the decider's arguments, and the
// model's result for it starts with the pinned line naming them (ADR
// 0007, amendment 2026-11-04): the model learns what actually ran.
func TestEditToolCallPinnedPrefix(t *testing.T) {
	var got string
	refund := core.Tool("refund", "Refund.", func(_ context.Context, in struct {
		Amount int `json:"amount"`
	}) (string, error) {
		b, _ := json.Marshal(in)
		got = string(b)
		return "refunded", nil
	}, core.RequireApproval())
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"amount":900}`}),
		wefttest.Say("done"),
	)
	agent := core.New(model, refund)
	res, err := agent.Generate(context.Background(), core.Prompt("refund"))
	if err != nil || len(res.ToolApprovals) != 1 {
		t.Fatalf("park: %v, %+v", err, res)
	}
	res, err = agent.Generate(context.Background(), res.Resume(core.EditToolCall("c1", json.RawMessage(`{"amount":40}`))))
	if err != nil {
		t.Fatal(err)
	}
	if got != `{"amount":40}` {
		t.Fatalf("the handler ran on %s, want the edited arguments", got)
	}
	want := "EDITED: the call ran with the arguments {\"amount\":40}\nrefunded"
	for _, m := range res.Messages {
		for _, p := range m.Content {
			if r, ok := p.(core.ToolResultPart); ok && r.CallID == "c1" && r.Content != want {
				t.Fatalf("result = %q, want %q", r.Content, want)
			}
		}
	}
}

// C7, rule 8: an edited call's result — the EDITED line and the tool's
// output — is capped as one: never past MaxResultBytes (plus the
// marker), the pinned line intact, the marker the model sees present.
func TestEditedResultIsCapped(t *testing.T) {
	pay := core.Tool("pay", "Pay.", func(context.Context, struct {
		Memo string `json:"memo"`
	}) (string, error) {
		return strings.Repeat("x", 100), nil
	}, core.RequireApproval(), core.MaxResultBytes(64))
	agent := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{"memo":"a"}`}),
		wefttest.Say("done"),
		wefttest.Say("done"),
	), pay)
	res, err := agent.Generate(context.Background(), core.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	edited := `{"memo":"` + strings.Repeat("y", 4000) + `"}`
	res2, err := agent.Generate(context.Background(), res.Resume(core.EditToolCall("c1", json.RawMessage(edited))))
	if err != nil {
		t.Fatal(err)
	}
	var got string
	for _, m := range res2.Messages {
		for _, p := range m.Content {
			if r, ok := p.(core.ToolResultPart); ok && r.CallID == "c1" {
				got = r.Content
			}
		}
	}
	full := "EDITED: the call ran with the arguments " + edited + "\n" + strings.Repeat("x", 100)
	want := full[:64] + fmt.Sprintf("\n…[truncated %d bytes]", len(full)-64)
	if got != want {
		t.Errorf("result = %q\nwant %q", got, want)
	}
}

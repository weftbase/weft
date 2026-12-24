package thread_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// A call whose arguments the model wrote as broken JSON costs the model
// one error result, not the session: the turn records it and goes on.
func TestTurnSurvivesMalformedArgs(t *testing.T) {
	ran := 0
	save := core.Tool("save", "Save.", func(context.Context, struct {
		N int `json:"n"`
	}) (string, error) {
		ran++
		return "ok", nil
	}, core.NoApproval())
	model := wefttest.Script(
		wefttest.Raw(core.ModelToolCall{ID: "c1", Name: "save", Args: json.RawMessage(`{"n":1,}`)}, core.ModelFinish{Reason: core.StopToolCalls}),
		wefttest.Say("done"))
	s, stop := served(thread.Memory(), core.New(model, save))
	defer stop()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	res, err := turn.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if ran != 0 || res.Run.Text() != "done" {
		t.Errorf("ran %d, text %q; want 0 and done", ran, res.Run.Text())
	}
	sent := model.LastRequest().Messages
	last, ok := sent[len(sent)-1].Content[0].(core.ToolResultPart)
	if !ok || !last.IsError || !strings.Contains(last.Content, "INVALID_INPUT") {
		t.Errorf("the model reads %+v", sent[len(sent)-1])
	}
}

package anthropic_test

import (
	"context"

	"github.com/weftbase/weft"
	"github.com/weftbase/weft/anthropic"
)

// Constructing a model performs no I/O; a key ($ANTHROPIC_API_KEY) is
// read only when a run starts. Swap providers by swapping this one line.
// Request parameters — thinking, temperature, max tokens — are the
// agent's (or the run's), whatever the provider.
func ExampleModel() {
	m := anthropic.Model("claude-sonnet-5", anthropic.PromptCache())
	echo := weft.Tool("echo", "Echo a message.", func(ctx context.Context, in struct {
		Message string `json:"message" jsonschema:"the text to repeat"`
	}) (string, error) {
		return in.Message, nil
	}, weft.NoApproval())
	agt := weft.New(m, echo, weft.Thinking(weft.ThinkingConfig{Level: weft.ThinkMedium}))
	_ = agt // a run is agt.Generate(ctx, weft.Prompt("Echo: hello"))
}

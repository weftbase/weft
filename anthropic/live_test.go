//go:build live

package anthropic_test

import (
	"context"
	"iter"
	"os"
	"testing"

	"github.com/weftbase/weft/anthropic"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest/conformance"
)

// TestConformanceLive runs the suite against the real API. Never in CI
// (no keys there); a release-time manual step:
//
//	ANTHROPIC_API_KEY=... ANTHROPIC_MODEL=claude-... go test -tags live ./...
func TestConformanceLive(t *testing.T) {
	key := os.Getenv("ANTHROPIC_API_KEY")
	if key == "" {
		t.Skip("ANTHROPIC_API_KEY not set; the live suite is a release-time manual step")
	}
	name := os.Getenv("ANTHROPIC_MODEL")
	if name == "" {
		name = "claude-sonnet-5"
	}
	conformance.Run(t, conformance.Caps{
		Reasoning:  true,
		Files:      true,
		Sequential: true,
		Usage:      true,
		Live:       true,
	}, func(*testing.T, string) core.Model {
		return thinking{anthropic.Model(name, anthropic.APIKey(key))}
	})
}

// thinking asks for adaptive thinking on every request that sets no
// level (the reasoning case needs it); a case that sets one keeps it.
type thinking struct{ core.Model }

func (m thinking) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	if req.Thinking.Level == core.ThinkUnset {
		req.Thinking = core.ThinkingConfig{Level: core.ThinkMedium}
	}
	return m.Model.Stream(ctx, req)
}

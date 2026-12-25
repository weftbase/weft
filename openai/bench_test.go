package openai

import (
	"context"
	"testing"

	"github.com/weftbase/weft/core"
)

// benchTool has a mid-sized schema (ten properties, one nested object,
// one array) — enough structure that conversion cost is not just one
// map allocation.
type benchInner struct {
	ID   string `json:"id"`
	Tags []int  `json:"tags,omitempty"`
}

type benchIn struct {
	A     string       `json:"a"`
	B     string       `json:"b"`
	C     string       `json:"c"`
	D     string       `json:"d"`
	E     string       `json:"e"`
	F     string       `json:"f"`
	G     string       `json:"g"`
	Inner benchInner   `json:"inner"`
	List  []benchInner `json:"list,omitempty"`
}

// BenchmarkConvertTool measures one tool's conversion, which a Model pays
// for a tool its last request did not have (adapterkit.ToolCache, ADR 0013).
func BenchmarkConvertTool(b *testing.B) {
	def := core.Tool("bench", "", func(_ context.Context, _ benchIn) (string, error) {
		return "", nil
	}, core.NoApproval())
	b.ResetTimer()
	for b.Loop() {
		convertTool(def)
	}
}

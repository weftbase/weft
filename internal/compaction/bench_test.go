package compaction

import (
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
)

// BenchmarkView: the view of a conversation of 20 results of 60 KiB.
func BenchmarkView(b *testing.B) {
	text := strings.Repeat("a line of the file\n", 60<<10/19)
	msgs := make([]core.Message, 20)
	for i := range msgs {
		msgs[i] = core.Message{Role: core.RoleTool, Content: []core.Part{core.ToolResultPart{CallID: "c", Content: text}}}
	}
	b.ReportAllocs()
	for b.Loop() {
		View(msgs)
	}
}

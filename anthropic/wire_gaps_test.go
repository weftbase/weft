package anthropic

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
)

// input_schema is required on every tool, one that takes nothing too.
func TestToolWithNoArgumentsHasAnInputSchema(t *testing.T) {
	for _, tool := range []*core.ToolDef{
		{Name: "now"},
		{Name: "now", InputSchema: &core.Schema{Type: "object"}},
	} {
		b, err := json.Marshal(convertTool(tool))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(b), `"input_schema":{"type":"object"`) {
			t.Errorf("sent %s", b)
		}
	}
}

// Compatible servers report the input tokens in message_delta, whose
// numbers are cumulative; a delta without them takes nothing away.
func TestInputUsageInMessageDelta(t *testing.T) {
	stream := func(start, delta string) string {
		return "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":" + start + "}}\n\n" +
			"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n" +
			"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\n" +
			"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n" +
			"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":" + delta + "}\n\n" +
			"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
	}
	for name, tt := range map[string]struct {
		start, delta string
		want         core.Usage
	}{
		"only in the delta": {`{"input_tokens":0,"output_tokens":0}`, `{"input_tokens":20,"cache_read_input_tokens":5,"output_tokens":7}`,
			core.Usage{InputTokens: 25, CachedInputTokens: 5, OutputTokens: 7}},
		"only at the start": {`{"input_tokens":20,"cache_read_input_tokens":5,"output_tokens":1}`, `{"output_tokens":7}`,
			core.Usage{InputTokens: 25, CachedInputTokens: 5, OutputTokens: 7}},
		"in both": {`{"input_tokens":20,"cache_read_input_tokens":5,"output_tokens":1}`, `{"input_tokens":20,"cache_read_input_tokens":5,"output_tokens":7}`,
			core.Usage{InputTokens: 25, CachedInputTokens: 5, OutputTokens: 7}},
		"grown in the delta": {`{"input_tokens":20,"cache_read_input_tokens":5,"output_tokens":1}`, `{"input_tokens":30,"output_tokens":7}`,
			core.Usage{InputTokens: 35, CachedInputTokens: 5, OutputTokens: 7}},
	} {
		t.Run(name, func(t *testing.T) {
			evs, err := collect(sseModel(t, stream(tt.start, tt.delta)), basicReq)
			if err != nil {
				t.Fatal(err)
			}
			if got := evs[len(evs)-1].(core.ModelFinish).Usage; got != tt.want {
				t.Errorf("usage %+v, want %+v", got, tt.want)
			}
		})
	}
}

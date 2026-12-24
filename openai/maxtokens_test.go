package openai

import (
	"encoding/json"
	"testing"

	"github.com/weftbase/weft/core"
)

// Each server gets the name of the output limit that its own docs give.
func TestMaxTokensNameByHost(t *testing.T) {
	n := 64
	for _, tc := range []struct{ name, env, baseURL, want string }{
		{"OpenAI", "", "", "max_completion_tokens"},
		{"z.ai", "", "https://api.z.ai/api/paas/v4", "max_tokens"},
		{"bigmodel.cn", "", "https://open.bigmodel.cn/api/paas/v4", "max_tokens"},
		{"DeepSeek", "", "https://api.deepseek.com", "max_tokens"},
		{"DeepSeek from the environment", "https://api.deepseek.com/v1", "", "max_tokens"},
		{"a host in capitals", "", "https://API.DeepSeek.com", "max_tokens"},
		{"a host that only ends like DeepSeek", "", "https://api.notdeepseek.com", "max_completion_tokens"},
		{"Moonshot", "", "https://api.moonshot.ai/v1", "max_completion_tokens"},
		{"Kimi Code", "", "https://api.kimi.com/coding/v1", "max_completion_tokens"},
		{"an unknown server", "", "http://localhost:8080/v1", "max_completion_tokens"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("OPENAI_BASE_URL", tc.env)
			var opts []Option
			if tc.baseURL != "" {
				opts = append(opts, BaseURL(tc.baseURL))
			}
			p, err := Model("m", opts...).(*model).params(core.ModelRequest{
				Messages: []core.Message{core.User("hi")},
				Params:   core.RequestParams{MaxTokens: &n},
			})
			if err != nil {
				t.Fatal(err)
			}
			b, err := json.Marshal(p)
			if err != nil {
				t.Fatal(err)
			}
			var got map[string]any
			if err := json.Unmarshal(b, &got); err != nil {
				t.Fatal(err)
			}
			for _, field := range []string{"max_tokens", "max_completion_tokens"} {
				v, sent := got[field]
				if sent != (field == tc.want) || sent && v != 64.0 {
					t.Errorf("%s = %v (sent: %t); want only %s: 64", field, v, sent, tc.want)
				}
			}
		})
	}
}

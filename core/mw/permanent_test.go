package mw_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/mw"
	"github.com/weftbase/weft/core/wefttest"
)

// A bad request the provider names by its type stays a bad request, whatever text it echoes.
func TestPermanentErrorsAreNotRetried(t *testing.T) {
	for name, err := range map[string]error{
		"anthropic, in a stream": &bodyError{200, `{"type":"error","error":{"type":"invalid_request_error","message":"tools.0.description: 'tell the customer: please wait' is too long"}}`},
		"openai, in a stream":    errors.New("received error while streaming: " + `{"type":"invalid_request_error","code":"invalid_prompt","message":"Invalid prompt: ... how do I raise my rate limit ..."}`),
		"openai quota":           errors.New("received error while streaming: " + `{"type":"insufficient_quota","code":"insufficient_quota","message":"You have hit your monthly rate limit budget; add credits."}`),
		"openai quota, a 429":    &bodyError{429, `{"type":"insufficient_quota","code":"insufficient_quota","message":"You exceeded your current quota"}`},
		"z.ai balance, a 429":    &bodyError{429, `{"code":"1113","message":"Insufficient balance or no resource package. Please recharge."}`},
	} {
		if mw.Retryable(err) {
			calls := 0
			m := mw.Retry(mw.BaseDelay(time.Millisecond))
			step := wefttest.Fail(err)
			sc := wefttest.Script(step, step, step, step, step, step)
			_, _ = core.New(sc, core.WrapModel(m)).Generate(context.Background(), core.Messages(core.User("x")))
			calls = len(sc.Requests())
			t.Errorf("%s: Retryable is true; %d requests", name, calls)
		}
	}
}

// A 429 that waiting can clear is retried, whatever other code it names.
func TestRateLimitsAreRetried(t *testing.T) {
	for _, body := range []string{
		`{"code":"1302","message":"High concurrency usage of this API"}`,
		`{"type":"tokens","code":"rate_limit_exceeded","message":"Rate limit reached"}`,
		`{}`,
	} {
		if !mw.Retryable(&bodyError{429, body}) {
			t.Errorf("a 429 with %s is not retryable", body)
		}
	}
}

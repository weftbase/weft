package mw_test

import (
	"errors"
	"testing"

	"github.com/weftbase/weft/core/mw"
)

// A throttle a gateway names with a code or type weft does not know, sent inside a stream.
func TestThrottleWithAnUnknownCode(t *testing.T) {
	const s = "received error while streaming: "
	for name, body := range map[string]string{
		"z.ai 1302":          `{"code":"1302","message":"Rate limit reached for requests"}`,
		"too_many_requests":  `{"type":"too_many_requests","code":"too_many_requests","message":"Rate limit reached, please wait"}`,
		"type requests":      `{"type":"requests","code":null,"message":"Rate limit reached for gpt in organization"}`,
		"type tokens":        `{"type":"tokens","code":"","message":"Rate limit reached for gpt: too many tokens per min"}`,
		"TooManyRequests":    `{"code":"TooManyRequestsException","message":"Too many tokens, please wait before trying again."}`,
		"generic type error": `{"type":"error","message":"rate limit exceeded"}`,
		"control: known":     `{"type":"tokens","code":"rate_limit_exceeded","message":"Rate limit reached"}`,
	} {
		err := errors.New(s + body)
		if !mw.Retryable(err) || mw.IsContextOverflow(err) {
			t.Errorf("%s: Retryable %v, IsContextOverflow %v", name, mw.Retryable(err), mw.IsContextOverflow(err))
		}
	}
}

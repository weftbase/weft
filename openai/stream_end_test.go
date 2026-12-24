package openai

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/mw"
)

// chunk is one streamed chunk with this delta and finish_reason ("" for
// none).
func chunk(delta, finish string) string {
	f := "null"
	if finish != "" {
		f = `"` + finish + `"`
	}
	return `data: {"id":"c1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":` + delta + `,"finish_reason":` + f + `}]}` + "\n\n"
}

const (
	doneMark = "data: [DONE]\n\n"
	halfText = `{"role":"assistant","content":"The refund is"}`
	callName = `{"tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"refund","arguments":""}}]}`
	callHalf = `{"tool_calls":[{"index":0,"function":{"arguments":"{\"order\":"}}]}`
	callRest = `{"tool_calls":[{"index":0,"function":{"arguments":"\"42\"}"}}]}`
)

func sseModel(t *testing.T, bodies ...string) core.Model {
	t.Helper()
	asked := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, bodies[min(asked, len(bodies)-1)])
		asked++
	}))
	t.Cleanup(srv.Close)
	c := testClient(srv)
	return Model("m", Client(&c))
}

func callsOf(evs []core.ModelEvent) (calls []string) {
	for _, ev := range evs {
		if c, ok := ev.(core.ModelToolCall); ok {
			calls = append(calls, c.Name+string(c.Args))
		}
	}
	return calls
}

// An answer is whole when the provider says so: by a finish reason or by
// its end mark. Without either, or with a word for a failure, it is a
// broken answer: an error a retry can take, and none of its calls run.
func TestAnswerWithoutAnEndIsAnError(t *testing.T) {
	for name, body := range map[string]string{
		"half a text":                      chunk(halfText, ""),
		"a tool's name":                    chunk(callName, ""),
		"half a call":                      chunk(callName, "") + chunk(callHalf, ""),
		"a whole call, then nothing":       chunk(callName, "") + chunk(callHalf, "") + chunk(callRest, ""),
		"a tool's name, then the end mark": chunk(callName, "") + doneMark,
		"half a call, then the end mark":   chunk(callName, "") + chunk(callHalf, "") + doneMark,
		"the mark only in the text":        chunk(`{"content":"data: [DONE]"}`, ""),
		"network_error":                    chunk(callName, "") + chunk(callHalf, "") + chunk(callRest, "") + chunk(`{}`, "network_error") + doneMark,
		"network_error after text":         chunk(halfText, "") + chunk(`{}`, "network_error") + doneMark,
		"insufficient_system_resource":     chunk(halfText, "") + chunk(`{}`, "insufficient_system_resource") + doneMark,
		"aborted":                          chunk(halfText, "") + chunk(`{}`, "aborted") + doneMark,
		"error":                            chunk(halfText, "") + chunk(`{}`, "error") + doneMark,
	} {
		t.Run(name, func(t *testing.T) {
			evs, err := collect(sseModel(t, body), basicReq)
			if !errors.Is(err, io.ErrUnexpectedEOF) || !mw.Retryable(err) {
				t.Errorf("err = %v, want a retryable io.ErrUnexpectedEOF", err)
			}
			if calls := callsOf(evs); len(calls) != 0 {
				t.Errorf("calls %q of a broken answer", calls)
			}
		})
	}
}

// Servers that leave out the finish reason but send the end mark work.
func TestEndMarkAloneEndsAnAnswer(t *testing.T) {
	for name, mark := range map[string]string{
		"as documented":     doneMark,
		"no space":          "data:[DONE]\n\n",
		"no blank line":     "data: [DONE]\n",
		"no newline at all": "data: [DONE]",
		"carriage returns":  "data: [DONE]\r\n\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			evs, err := collect(sseModel(t, chunk(halfText, "")+mark), basicReq)
			if err != nil || lastFinish(t, evs).Reason != core.StopEndTurn {
				t.Fatalf("err = %v, events %v", err, evs)
			}
			evs, err = collect(sseModel(t, chunk(callName, "")+chunk(callHalf, "")+chunk(callRest, "")+mark), basicReq)
			if err != nil || strings.Join(callsOf(evs), " ") != `refund{"order":"42"}` || lastFinish(t, evs).Reason != core.StopToolCalls {
				t.Fatalf("err = %v, events %v", err, evs)
			}
		})
	}
}

// A finish reason alone is enough too, and a call without arguments is
// a call with none.
func TestFinishReasonAloneEndsAnAnswer(t *testing.T) {
	evs, err := collect(sseModel(t, chunk(callName, "")+chunk(`{}`, "tool_calls")), basicReq)
	if err != nil || strings.Join(callsOf(evs), " ") != "refund{}" {
		t.Fatalf("err = %v, events %v", err, evs)
	}
}

// z.ai's words for a filtered answer and a full window mean what the
// other vendors' words mean.
func TestVendorFinishWords(t *testing.T) {
	call := chunk(callName, "") + chunk(callHalf, "") + chunk(callRest, "")
	evs, err := collect(sseModel(t, call+chunk(`{}`, "sensitive")+doneMark), basicReq)
	if err != nil || len(callsOf(evs)) != 0 || lastFinish(t, evs).Raw != "sensitive" || lastFinish(t, evs).Reason != core.StopEndTurn {
		t.Errorf("sensitive: err = %v, events %v", err, evs)
	}
	evs, err = collect(sseModel(t, call+chunk(`{}`, "model_context_window_exceeded")+doneMark), basicReq)
	if err != nil || lastFinish(t, evs).Reason != core.StopMaxTokens || lastFinish(t, evs).Raw != "model_context_window_exceeded" {
		t.Errorf("model_context_window_exceeded: err = %v, events %v", err, evs)
	}
}

// Two calls a server numbers alike stay two calls.
func TestTwoCallsWithOneIndexStayTwo(t *testing.T) {
	one := func(id, name, args string) string {
		return chunk(fmt.Sprintf(`{"tool_calls":[{"index":0,"id":%q,"type":"function","function":{"name":%q,"arguments":%q}}]}`, id, name, args), "")
	}
	evs, err := collect(sseModel(t, one("a", "refund", `{"n":1}`)+one("b", "refund", `{"n"`)+
		chunk(`{"tool_calls":[{"index":0,"function":{"arguments":":2}"}}]}`, "")+chunk(`{}`, "tool_calls")+doneMark), basicReq)
	if err != nil || strings.Join(callsOf(evs), " ") != `refund{"n":1} refund{"n":2}` {
		t.Fatalf("err = %v, calls %q", err, callsOf(evs))
	}
}

// mw.Retry asks again after an answer that broke off before any output.
func TestBrokenAnswerIsRetried(t *testing.T) {
	m := sseModel(t, chunk(`{"role":"assistant"}`, "")+chunk(`{}`, "network_error")+doneMark, chunk(`{"content":"done"}`, "stop")+doneMark)
	res, err := core.New(m, core.WrapModel(mw.Retry(mw.BaseDelay(0)))).Generate(context.Background(), core.Prompt("x"))
	if err != nil || res.Text() != "done" {
		t.Fatalf("text %q, err %v", res.Text(), err)
	}
}

// A server that gives one call a new id, and its name, on every chunk
// still sends one call: a second one starts only after whole arguments.
func TestCallWithNewIDsAndItsNameRepeatedIsOne(t *testing.T) {
	evs, err := collect(sseModel(t,
		chunk(`{"tool_calls":[{"index":0,"id":"a","type":"function","function":{"name":"look","arguments":"{\"q\":"}}]}`, "")+
			chunk(`{"tool_calls":[{"index":0,"id":"b","type":"function","function":{"name":"look","arguments":"1}"}}]}`, "tool_calls")+doneMark), basicReq)
	if err != nil {
		t.Fatal(err)
	}
	var args []string
	for _, ev := range evs {
		if c, ok := ev.(core.ModelToolCall); ok {
			args = append(args, string(c.Args))
		}
	}
	if len(args) != 1 || args[0] != `{"q":1}` {
		t.Errorf("calls with arguments %q, want one with {\"q\":1}", args)
	}
}

// Nor does an empty last chunk under a new id start a second call.
func TestEmptyChunkUnderANewIDIsNoCall(t *testing.T) {
	evs, err := collect(sseModel(t,
		chunk(`{"tool_calls":[{"index":0,"id":"a","type":"function","function":{"name":"pay","arguments":"{\"q\":1}"}}]}`, "")+
			chunk(`{"tool_calls":[{"index":0,"id":"b","type":"function","function":{"name":"pay","arguments":""}}]}`, "tool_calls")+doneMark), basicReq)
	if err != nil || strings.Join(callsOf(evs), " ") != `pay{"q":1}` {
		t.Fatalf("err = %v, calls %q, want one", err, callsOf(evs))
	}
}

package wefttest_test

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/weftbase/weft"
	"github.com/weftbase/weft/anthropic"
	"github.com/weftbase/weft/google"
	"github.com/weftbase/weft/openai"
	"github.com/weftbase/weft/wefttest"
)

// errTrapped is what the trap transport answers instead of a network
// round trip: nothing in this file ever reaches a socket.
var errTrapped = errors.New("trap transport: no network in this test")

// trapTransport stands in for http.DefaultTransport, the transport
// every first-party adapter's self-built client uses (the anthropic and
// openai SDKs default to http.DefaultClient, genai builds an
// &http.Client{} with no Transport). It counts the round trips it is
// asked for and answers each with errTrapped.
type trapTransport struct{ hits atomic.Int32 }

func (tr *trapTransport) RoundTrip(*http.Request) (*http.Response, error) {
	tr.hits.Add(1)
	return nil, errTrapped
}

// trapDefaultTransport swaps http.DefaultTransport for a trap until the
// test ends. Process-wide, like the switch: these tests never run in
// parallel (t.Setenv forbids it). Build the models after it: the
// anthropic SDK copies http.DefaultTransport when its client is built.
func trapDefaultTransport(t *testing.T) *trapTransport {
	t.Helper()
	trap := &trapTransport{}
	prev := http.DefaultTransport
	http.DefaultTransport = trap
	t.Cleanup(func() { http.DefaultTransport = prev })
	return trap
}

// liveModels are the three first-party adapters built the way a real
// program builds them: from credentials, pointing at the provider's
// default endpoint, SDK retries off so the control case ends at once.
var liveModels = map[string]func() weft.Model{
	"anthropic": func() weft.Model {
		return anthropic.Model("claude-test", anthropic.APIKey("sk-test"), anthropic.MaxRetries(0))
	},
	"openai": func() weft.Model { return openai.Model("gpt-test", openai.APIKey("sk-test"), openai.MaxRetries(0)) },
	"google": func() weft.Model { return google.Model("gemini-test", google.APIKey("test")) },
}

// Under NoLiveModels each adapter refuses before any network I/O: the
// run fails with ErrModelRequestsDenied and the trap standing in for
// the network transport is never asked for a round trip.
func TestNoLiveModelsRefusesEveryAdapterBeforeIO(t *testing.T) {
	t.Setenv("GOOGLE_GENAI_USE_VERTEXAI", "false")
	for name, build := range liveModels {
		t.Run(name, func(t *testing.T) {
			wefttest.NoLiveModels(t)
			trap := trapDefaultTransport(t)
			_, err := weft.New(build()).Generate(context.Background(), weft.Prompt("hi"))
			if !errors.Is(err, weft.ErrModelRequestsDenied) {
				t.Fatalf("err = %v, want ErrModelRequestsDenied", err)
			}
			if n := trap.hits.Load(); n != 0 {
				t.Fatalf("the transport was asked for %d round trips under NoLiveModels; want none", n)
			}
		})
	}
}

// The control that makes the case above mean something: with model
// requests allowed, the same adapters do reach the trap — so the trap
// sits where their requests go, and the refusal above is the switch,
// not a model that never sends.
func TestNoLiveModelsTrapIsOnThePath(t *testing.T) {
	t.Setenv("GOOGLE_GENAI_USE_VERTEXAI", "false")
	for name, build := range liveModels {
		t.Run(name, func(t *testing.T) {
			t.Setenv("WEFT_MODEL_REQUESTS", "allow")
			trap := trapDefaultTransport(t)
			_, err := weft.New(build()).Generate(context.Background(), weft.Prompt("hi"))
			if !errors.Is(err, errTrapped) {
				t.Fatalf("err = %v, want the trap's refusal", err)
			}
			if trap.hits.Load() == 0 {
				t.Fatalf("the adapter's request never reached http.DefaultTransport (err %v); the trap proves nothing", err)
			}
		})
	}
}

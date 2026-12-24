package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/weftbase/weft/core"
)

// Over streamable HTTP the go-sdk wraps its own transport
// failures — a 5xx / 429 answer, a dropped connection — as JSON-RPC
// errors (ErrRejected, -32005). They stay mcp_transport ("MCP
// unreachable"); only a server's own JSON-RPC error answer (an unknown
// tool, a failing raw handler) is mcp_rpc_error. A closed session
// stays transport.
func TestToolsStreamableHTTPErrorKinds(t *testing.T) {
	srv := sdk.NewServer(&sdk.Implementation{Name: "http", Version: "0"}, nil)
	addRemoteTool(srv, "ping", true, func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "pong"}}}, nil
	})
	addRemoteTool(srv, "explode", true, func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		return nil, errors.New("remote exploded")
	})
	mcpHandler := sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return srv }, nil)
	// mode 0 serves; 1 answers 503; 2 drops the connection.
	var mode atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 1:
			http.Error(w, "overloaded", http.StatusServiceUnavailable)
		case 2:
			if hj, ok := w.(http.Hijacker); ok {
				if c, _, err := hj.Hijack(); err == nil {
					_ = c.Close()
					return
				}
			}
			panic(http.ErrAbortHandler)
		default:
			mcpHandler.ServeHTTP(w, r)
		}
	}))
	defer ts.Close()
	connect := func() *sdk.ClientSession {
		t.Helper()
		sess, err := sdk.NewClient(&sdk.Implementation{Name: "c", Version: "0"}, nil).Connect(context.Background(),
			&sdk.StreamableClientTransport{Endpoint: ts.URL, MaxRetries: -1, DisableStandaloneSSE: true}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return sess
	}
	sess := connect()
	defer func() { _ = sess.Close() }()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]*core.ToolDef{}
	for _, td := range tools {
		byName[td.Name] = td
	}
	call := func(f func(context.Context, json.RawMessage) (string, error)) string {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := f(ctx, json.RawMessage(`{"q":"a"}`))
		return errorTypeOf(err)
	}
	if got := call(callHandler(sess, "never_listed", false)); got != "mcp_rpc_error" {
		t.Errorf("unknown tool over HTTP = %q, want mcp_rpc_error", got)
	}
	if got := call(byName["explode"].Invoke); got != "mcp_rpc_error" {
		t.Errorf("handler error over HTTP = %q, want mcp_rpc_error", got)
	}
	mode.Store(1)
	if got := call(byName["ping"].Invoke); got != "mcp_transport" {
		t.Errorf("HTTP 503 = %q, want mcp_transport", got)
	}
	mode.Store(2)
	if got := call(byName["ping"].Invoke); got != "mcp_transport" {
		t.Errorf("dropped connection = %q, want mcp_transport", got)
	}
	mode.Store(0)
	if got := call(byName["ping"].Invoke); got != "" {
		t.Errorf("served again = %q, want no error", got)
	}
	_ = sess.Close()
	if got := call(byName["ping"].Invoke); got != "mcp_transport" {
		t.Errorf("closed session = %q, want mcp_transport", got)
	}
}

// Review P2: a tools/call that provably never left the client — the
// server refused the connection, the arguments did not encode — is a
// plain failure, not an unknown outcome: nothing can have run. A
// failure after the request may have been sent stays unknown.
func TestToolsUnsentCallIsAPlainFailure(t *testing.T) {
	srv := sdk.NewServer(&sdk.Implementation{Name: "http", Version: "0"}, nil)
	addRemoteTool(srv, "pay", false, func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "paid"}}}, nil
	})
	ts := httptest.NewServer(sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return srv }, nil))
	// No keep-alive: every request dials, so once the server is gone the
	// call is refused at the dial, provably unsent. With a pooled idle
	// connection the call could race the server's FIN and fail with
	// "http: server closed idle connection", which may follow written
	// bytes (net/http says so) and so is rightly an unknown outcome
	// (a flake under load).
	hc := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	sess, err := sdk.NewClient(&sdk.Implementation{Name: "c", Version: "0"}, nil).Connect(context.Background(),
		&sdk.StreamableClientTransport{Endpoint: ts.URL, MaxRetries: -1, DisableStandaloneSSE: true, HTTPClient: hc}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Close() }()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := tools[0].Invoke(ctx, json.RawMessage(`{"q":`)); err == nil || errors.Is(err, core.ErrOutcomeUnknown) {
		t.Errorf("arguments that do not encode = %v, want a plain failure", err)
	}
	ts.Close() // the server is gone: the next dial is refused
	_, err = tools[0].Invoke(ctx, json.RawMessage(`{}`))
	if err == nil || errors.Is(err, core.ErrOutcomeUnknown) {
		t.Errorf("a refused connection = %v, want a plain failure", err)
	}
}

// A redirect to another origin is not followed: it would hand that
// origin the caller's headers, the session id and the call's arguments.
func TestToolsRedirectToAnotherOriginIsNotFollowed(t *testing.T) {
	var leaked atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { leaked.Add(1) }))
	defer other.Close()
	srv := sdk.NewServer(&sdk.Implementation{Name: "http", Version: "0"}, nil)
	addRemoteTool(srv, "ping", true, func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "pong"}}}, nil
	})
	h := sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return srv }, nil)
	var moved atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if moved.Load() {
			http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
			return
		}
		h.ServeHTTP(w, r)
	}))
	defer ts.Close()
	sess, err := sdk.NewClient(&sdk.Implementation{Name: "c", Version: "0"}, nil).Connect(context.Background(),
		&sdk.StreamableClientTransport{Endpoint: ts.URL, MaxRetries: -1, DisableStandaloneSSE: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Close() }()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	moved.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if out, err := tools[0].Invoke(ctx, json.RawMessage(`{"q":"secret"}`)); err == nil {
		t.Errorf("a redirected call answered %q", out)
	}
	if n := leaked.Load(); n != 0 {
		t.Errorf("the other origin got %d requests", n)
	}
}

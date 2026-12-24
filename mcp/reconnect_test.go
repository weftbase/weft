package mcp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/weftbase/weft"
	"github.com/weftbase/weft/mcp"
	"github.com/weftbase/weft/wefttest"
)

// remote keeps one MCP server's tools current: a session that ends is
// replaced, and the tools are listed again on the new one. It is the
// program's own code; docs/mcp-recipe.md prints it.
type remote struct {
	connect func(context.Context) (*sdk.ClientSession, error)

	mu    sync.Mutex
	tools []*weft.ToolDef
}

// Tools is the weft.ToolSource: the last list, read at every step.
func (r *remote) Tools() []*weft.ToolDef {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.tools
}

// open connects and lists the tools.
func (r *remote) open(ctx context.Context) (*sdk.ClientSession, error) {
	sess, err := r.connect(ctx)
	if err != nil {
		return nil, err
	}
	tools, err := mcp.Tools(ctx, sess, mcp.Policy(weft.NoApproval())) // an *mcp.ImportError: decide as at start-up
	if err != nil {
		_ = sess.Close()
		return nil, err
	}
	r.mu.Lock()
	r.tools = tools
	r.mu.Unlock()
	return sess, nil
}

// Run holds a session until ctx ends. Wait returns when the session is
// over; then a new one is opened, after a pause that grows each time and
// starts small again once a session has lasted.
func (r *remote) Run(ctx context.Context, sess *sdk.ClientSession) {
	const shortest, longest = 100 * time.Millisecond, 30 * time.Second
	pause := shortest
	for {
		opened := time.Now()
		stop := context.AfterFunc(ctx, func() { _ = sess.Close() })
		_ = sess.Wait()
		stop()
		if time.Since(opened) > longest {
			pause = shortest
		}
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(pause):
			}
			pause = min(2*pause, longest)
			next, err := r.open(ctx)
			if err == nil {
				sess = next
				break
			}
		}
	}
}

// restartable serves an MCP server over HTTP; restart forgets every
// session, as a new process does.
func restartable() (ts *httptest.Server, restart func()) {
	var h atomic.Pointer[sdk.StreamableHTTPHandler]
	restart = func() {
		srv := sdk.NewServer(&sdk.Implementation{Name: "s", Version: "0"}, nil)
		mcp.AddTools(srv, weft.Tool("ping", "Ping.", func(context.Context, struct{}) (string, error) { return "pong", nil }, weft.NoApproval()))
		h.Store(sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return srv }, nil))
	}
	restart()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { h.Load().ServeHTTP(w, r) })), restart
}

func dial(url string) func(context.Context) (*sdk.ClientSession, error) {
	return func(ctx context.Context) (*sdk.ClientSession, error) {
		return sdk.NewClient(&sdk.Implementation{Name: "c", Version: "0"}, nil).Connect(ctx,
			&sdk.StreamableClientTransport{Endpoint: url}, nil)
	}
}

func ExampleTools_reconnect() {
	ts, _ := restartable()
	defer ts.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	r := &remote{connect: dial(ts.URL)}
	sess, err := r.open(ctx) // the first time here, so a wrong URL stops the program
	if err != nil {
		panic(err)
	}
	go r.Run(ctx, sess)

	agt := weft.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "ping"}), wefttest.Say("ok")),
		weft.ToolSource(r.Tools))
	res, err := agt.Generate(ctx, weft.Prompt("ping it"))
	if err != nil {
		panic(err)
	}
	fmt.Println(res.Steps[0].Results[0].Content)
	// Output: pong
}

// The recipe holds over a server restart: the call that meets it fails,
// and the tools come back by themselves.
func TestToolsReconnectAfterServerRestart(t *testing.T) {
	ts, restart := restartable()
	defer ts.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	r := &remote{connect: dial(ts.URL)}
	sess, err := r.open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ended := make(chan struct{})
	go func() { r.Run(ctx, sess); close(ended) }()
	ping := func() (string, error) { return r.Tools()[0].Invoke(ctx, json.RawMessage(`{}`)) }
	for range 2 {
		if out, err := ping(); out != "pong" {
			t.Fatalf("ping = %q, %v", out, err)
		}
		restart()
		_, err := ping()
		t.Log("the call that meets the restart:", err)
		for err != nil {
			if ctx.Err() != nil {
				t.Fatalf("the tools never came back: %v", err)
			}
			time.Sleep(10 * time.Millisecond)
			_, err = ping()
		}
	}
	cancel()
	<-ended
}

// A server that takes every connection and drops it again is not dialled
// ten times a second: only a session that lived a while resets the pause.
func TestReconnectSlowsDownWhenSessionsDoNotLast(t *testing.T) {
	ts, _ := restartable()
	defer ts.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var opened atomic.Int32
	r := &remote{connect: func(ctx context.Context) (*sdk.ClientSession, error) {
		sess, err := dial(ts.URL)(ctx)
		if err == nil {
			opened.Add(1)
			time.AfterFunc(10*time.Millisecond, func() { _ = sess.Close() })
		}
		return sess, err
	}}
	sess, err := r.open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	r.Run(ctx, sess)
	if n := opened.Load(); n > 5 {
		t.Errorf("%d connections in a second, want a growing pause between them", n)
	}
}

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
)

// newSession runs s over one side of an in-memory transport and
// connects a client to the other: the whole 7.2 surface is testable
// in-process, offline by construction.
func newSession(t *testing.T, s *sdk.Server) *sdk.ClientSession {
	t.Helper()
	serverTransport, clientTransport := sdk.NewInMemoryTransports()
	go func() { _ = s.Run(context.Background(), serverTransport) }()
	// Nothing to clean up: the test process owns both ends of the
	// transport and drops them together.
	client := sdk.NewClient(&sdk.Implementation{Name: "weft-test", Version: "0"}, nil)
	sess, err := client.Connect(context.Background(), clientTransport, nil)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	return sess
}

type order struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

func lookupTool() *core.ToolDef {
	return core.Tool("lookup_order", "Look up an order by ID.",
		func(_ context.Context, in struct {
			OrderID string `json:"order_id" jsonschema:"the order to look up"`
		}) (order, error) {
			if in.OrderID == "boom" {
				return order{}, errors.New("warehouse unreachable")
			}
			return order{ID: in.OrderID, Status: "shipped"}, nil
		}, core.NoApproval())
}

func echoTool() *core.ToolDef {
	return core.Tool("echo", "Echo the text.",
		func(_ context.Context, in struct {
			Text string `json:"text"`
		}) (string, error) {
			return "heard: " + in.Text, nil
		}, core.NoApproval())
}

// X1: tools/list shows exactly the contract — name, description,
// input schema, and outputSchema for a non-string Out (a string Out
// has none, ADR 0003).
func TestAddToolsListsTheContract(t *testing.T) {
	s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
	AddTools(s, lookupTool(), echoTool())
	sess := newSession(t, s)
	var listed []*sdk.Tool
	for tool, err := range sess.Tools(context.Background(), nil) {
		if err != nil {
			t.Fatal(err)
		}
		listed = append(listed, tool)
	}
	if len(listed) != 2 {
		t.Fatalf("listed %d tools, want 2", len(listed))
	}
	byName := map[string]*sdk.Tool{}
	for _, tool := range listed {
		byName[tool.Name] = tool
	}
	lu := byName["lookup_order"]
	if lu == nil || lu.Description != "Look up an order by ID." {
		t.Fatalf("lookup_order not listed with its description: %+v", lu)
	}
	schema, err := json.Marshal(lu.InputSchema)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(schema), `"order_id"`) || !strings.Contains(string(schema), `"the order to look up"`) {
		t.Errorf("input schema = %s", schema)
	}
	out, err := json.Marshal(lu.OutputSchema)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), `"status"`) {
		t.Errorf("output schema = %s, want the order object's fields", out)
	}
	echo := byName["echo"]
	if echo == nil {
		t.Fatal("echo not listed")
	}
	if echo.OutputSchema != nil {
		t.Errorf("echo (a string Out) carries an outputSchema: %+v", echo.OutputSchema)
	}
}

// X2: a call returns the tool's result text as one TextContent, and a
// non-string Out additionally returns structuredContent holding the
// same JSON.
func TestAddToolsCallReturnsText(t *testing.T) {
	s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
	AddTools(s, echoTool())
	sess := newSession(t, s)
	res, err := sess.CallTool(context.Background(), &sdk.CallToolParams{
		Name:      "echo",
		Arguments: map[string]any{"text": "hello"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.IsError {
		t.Fatalf("unexpected error result: %+v", res)
	}
	if text := res.Content[0].(*sdk.TextContent).Text; text != "heard: hello" {
		t.Errorf("text = %q", text)
	}
}

func TestAddToolsStructuredContent(t *testing.T) {
	s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
	AddTools(s, lookupTool())
	sess := newSession(t, s)
	res, err := sess.CallTool(context.Background(), &sdk.CallToolParams{
		Name:      "lookup_order",
		Arguments: map[string]any{"order_id": "1234"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.IsError {
		t.Fatalf("unexpected error result: %+v", res)
	}
	want := `{"id":"1234","status":"shipped"}`
	if text := res.Content[0].(*sdk.TextContent).Text; text != want {
		t.Errorf("text = %q, want %q", text, want)
	}
	structured, err := json.Marshal(res.StructuredContent)
	if err != nil {
		t.Fatal(err)
	}
	if string(structured) != want {
		t.Errorf("structuredContent = %s, want %s", structured, want)
	}
}

// nonJSONOutputTool is the §2.6 shape: a RawTool with an output schema
// whose handler returns plain text — a breach of the tool's own
// contract that, unanswered, wedges the session.
func nonJSONOutputTool() *core.ToolDef {
	t := core.RawTool("badge", "Issue a badge.", nil,
		func(_ context.Context, _ json.RawMessage) (string, error) {
			return "badge granted", nil
		}, core.NoApproval())
	t.OutputSchema = &core.Schema{Type: "object"}
	return t
}

// Review 2026-09-24 §2.6: a schema'd tool whose result text is not
// JSON must answer with an isError result naming the breach. As
// shipped, the CallToolResult carries structuredContent the SDK cannot
// serialize, the reply never goes out, and the client blocks in the
// call forever — a successful call wedging the session. The timeout
// keeps a regression a failure, not a hang.
func TestAddToolsNonJSONOutputIsErrorNotWedge(t *testing.T) {
	s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
	AddTools(s, nonJSONOutputTool())
	sess := newSession(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res, err := sess.CallTool(ctx, &sdk.CallToolParams{Name: "badge"})
	if err != nil {
		t.Fatalf("call: %v (the session wedged?)", err)
	}
	if !res.IsError {
		t.Fatalf("want an isError result, got %+v", res)
	}
	if text := res.Content[0].(*sdk.TextContent).Text; !strings.Contains(text, "must be JSON") {
		t.Errorf("text = %q, want it to name the output-schema breach", text)
	}
}

// X3: every model-recoverable failure is a tool result with isError,
// carrying weft's pinned text verbatim — the same strings weft's own
// model would see (ADR 0002), now over the wire.
func TestAddToolsErrorsAreResults(t *testing.T) {
	s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
	AddTools(s, lookupTool(),
		core.Tool("panic", "Panics.", func(context.Context, struct{}) (string, error) {
			panic("bang")
		}, core.NoApproval()))
	sess := newSession(t, s)

	res, err := sess.CallTool(context.Background(), &sdk.CallToolParams{
		Name:      "lookup_order",
		Arguments: map[string]any{"order_id": 42},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res.IsError {
		t.Fatalf("undecodable arguments were not an error result: %+v", res)
	}
	if got := res.Content[0].(*sdk.TextContent).Text; !strings.Contains(got, `INVALID_INPUT: tool "lookup_order"`) || !strings.Contains(got, `field "order_id"`) {
		t.Errorf("INVALID_INPUT text = %q", got)
	}

	res, err = sess.CallTool(context.Background(), &sdk.CallToolParams{
		Name:      "lookup_order",
		Arguments: map[string]any{"order_id": "boom"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res.IsError || res.Content[0].(*sdk.TextContent).Text != "warehouse unreachable" {
		t.Errorf("handler error result = %+v", res)
	}

	res, err = sess.CallTool(context.Background(), &sdk.CallToolParams{
		Name: "panic",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res.IsError {
		t.Fatalf("panic was not an error result: %+v", res)
	}
	if got := res.Content[0].(*sdk.TextContent).Text; got != `tool "panic" panicked: bang` {
		t.Errorf("panic text = %q", got)
	}
}

// X4: cancelling the request ctx cancels the handler — observed from
// inside the handler, not inferred from the client's failure (a leaked
// handler would still fail the client at its deadline).
func TestAddToolsHonoursContext(t *testing.T) {
	started := make(chan struct{})
	ended := make(chan error, 1)
	blocked := core.Tool("blocked", "Blocks until canceled.",
		func(ctx context.Context, _ struct{}) (string, error) {
			close(started)
			<-ctx.Done()
			ended <- ctx.Err()
			return "", ctx.Err()
		}, core.NoApproval())
	s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
	AddTools(s, blocked)
	sess := newSession(t, s)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := sess.CallTool(ctx, &sdk.CallToolParams{Name: "blocked"})
	if err == nil {
		t.Fatal("a canceled call must fail")
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("handler never started")
	}
	select {
	case err := <-ended:
		if err == nil {
			t.Error("handler ctx ended with a nil error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler ctx was never canceled")
	}
}

// mustPanic runs fn and reports when it returns without panicking.
// Each case gets its own recover: a recover deferred inside a loop
// would unwind the whole test at the first panic and skip the rest.
func mustPanic(t *testing.T, name string, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Errorf("%s: did not panic", name)
		}
	}()
	fn()
}

// X5: registration is loud — nil tool, duplicate name, and an
// approval-gated tool all panic, fail-early like New. Every case runs.
func TestAddToolsRefusesApprovalGated(t *testing.T) {
	s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
	gated := core.Tool("refund", "Refund.", func(context.Context, struct{}) (string, error) { return "", nil },
		core.RequireApproval())
	ran := 0
	for name, fn := range map[string]func(){
		"approval-gated": func() { AddTools(s, gated) },
		"nil tool":       func() { AddTools(s, nil) },
		"duplicate":      func() { AddTools(s, echoTool(), echoTool()) },
	} {
		ran++
		mustPanic(t, name, fn)
	}
	if ran != 3 {
		t.Errorf("%d cases ran, want 3", ran)
	}
}

// A client that omits arguments hands a RawTool {} — never "null":
// tools/call promises an object, and the consume side sends {} for
// the same reason. The SDK's own client always sends {}, so the raw
// wire form is driven here.
func TestAddToolsNullArgumentsBecomeObject(t *testing.T) {
	seen := make(chan string, 1)
	raw := core.RawTool("raw", "Echoes its argument bytes.", nil,
		func(_ context.Context, args json.RawMessage) (string, error) {
			seen <- string(args)
			return "ok", nil
		}, core.NoApproval())
	h := invokeHandler(raw, &serveState{instance: "test"})
	for _, in := range []any{nil, json.RawMessage(nil), json.RawMessage("null")} {
		req := &sdk.CallToolRequest{Params: &sdk.CallToolParamsRaw{Name: "raw", Arguments: nil}}
		if b, ok := in.(json.RawMessage); ok {
			req.Params.Arguments = b
		}
		if _, err := h(context.Background(), req); err != nil {
			t.Fatal(err)
		}
		if got := <-seen; got != "{}" {
			t.Errorf("arguments %v: handler saw %q, want {}", in, got)
		}
	}
	// Review 2026-09-24 §3: the handler sees the client's own bytes —
	// whitespace kept, <, >, & not escaped. Re-marshalling compacted
	// and escaped them, so a RawTool echoing or hashing its arguments
	// saw different bytes than the client sent.
	req := &sdk.CallToolRequest{Params: &sdk.CallToolParamsRaw{
		Name:      "raw",
		Arguments: json.RawMessage(`{ "markup": "a<b&c>d" }`),
	}}
	if _, err := h(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if got, want := <-seen, `{ "markup": "a<b&c>d" }`; got != want {
		t.Errorf("handler saw %q, want the client's bytes verbatim %q", got, want)
	}
}

func servedAgent(t *testing.T) (*sdk.Server, *core.Agent) {
	t.Helper()
	touched := make(chan string, 4)
	agt := core.New(wefttest.Script(wefttest.Say("research done")),
		core.Name("research"),
		core.Instructions("You research."),
		core.Tool("note", "Record a note.", func(_ context.Context, _ struct{}) (string, error) {
			touched <- "note"
			return "noted", nil
		}, core.NoApproval()),
		core.WrapTools(func(next core.ToolCaller) core.ToolCaller {
			return func(ctx context.Context, call core.ToolCallPart) (string, error) {
				touched <- "mw:" + call.Name
				return next(ctx, call)
			}
		}),
	)
	s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
	AddAgent(s, agt, "Research a topic in depth.")
	return s, agt
}

// X6a: the agent tool runs the agent and returns its final text.
func TestAddAgentRunsTheAgent(t *testing.T) {
	s, _ := servedAgent(t)
	sess := newSession(t, s)
	res, err := sess.CallTool(context.Background(), &sdk.CallToolParams{
		Name:      "research",
		Arguments: map[string]any{"prompt": "the history of denim"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.IsError {
		t.Fatalf("agent tool failed: %+v", res)
	}
	if text := res.Content[0].(*sdk.TextContent).Text; text != "research done" {
		t.Errorf("final text = %q", text)
	}
}

// X6b: AddAgent lists exactly one tool, the agent: its own tools are
// not served beside it (they run inside the agent tool's run, under
// its chain), and a call naming one of them is unknown to the server.
func TestAddAgentListsOneTool(t *testing.T) {
	s, _ := servedAgent(t)
	sess := newSession(t, s)
	list, err := sess.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Tools) != 1 || list.Tools[0].Name != "research" || list.Tools[0].Description != "Research a topic in depth." {
		var names []string
		for _, tl := range list.Tools {
			names = append(names, tl.Name)
		}
		t.Fatalf("tools/list = %v, want only the agent tool research", names)
	}
	res, err := sess.CallTool(context.Background(), &sdk.CallToolParams{Name: "note"})
	if err == nil && !res.IsError {
		t.Errorf("a call to the agent's own tool ran over MCP: %+v", res)
	}
}

// X6c: an Output agent's tool returns the submitted JSON, not the
// final text (the Subagent rule).
func TestAddAgentOutputAgentReturnsJSON(t *testing.T) {
	type verdict struct {
		Answer string `json:"answer"`
	}
	agt := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "submit_output", Args: `{"answer":"yes"}`}),
		wefttest.Say("submitted"),
	), core.Name("oracle"), core.Output[verdict]())
	s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
	AddAgent(s, agt, "Answer yes or no.")
	sess := newSession(t, s)
	res, err := sess.CallTool(context.Background(), &sdk.CallToolParams{
		Name:      "oracle",
		Arguments: map[string]any{"prompt": "is denim blue?"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.IsError {
		t.Fatalf("agent tool failed: %+v", res)
	}
	if text := res.Content[0].(*sdk.TextContent).Text; text != `{"answer":"yes"}` {
		t.Errorf("submitted JSON = %q", text)
	}
}

// X8: no ToolAnnotations are emitted in v1 — the spec's defaults treat
// an un-annotated tool the way weft wants an unknown tool treated.
func TestAddToolsEmitsNoAnnotations(t *testing.T) {
	s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
	AddTools(s, echoTool())
	sess := newSession(t, s)
	for tool, err := range sess.Tools(context.Background(), nil) {
		if err != nil {
			t.Fatal(err)
		}
		if tool.Annotations != nil {
			t.Errorf("tool %s carries annotations %+v", tool.Name, tool.Annotations)
		}
	}
}

// TestAddToolsHandsTheClientKey (E1): a served tool's handler reads the
// client's idempotency key from params._meta, its call id derived from
// the key, so a retried tools/call with the same key — on this server
// or a restarted one — is applied once by a deduplicating handler. A
// request with no key carries none, and its ids stay distinct across
// two registrations.
func TestAddToolsHandsTheClientKey(t *testing.T) {
	applied := map[string]int{}
	var seen []core.Call
	pay := core.Tool("pay", "Pay.", func(ctx context.Context, _ struct{}) (string, error) {
		c, ok := core.CallFromContext(ctx)
		if !ok {
			return "", errors.New("no call on ctx")
		}
		seen = append(seen, c)
		if c.IdempotencyKey != "" {
			applied[c.IdempotencyKey]++
			if applied[c.IdempotencyKey] > 1 {
				return "already paid", nil
			}
		}
		return "paid", nil
	}, core.IdempotentByKey(), core.NoApproval())
	call := func(sess *sdk.ClientSession, meta sdk.Meta) string {
		t.Helper()
		res, err := sess.CallTool(context.Background(), &sdk.CallToolParams{Name: "pay", Arguments: map[string]any{}, Meta: meta})
		if err != nil || res.IsError {
			t.Fatalf("call: %v %+v", err, res)
		}
		return res.Content[0].(*sdk.TextContent).Text
	}
	for restart := 0; restart < 2; restart++ {
		s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
		AddTools(s, pay)
		sess := newSession(t, s)
		call(sess, sdk.Meta{MetaIdempotencyKey: "K-same"})
		call(sess, nil)
	}
	if applied["K-same"] != 2 {
		t.Fatalf("keys seen: %v", applied)
	}
	var keyed, unkeyed []string
	for _, c := range seen {
		switch c.IdempotencyKey {
		case "":
			unkeyed = append(unkeyed, c.CallID)
		case "K-same":
			keyed = append(keyed, c.CallID)
		}
		if c.Name != "pay" || c.Approved || c.RunID != "" {
			t.Errorf("call %+v", c)
		}
	}
	if len(keyed) != 2 || keyed[0] != keyed[1] || !strings.HasPrefix(keyed[0], "mcp_") || len(keyed[0]) != 4+24 {
		t.Errorf("keyed call ids %v: want one id derived from the key", keyed)
	}
	if len(unkeyed) != 2 || unkeyed[0] == unkeyed[1] || strings.HasPrefix(unkeyed[0], "mcp_call_") {
		t.Errorf("unkeyed call ids %v: want distinct, per-registration ids", unkeyed)
	}
}

// A served tool's handler reads the client's attempt (MetaAttempt, the
// fence value) beside its key, zero when the client sent none or a
// malformed one; a key past metaKeyMax, or one under the pre-0.23
// dev.weftgo/ name, is no key. Nothing on the request approves the call.
func TestAddToolsHandsTheClientAttempt(t *testing.T) {
	var seen []core.Call
	pay := core.Tool("pay", "Pay.", func(ctx context.Context, _ struct{}) (string, error) {
		c, _ := core.CallFromContext(ctx)
		seen = append(seen, c)
		return "paid", nil
	}, core.IdempotentByKey(), core.NoApproval())
	s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
	AddTools(s, pay)
	sess := newSession(t, s)
	for _, meta := range []sdk.Meta{
		{MetaIdempotencyKey: "K1", MetaAttempt: 3, "ai.weftbase/approved": true},
		{MetaIdempotencyKey: "K1", MetaAttempt: "3"},
		nil,
		{MetaIdempotencyKey: strings.Repeat("k", metaKeyMax+1)},
		{"dev.weftgo/idempotency_key": "old"},
	} {
		if res, err := sess.CallTool(context.Background(), &sdk.CallToolParams{Name: "pay", Arguments: map[string]any{}, Meta: meta}); err != nil || res.IsError {
			t.Fatalf("pay: %v %+v", err, res)
		}
	}
	if len(seen) != 5 || seen[0].Attempt != 3 || seen[0].IdempotencyKey != "K1" || seen[0].Approved || seen[1].Attempt != 0 || seen[2].Attempt != 0 {
		t.Fatalf("served %+v", seen)
	}
	if seen[3].IdempotencyKey != "" || seen[4].IdempotencyKey != "" {
		t.Errorf("an oversized or old-name key was read: %q, %q", seen[3].IdempotencyKey, seen[4].IdempotencyKey)
	}
}

// The agent tool runs a fresh run per call, as before the client's key
// was read: the run's own tools get run-scoped keys, never the
// client's, and the client's caller link (params._meta) still applies.
func TestAddAgentRunKeepsItsOwnKeys(t *testing.T) {
	var key string
	pay := core.Tool("pay", "Pay.", func(ctx context.Context, _ struct{}) (string, error) {
		c, _ := core.CallFromContext(ctx)
		key = c.IdempotencyKey
		return "paid", nil
	}, core.IdempotentByKey(), core.NoApproval())
	agt := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay"}), wefttest.Say("done")), core.Name("billing"), pay)
	s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
	AddAgent(s, agt, "billing agent")
	res, err := newSession(t, s).CallTool(context.Background(), &sdk.CallToolParams{Name: "billing",
		Arguments: map[string]any{"prompt": "pay"}, Meta: sdk.Meta{MetaIdempotencyKey: "K-agent"}})
	if err != nil || res.IsError {
		t.Fatalf("agent: %v %+v", err, res)
	}
	if key == "" || key == "K-agent" || len(key) != 32 {
		t.Errorf("the run's tool got key %q, want a run-scoped key of its own", key)
	}
}

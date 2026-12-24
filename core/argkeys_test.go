package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

type keysItem struct {
	SKU string `json:"sku"`
}

type keysInput struct {
	Path  string              `json:"path"`
	Env   map[string]string   `json:"env,omitempty"`
	Items []keysItem          `json:"items,omitempty"`
	By    map[string]keysItem `json:"by,omitempty"`
}

const keysSchema = `{"type":"object","properties":{"path":{"type":"string"},"env":{"type":"object"},
	"items":{"type":"array","items":{"type":"object","properties":{"sku":{"type":"string"}}}},
	"by":{"type":"object","additionalProperties":{"type":"object","properties":{"sku":{"type":"string"}}}}}}`

// Arguments two readers can read differently are refused before the
// approval rule, a person or the handler reads them, for a typed tool
// and a RawTool alike, and the model reads which key is wrong.
func TestLookAlikeKeysAreRefusedFirst(t *testing.T) {
	schema, err := core.ParseSchema(json.RawMessage(keysSchema))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, args, want string }{
		{"key twice", `{"path":"/a","path":"/b"}`, `key "path" appears twice in one object: send each key once`},
		{"key twice in an open map", `{"path":"/a","env":{"A":"1","A":"2"}}`, `key "A" appears twice in one object: send each key once`},
		{"two cases", `{"path":"/a","Path":"/b"}`, `unknown key "Path": the schema declares "path", and keys are case-sensitive`},
		{"other case alone", `{"PATH":"/b"}`, `unknown key "PATH": the schema declares "path", and keys are case-sensitive`},
		{"escaped", `{"\u0050ath":"/b"}`, `unknown key "Path": the schema declares "path", and keys are case-sensitive`},
		{"in an array", `{"path":"/a","items":[{"sku":"1"},{"SKU":"2"}]}`, `unknown key "SKU": the schema declares "sku", and keys are case-sensitive`},
		{"in a map value", `{"path":"/a","by":{"x":{"Sku":"2"}}}`, `unknown key "Sku": the schema declares "sku", and keys are case-sensitive`},
		{"stray bracket", `{"path":"/a"}]`, `trailing data after the JSON arguments`},
		{"stray brace", `{"path":"/a"}}`, `trailing data after the JSON arguments`},
		{"kept as a string by a session", `"{\"path\":\"/a\"}]"`, `trailing data after the JSON arguments`},
		{"open map, two cases", `{"path":"/a","env":{"A":"1","a":"2"}}`, ""},
		{"undeclared key", `{"path":"/a","mode":"x"}`, ""},
		{"same key at two levels", `{"path":"/a","env":{"path":"b"}}`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, raw := range []bool{false, true} {
				var ran, asked atomic.Int32
				rule := core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict {
					asked.Add(1)
					return core.AskApprover()
				})
				tool := func(opts ...core.ToolOption) *core.ToolDef {
					if raw {
						return core.RawTool("read", "Read.", schema, func(context.Context, json.RawMessage) (string, error) { ran.Add(1); return "ok", nil }, core.NoApproval()).With(opts...)
					}
					return core.Tool("read", "Read.", func(context.Context, keysInput) (string, error) { ran.Add(1); return "ok", nil }, core.NoApproval()).With(opts...)
				}
				run := func(opts ...core.ToolOption) (string, int) {
					a := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "read", Args: tc.args}), wefttest.Say("done")), tool(opts...))
					res, err := a.Generate(t.Context(), core.Prompt("go"))
					if err != nil {
						t.Fatal(err)
					}
					var text string
					for _, m := range res.Messages {
						for _, p := range m.Content {
							if r, ok := p.(core.ToolResultPart); ok {
								text = r.Content
							}
						}
					}
					return text, len(res.ToolApprovals)
				}
				want := ""
				if tc.want != "" {
					want = `INVALID_INPUT: tool "read": ` + tc.want
				}
				text, _ := run()
				if want == "" && (text != "ok" || ran.Load() != 1) || want != "" && (text != want || ran.Load() != 0) {
					t.Errorf("raw %v: the model reads %q, ran %d; want %q", raw, text, ran.Load(), want)
				}
				text, waiting := run(rule)
				if want == "" && (waiting != 1 || asked.Load() != 1) || want != "" && (text != want || waiting != 0 || asked.Load() != 0) {
					t.Errorf("raw %v, ruled: the model reads %q, waiting %d, rule asked %d; want %q", raw, text, waiting, asked.Load(), want)
				}
				if want == "" {
					continue
				}
				ran.Store(0)
				if _, err := tool().Invoke(t.Context(), json.RawMessage(tc.args)); !errors.Is(err, core.ErrInvalidToolInput) || ran.Load() != 0 {
					t.Errorf("raw %v: Invoke: %v, ran %d", raw, err, ran.Load())
				}
				a := core.New(wefttest.Script(), tool(rule))
				if _, err := seam.ServeCallAs(t.Context(), a, core.ToolCallPart{ID: "c", Name: "read", Args: json.RawMessage(tc.args)}, core.Call{}); err == nil || !strings.Contains(err.Error(), tc.want) || asked.Load() != 0 {
					t.Errorf("raw %v: ServeCall: %v, rule asked %d", raw, err, asked.Load())
				}
			}
		})
	}
}

// A person's edit with look-alike keys is the person's to correct, a
// RawTool's too: nothing runs.
func TestEditWithLookAlikeKeysIsRefused(t *testing.T) {
	schema, _ := core.ParseSchema(json.RawMessage(keysSchema))
	ran := false
	a := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "read", Args: `{"path":"/a"}`})),
		core.RawTool("read", "Read.", schema, func(context.Context, json.RawMessage) (string, error) { ran = true; return "ok", nil }, core.RequireApproval()))
	res, err := a.Generate(t.Context(), core.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.Generate(t.Context(), res.Resume(core.EditToolCall("c1", json.RawMessage(`{"path":"/a","PATH":"/b"}`))))
	if !errors.Is(err, core.ErrInvalidDecision) || !errors.Is(err, core.ErrInvalidToolInput) || ran {
		t.Fatalf("edit: %v, ran %v", err, ran)
	}
}

// A property a schema declares with no schema of its own is declared.
func TestKeyDeclaredWithNoSchemaIsTaken(t *testing.T) {
	ran := 0
	tool := core.RawTool("read", "Read.", &core.Schema{Type: "object", Properties: map[string]*core.Schema{"x": nil}},
		func(context.Context, json.RawMessage) (string, error) { ran++; return "ok", nil }, core.NoApproval())
	if _, err := tool.Invoke(t.Context(), json.RawMessage(`{"x":{"y":1}}`)); err != nil || ran != 1 {
		t.Errorf("x: %v, ran %d", err, ran)
	}
	if _, err := tool.Invoke(t.Context(), json.RawMessage(`{"X":1}`)); !errors.Is(err, core.ErrInvalidToolInput) || ran != 1 {
		t.Errorf("X: %v, ran %d", err, ran)
	}
}

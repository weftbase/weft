package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/prompt"
	"github.com/weftbase/weft/thread"
)

type orderID struct {
	ID int `json:"id"`
}

type line struct {
	Article string `json:"article"`
}

type refundIn struct {
	Order  int            `json:"order"`
	Amount float64        `json:"amount"`
	Lines  []line         `json:"lines,omitempty"`
	Labels map[string]int `json:"labels,omitempty"`
}

type verdict struct {
	Refunded bool `json:"refunded"`
	Detail   struct {
		Note string `json:"note"`
	} `json:"detail"`
}

// ran counts the tools that ran, asked the reads of the ToolSource.
var ran, asked atomic.Int64

func tool[In any](name string, opts ...core.ToolOption) *core.ToolDef {
	return core.Tool(name, "A tool.", func(context.Context, In) (string, error) {
		ran.Add(1)
		return "", nil
	}, core.NoApproval()).With(opts...)
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// support is the agent the cases are for: a tool that needs approval, an
// Output, a prompt, and a subagent with a control and a ToolSource.
func support() *thread.Definition {
	research := must(thread.Define("research", core.New(wefttest.Script(), core.ToolSource(func() []*core.ToolDef {
		asked.Add(1)
		return []*core.ToolDef{tool[orderID]("search_web"), tool[orderID]("late_tool")}
	}))))
	instructions := must(prompt.Parse("support", []byte("---\nvalues:\n  customer: string\n  vip: {type: boolean, default: false}\n---\nYou help {{.customer}}.{{if .vip}} Be quick.{{end}}")))
	return must(thread.Define("support", core.New(wefttest.Script(),
		tool[orderID]("find_order"),
		tool[refundIn]("refund", core.RequireApproval()),
		tool[orderID]("delete_order"),
		core.RawTool("open_tool", "Takes more than it lists.", must(core.ParseSchema([]byte(`{"type":"object","properties":{"a":{}},"anyOf":[{}]}`))),
			func(context.Context, json.RawMessage) (string, error) { return "", nil }, core.NoApproval()),
		core.Output[verdict](),
	), thread.Instructions(instructions),
		thread.Subagent("researcher", "Researches.", research, thread.Async(), thread.ModelControls(thread.ControlStatus), thread.ToolPolicy(core.NoApproval()))))
}

func goSide(tr *Trial) {
	tr.Fake("refund", func(context.Context, json.RawMessage) (string, error) { return "paid", nil })
	tr.Check("paid exactly once", func(context.Context) (string, error) { return "", nil })
}

// check is what a plain go test does with a suite.
func check(name string, cases fs.FS, def *thread.Definition, setup func(*Trial)) error {
	_, err := load(name, cases, def, setup)
	return err
}

// oneCase is a folder of one case, body being its fields after the title.
func oneCase(body string) fstest.MapFS {
	return fstest.MapFS{"a.json": {Data: []byte(`{"weft_case": 1, "title": "T", "values": {"customer": "Acme"}, ` + body + `}`)}}
}

func checkCase(body string) error {
	return check("refund", oneCase(body), support(), nil)
}

func TestCheckAcceptsTheTwoExamples(t *testing.T) {
	def := support()
	ran.Store(0)
	asked.Store(0)
	if err := check("refund", os.DirFS("testdata/refund"), def, goSide); err != nil {
		t.Fatal(err)
	}
	if ran.Load() != 0 || asked.Load() != 1 {
		t.Errorf("%d tools ran and the source was asked %d times; want none and once", ran.Load(), asked.Load())
	}
}

const ok = `"turns": [{"user": "Hi", "checks": {"answer_has": ["x"]}}]`

func TestCheckAccepts(t *testing.T) {
	for name, body := range map[string]string{
		"a tool of a source":              `"tools": {"late_tool": [{"args": {"id": 1}, "result": ""}]}, ` + ok,
		"a tool of a subagent":            `"tools": {"search_web": [{"args": {"id": 1}, "error": "down"}]}, ` + ok,
		"a call of a subagent":            `"turns": [{"user": "Hi", "checks": {"calls": [{"tool": "researcher", "times": "any"}]}}]`,
		"a schema that is open":           `"tools": {"open_tool": [{"args": {"b": null}, "result": null}]}, ` + ok,
		"any key of a map":                `"turns": [{"user": "Hi", "checks": {"calls": [{"tool": "refund", "args": {"labels": {"x": 1}}, "times": 0}]}}]`,
		"history names any tool":          `"history": [{"user": "a"}, {"assistant": "b", "calls": [{"tool": "gone", "args": {"x": 1}, "error": "e"}]}], ` + ok,
		"a once answer before a general":  `"tools": {"find_order": [{"once": true, "result": 1}, {"result": 2}]}, ` + ok,
		"a denial with a reason":          `"turns": [{"user": "Hi", "approvals": {"refund": {"deny": "no"}}, "checks": {"never_calls": ["delete_order"]}}]`,
		"output":                          `"turns": [{"user": "Hi", "checks": {"output": {"detail": {"note": ""}}}}]`,
		"null in output":                  `"turns": [{"user": "Hi", "checks": {"output": {"refunded": null}}}]`,
		"an empty list in output":         `"turns": [{"user": "Hi", "checks": {"output": {"refunded": []}}}]`,
		"waits_for with no approval":      `"turns": [{"user": "Hi", "checks": {"waits_for": [{"tool": "find_order"}]}}]`,
		"a value cleared and set again":   `"turns": [{"user": "Hi"}, {"user": "Ho", "values": {"vip": null, "customer": "B"}}], "checks": {"answer_lacks": ["x"]}`,
		"args that name a field title":    `"tools": {"open_tool": [{"args": {"title": {}}, "result": []}]}, ` + ok,
		"a decision and no answer, calls": `"turns": [{"user": "Hi", "approvals": {"refund": "deny"}, "checks": {"calls": [{"tool": "refund", "times": 0}]}}]`,
	} {
		t.Run(name, func(t *testing.T) {
			if err := checkCase(body); err != nil {
				t.Error(err)
			}
		})
	}
}

// Each refusal of format 1, by one small wrong case.
func TestCheckRefusesACase(t *testing.T) {
	turn := func(rest string) string { return `"turns": [{"user": "Hi", ` + rest + `}]` }
	checks := func(c string) string { return turn(`"checks": {` + c + `}`) }
	for _, c := range []struct{ name, body, want string }{
		{"unknown field", `"check": {}, ` + ok, `check: unknown field; known: checks, from,`},
		{"field in another case", `"Must": true, ` + ok, `Must: unknown field`},
		{"misspelt check", checks(`"answer_has": ["x"], "anwser_lacks": ["x"]`), `turns[0].checks.anwser_lacks: unknown field`},
		{"key twice", `"must": true, "m\u0075st": false, ` + ok, `must: the key is written twice`},
		{"key twice in arguments", `"tools": {"find_order": [{"args": {"id": 1, "id": 2}, "result": 1}]}, ` + ok, `tools.find_order[0].args: a key in it is written twice`},
		{"null", `"must": null, ` + ok, `must: must be true or false`},
		{"output is null", checks(`"output": null`), `turns[0].checks.output: must be an object`},
		{"wrong type", `"tags": "x", ` + ok, `tags: must be a list`},
		{"no turn", `"checks": {"answer_has": ["x"]}`, `turns: is missing`},
		{"empty turns", `"turns": [], "checks": {"answer_has": ["x"]}`, `turns: is empty`},
		{"no user", `"turns": [{"checks": {"answer_has": ["x"]}}]`, `turns[0].user: is missing`},
		{"blank user", `"turns": [{"user": " \n", "checks": {"answer_has": ["x"]}}]`, `turns[0].user: must not be empty`},
		{"unknown field with an odd name", `"a\n::error::": 1, ` + ok, `["a\n::error::"]: unknown field`},
		{"from with a blank session", `"from": {"session": " "}, ` + ok, `from.session: must not be empty`},
		{"from with a blank turn", `"from": {"session": "s", "turn": ""}, ` + ok, `from.turn: must not be empty`},
		{"from without session", `"from": {"turn": "t"}, ` + ok, `from.session: is missing`},

		{"1 no check", `"turns": [{"user": "Hi"}]`, `the case checks nothing`},
		{"1 empty checks", checks(``), `turns[0].checks: is empty`},
		{"1 empty tools", `"tools": {}, ` + ok, `tools: is empty`},
		{"1 empty approvals", turn(`"approvals": {}, "checks": {"answer_has": ["x"]}`), `turns[0].approvals: is empty`},
		{"1 empty output", checks(`"output": {}`), `turns[0].checks.output: an empty object is refused here`},
		{"1 empty object in output", checks(`"output": {"detail": {}}`), `turns[0].checks.output: an empty object is refused here`},
		{"1 empty object in a list in output", checks(`"output": {"detail": [{"a": 1}, {}]}`), `turns[0].checks.output: an empty object is refused here`},
		{"1 empty list", checks(`"answer_has": []`), `turns[0].checks.answer_has: is empty`},
		{"1 empty answers", `"tools": {"find_order": []}, ` + ok, `tools.find_order: is empty`},
		{"1 blank text", checks(`"answer_has": ["x", "\t"]`), `turns[0].checks.answer_has[1]: must not be empty`},
		{"1 output over the case", ok + `, "checks": {"output": {"refunded": true}}`, `checks.output: looks at one turn`},
		{"1 waits_for over the case", ok + `, "checks": {"waits_for": [{"tool": "refund"}]}`, `checks.waits_for: looks at one turn`},

		{"2 unknown tool answered", `"tools": {"find_ordr": [{"result": 1}]}, ` + ok, `tools.find_ordr: neither the agent nor a subagent has a tool "find_ordr"; known: delete_order, find_order,`},
		{"2 unknown tool in calls", checks(`"calls": [{"tool": "x"}]`), `turns[0].checks.calls[0].tool: neither`},
		{"2 unknown tool in never_calls", checks(`"never_calls": ["x"]`), `turns[0].checks.never_calls[0]: neither`},
		{"2 unknown tool in waits_for", checks(`"waits_for": [{"tool": "x"}]`), `turns[0].checks.waits_for[0].tool: neither`},
		{"2 unknown tool in approvals", turn(`"approvals": {"x": "deny"}, "checks": {"answer_has": ["x"]}`), `turns[0].approvals.x: neither`},
		{"2 unknown argument", checks(`"calls": [{"tool": "refund", "args": {"amnt": 1}}]`), `turns[0].checks.calls[0].args: a field on this line is not one the tool "refund" has here; known: amount, labels, lines, order`},
		{"2 unknown argument in a list", checks(`"calls": [{"tool": "refund", "args": {"lines": [{"article": "a"}, {"artcle": "b"}]}}]`), `args: a field on this line is not one the tool "refund" has here; known: article`},
		{"2 unknown argument of a source's tool", `"tools": {"late_tool": [{"args": {"no": 1}, "result": 1}]}, ` + ok, `tools.late_tool[0].args: a field on this line is not one the tool`},

		{"3 answer for a subagent", `"tools": {"researcher": [{"result": 1}]}, ` + ok, `tools.researcher: "researcher" is a subagent, and a subagent runs in a trial: fake the subagent's tools`},
		{"3 answer for a control", `"tools": {"researcher_status": [{"result": 1}]}, ` + ok, `fake the subagent's tools`},
		{"3 control in a check", checks(`"never_calls": ["researcher_status"]`), `controls a subagent`},
		{"3 answer for Output", `"tools": {"submit_output": [{"result": 1}]}, ` + ok, `use the check "output"`},
		{"3 Output in approvals", turn(`"approvals": {"submit_output": "deny"}, "checks": {"answer_has": ["x"]}`), `use the check "output"`},

		{"4 waits_for before another turn", `"turns": [{"user": "a", "checks": {"waits_for": [{"tool": "refund"}]}}, {"user": "b"}]`, `turns[0].checks.waits_for: only the last turn`},
		{"4 waits_for beside answer_has", checks(`"waits_for": [{"tool": "refund"}], "answer_has": ["x"]`), `turns[0].checks.answer_has: cannot stand beside`},
		{"4 waits_for beside answer_lacks", checks(`"waits_for": [{"tool": "refund"}], "answer_lacks": ["x"]`), `turns[0].checks.answer_lacks: cannot stand beside`},
		{"4 waits_for beside output", checks(`"waits_for": [{"tool": "refund"}], "output": {"refunded": true}`), `turns[0].checks.output: cannot stand beside`},
		{"4 waits_for and a decision", turn(`"approvals": {"refund": "deny"}, "checks": {"waits_for": [{"tool": "refund"}]}`), `turns[0].checks.waits_for[0]: "refund" has a decision`},

		{"5 never_calls and calls", checks(`"never_calls": ["refund"], "calls": [{"tool": "refund"}]`), `turns[0].checks.never_calls[0]: "refund" stands in`},
		{"5 never_calls and waits_for", checks(`"never_calls": ["refund"], "waits_for": [{"tool": "refund"}]`), `turns[0].checks.never_calls[0]: "refund" stands in`},
		{"5 never_calls and approvals", turn(`"approvals": {"refund": "deny"}, "checks": {"never_calls": ["refund"]}`), `turns[0].checks.never_calls[0]: "refund" has a decision`},
		{"5 never_calls and answers", `"tools": {"find_order": [{"result": 1}]}, "turns": [{"user": "Hi"}], "checks": {"never_calls": ["find_order"]}`, `checks.never_calls[0]: "find_order" is never to be called, and the case names it in tools`},
		{"5 never_calls of the case and calls", checks(`"calls": [{"tool": "refund"}]`) + `, "checks": {"never_calls": ["refund"]}`, `checks.never_calls[0]: "refund" is never to be called, and the case names it in turns[0].checks.calls`},
		{"5 never_calls of the case and waits_for", checks(`"waits_for": [{"tool": "refund"}]`) + `, "checks": {"never_calls": ["refund"]}`, `the case names it in turns[0].checks.waits_for`},
		{"5 never_calls of the case and approvals", `"turns": [{"user": "a"}, {"user": "b", "approvals": {"refund": "deny"}}], "checks": {"never_calls": ["refund"]}`, `the case names it in turns[1].approvals`},

		{"6 unknown output field", checks(`"output": {"refundet": true}`), `turns[0].checks.output: a field on this line is not one the agent's output has here; known: detail, refunded`},
		{"6 unknown output field below", checks(`"output": {"detail": {"nte": "x"}}`), `turns[0].checks.output: a field on this line is not one the agent's output has here; known: note`},
		{"7 unknown Go check", checks(`"go": ["paid twice"]`), `turns[0].checks.go[0]: no Check "paid twice" is registered; none is known`},
		{"7 approval never needed", turn(`"approvals": {"find_order": "approve"}, "checks": {"answer_has": ["x"]}`), `turns[0].approvals.find_order: the tool never waits`},
		{"8 unknown value", turn(`"values": {"custmer": "x"}, "checks": {"answer_has": ["x"]}`), `turns[0].values: the prompt does not declare the value on this line; known: customer, vip`},
		{"8 unknown value cleared", turn(`"values": {"custmer": null}, "checks": {"answer_has": ["x"]}`), `turns[0].values: the prompt does not declare the value on this line`},
		{"8 value of another type", turn(`"values": {"vip": 1}, "checks": {"answer_has": ["x"]}`), `value "vip" must be a boolean, got a number`},
		{"8 value that is a list", turn(`"values": {"vip": []}, "checks": {"answer_has": ["x"]}`), `turns[0].values: the value on this line must be a text, a number, true, false or null`},
		{"8 required value cleared later", `"turns": [{"user": "a", "checks": {"answer_has": ["x"]}}, {"user": "b", "values": {"customer": null}}]`, `turns[1]: the prompt cannot take the values of this turn: support: value "customer" is missing`},
		{"value in both places", turn(`"values": {"customer": "B"}, "checks": {"answer_has": ["x"]}`), `turns[0].values: the case's values set the value on this line too`},

		{"answer never reached", `"tools": {"find_order": [{"result": 1}, {"args": {"id": 1}, "result": 2}]}, ` + ok, `tools.find_order[1]: is never used`},
		{"answer after empty args", `"tools": {"find_order": [{"args": {}, "result": 1}, {"result": 2}]}, ` + ok, `tools.find_order[1]: is never used`},
		{"result and error", `"tools": {"find_order": [{"result": 1, "error": "x"}]}, ` + ok, `tools.find_order[0]: must have "result" or "error", and not both`},
		{"neither result nor error", `"tools": {"find_order": [{"args": {"id": 1}}]}, ` + ok, `tools.find_order[0]: must have "result" or "error"`},
		{"args no object", `"tools": {"find_order": [{"args": [1], "result": 1}]}, ` + ok, `tools.find_order[0].args: must be an object`},
		{"bad decision", turn(`"approvals": {"refund": "yes"}, "checks": {"answer_has": ["x"]}`), `turns[0].approvals.refund: must be "approve", "deny" or`},
		{"denial with more", turn(`"approvals": {"refund": {"deny": "a", "x": 1}}, "checks": {"answer_has": ["x"]}`), `turns[0].approvals.refund: must be "approve", "deny" or`},
		{"times too large", checks(`"calls": [{"tool": "refund", "times": 2147483648}]`), `turns[0].checks.calls[0].times: must be a whole number`},
		{"bad times", checks(`"calls": [{"tool": "refund", "times": -1}]`), `turns[0].checks.calls[0].times: must be a whole number`},
		{"times in waits_for", checks(`"waits_for": [{"tool": "refund", "times": 1}]`), `turns[0].checks.waits_for[0].times: unknown field`},

		{"history ends with the person", `"history": [{"user": "a"}], ` + ok, `history[0]: the history must end with the assistant`},
		{"history of both", `"history": [{"user": "a", "assistant": "b"}, {"assistant": "c"}], ` + ok, `history[0].assistant: unknown field`},
		{"history of nothing", `"history": [{}], ` + ok, `history[0]: must have "user", or`},
		{"history call without a result", `"history": [{"calls": [{"tool": "x", "args": {}}]}], ` + ok, `history[0].calls[0]: must have "result" or "error"`},
		{"history call without args", `"history": [{"calls": [{"tool": "x", "result": 1}]}], ` + ok, `history[0].calls[0].args: is missing`},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := checkCase(c.body)
			if err == nil || !strings.Contains(err.Error(), "refund/a.json:1: ") || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("got %v\nwant a problem of refund/a.json:1 with %s", err, c.want)
			}
			if strings.Contains(err.Error(), "problems") {
				t.Errorf("one mistake, several problems: %v", err)
			}
		})
	}
}

// What is wrong with a file as a whole, or with the folder.
func TestCheckRefusesAFile(t *testing.T) {
	good := `{"weft_case": 1, "title": "T", "values": {"customer": "A"}, ` + ok + `}`
	many := `{"weft_case": 1, "title": "` + strings.Repeat("x", 1<<20) + `"}`
	for _, c := range []struct{ name, file, data, want string }{
		{"higher format", "a.json", `{"weft_case": 2, "news": 1}`, `refund/a.json:1: weft_case: must be 1, the only format`},
		{"no format", "a.json", strings.Replace(good, `"weft_case": 1, `, "", 1), `weft_case: is missing`},
		{"blank title", "a.json", strings.Replace(good, `"T"`, `" "`, 1), `title: must not be empty`},
		{"text after", "a.json", good + "\n{}", `refund/a.json:2: the file is not one JSON object`},
		{"no JSON", "a.json", "{\n\"a\": 01}", `refund/a.json:2: the file is not one JSON object`},
		{"empty file", "a.json", "", `refund/a.json:1: the file is not one JSON object`},
		{"a list", "a.json", "[]", `refund/a.json:1: the file is not one JSON object`},
		{"too deep", "a.json", strings.Repeat("[", 1<<20), `the file is not one JSON object`},
		{"invalid UTF-8", "a.json", "{\n\"title\": \"\xff\"}", `refund/a.json:2: the line is not valid UTF-8`},
		{"lone surrogate", "a.json", "{\n\"title\": \"\\ud800\"}", `refund/a.json:2: the line is not valid UTF-8, or has half`},
		{"byte order mark", "a.json", "\ufeff" + good, `byte order mark`},
		{"too large", "a.json", many, `refund/a.json: the file is over the limit of 1 MiB`},
		{"bad name", "Late Parcel.json", good, `"refund/Late Parcel.json": the case name is refused: use 1 to 64`},
		{"a name that is a command", "x\n::error::.json", good, `"refund/x\n::error::.json": the case name`},
		{"another file", "notes.txt", "x", `refund/notes.txt: only case files`},
		{"a folder", "more/a.json", good, `refund/more: a folder is refused`},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := check("refund", fstest.MapFS{"z.json": {Data: []byte(good)}, c.file: {Data: []byte(c.data)}}, support(), nil)
			if err == nil || !strings.Contains(err.Error(), c.want) || strings.Contains(err.Error(), "problems") {
				t.Errorf("got %v\nwant one problem with %s", err, c.want)
			}
		})
	}

	skipped := fstest.MapFS{"z.json": {Data: []byte(good)}, "README.md": {}, ".hidden": {}}
	if err := check("refund", skipped, support(), nil); err != nil {
		t.Error(err)
	}
	delete(skipped, "z.json")
	if err := check("refund", skipped, support(), nil); err == nil || !strings.Contains(err.Error(), "the folder holds no case") {
		t.Errorf("no case: %v", err)
	}
	twins := fstest.MapFS{"late.json": {Data: []byte(good)}, "Late.json": {Data: []byte(good)}}
	if err := check("refund", twins, support(), nil); err == nil || !strings.Contains(err.Error(), "refund/late.json: the name differs from Late.json only in upper and lower case") {
		t.Errorf("two names: %v", err)
	}
	odd := fstest.MapFS{"a b.json": {Data: []byte(good)}, "A b.json": {Data: []byte(good)}}
	if err := check("refund", odd, support(), nil); err == nil || !strings.Contains(err.Error(), `differs from "A b.json" only`) {
		t.Errorf("two odd names: %v", err)
	}
	if err := check("refund", os.DirFS("testdata/none"), support(), nil); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("no folder: %v", err)
	}
	if err := check("Refund", skipped, support(), nil); err == nil || !strings.Contains(err.Error(), `the suite name "Refund" is refused`) {
		t.Errorf("suite name: %v", err)
	}
	if check("refund", nil, support(), nil) == nil || check("refund", twins, nil, nil) == nil {
		t.Error("no folder or no definition was accepted")
	}
}

func TestCheckWithoutPromptAndOutput(t *testing.T) {
	plain := must(thread.Define("plain", core.New(wefttest.Script(), tool[orderID]("find_order"))))
	err := check("refund", oneCase(`"turns": [{"user": "Hi", "checks": {"output": {"a": 1}}}]`), plain, nil)
	for _, want := range []string{
		`values: the agent has no prompt file, so it takes no values`,
		`turns[0].checks.output: the agent offers no typed answer`,
	} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("got %v\nwant %s", err, want)
		}
	}
}

func TestCheckSetup(t *testing.T) {
	fake := func(context.Context, json.RawMessage) (string, error) { return "", nil }
	fine := func(context.Context) (string, error) { return "", nil }
	calls := 0
	err := check("refund", oneCase(`"turns": [{"user": "Hi", "checks": {"go": ["used"]}}]`), support(), func(tr *Trial) {
		calls++
		tr.Fake("refund", fake)
		tr.Fake("refund", fake)
		tr.Fake("find_order", nil)
		tr.Fake("refnd", fake)
		tr.Fake("researcher", fake)
		tr.Fake("researcher_status", fake)
		tr.Fake("submit_output", fake)
		tr.Check("used", fine)
		tr.Check("used", fine)
		tr.Check("empty", nil)
		tr.Check(" ", fine)
	})
	if err == nil || calls != 1 {
		t.Fatalf("err %v, %d calls of Setup", err, calls)
	}
	want := []string{
		`eval: suite "refund": 10 problems:`,
		`  Setup: Fake "refund" is registered twice`,
		`  Setup: Fake "find_order" has no function`,
		`  Setup: Fake: neither the agent nor a subagent has a tool "refnd"; known: delete_order, find_order, late_tool, open_tool, refund, search_web`,
		`  Setup: Fake: "researcher" is a subagent, and a subagent runs in a trial: fake the subagent's tools`,
		`  Setup: Fake: "researcher_status" controls a subagent, and weft answers it itself: fake the subagent's tools`,
		`  Setup: Fake: "submit_output" takes the agent's typed answer, and weft answers it itself: use the check "output"`,
		`  Setup: Check "used" is registered twice`,
		`  Setup: Check "empty" has no function`,
		`  Setup: a Check has no name`,
		`  Setup: Check "empty": no case names it under "go"`,
	}
	if got := strings.Split(err.Error(), "\n"); !slices.Equal(got, want) {
		t.Errorf("got\n%s\nwant\n%s", err, strings.Join(want, "\n"))
	}
}

// A key inside a value may be a customer's address: no problem holds it.
func TestCheckPrintsNoPrivateKey(t *testing.T) {
	const twice = `{"jane@example.com": 1, "jane@example.com": 2}`
	checks := func(c string) string { return `"turns": [{"user": "Hi", "checks": {` + c + `}}]` }
	for _, c := range []struct{ body, field string }{
		{`"tools": {"open_tool": [{"args": ` + twice + `, "result": 1}]}, ` + ok, "tools.open_tool[0].args: "},
		{`"tools": {"open_tool": [{"result": {"a": [` + twice + `]}}]}, ` + ok, "tools.open_tool[0].result: "},
		{`"history": [{"calls": [{"tool": "x", "args": ` + twice + `, "result": 1}]}], ` + ok, "history[0].calls[0].args: "},
		{checks(`"output": {"detail": ` + twice + `}`), "turns[0].checks.output: "},
		{checks(`"output": {"detail": {"jane@example.com": {}}}`), "turns[0].checks.output: "},
		{checks(`"calls": [{"tool": "refund", "args": {"lines": [{"jane@example.com": 1}]}}]`), "turns[0].checks.calls[0].args: "},
		{`"turns": [{"user": "Hi", "values": ` + twice + `, "checks": {"answer_has": ["x"]}}]`, "turns[0].values: "},
		{`"turns": [{"user": "Hi", "values": {"jane@example.com": []}, "checks": {"answer_has": ["x"]}}]`, "turns[0].values: "},
	} {
		err := checkCase(c.body)
		if err == nil || !strings.Contains(err.Error(), "refund/a.json:1: "+c.field) || strings.Contains(err.Error(), "jane") {
			t.Errorf("want a problem of %sand no key, got %v", c.field, err)
		}
	}
}

// Tools that the agent and its subagent both have, and schemas that do not
// tell every name.
func TestCheckTools(t *testing.T) {
	raw := func(name, schema string, opts ...core.ToolOption) *core.ToolDef {
		return core.RawTool(name, "A tool.", must(core.ParseSchema([]byte(schema))), func(context.Context, json.RawMessage) (string, error) { return "", nil }, core.NoApproval()).With(opts...)
	}
	const a = `{"type":"object","properties":{"a":{},"n":{"properties":{"x":{}}}}}`
	const b = `{"type":"object","properties":{"b":{},"n":{"properties":{"y":{}}}}}`
	const has = `"properties":{"a":{}}`
	subagent := must(thread.Define("research", core.New(wefttest.Script(), core.Output[verdict](),
		raw("both", b, core.RequireApproval()), raw("half_open", `{"type":"object"}`), raw("half_closed", a), raw("also", a))))
	def := must(thread.Define("support", core.New(wefttest.Script(),
		raw("both", a), raw("half_open", a), raw("half_closed", `{"type":"object"}`),
		raw("ref", `{"type":"object","$ref":"#/x",`+has+`}`), raw("any_of", `{"type":"object","anyOf":[],`+has+`}`),
		raw("one_of", `{"type":"object","oneOf":[],`+has+`}`), raw("all_of", `{"type":"object","allOf":[],`+has+`}`),
		raw("pattern", `{"type":"object","patternProperties":{},`+has+`}`), raw("more", `{"type":"object","additionalProperties":{},`+has+`}`),
		raw("no_more", `{"type":"object","additionalProperties":false,`+has+`}`), raw("nothing", `{"type":"object","properties":{}}`),
		raw("tuple", `{"type":"object","properties":{"l":{"prefixItems":[{}],"items":{"properties":{}}}}}`),
		raw("list", `{"type":"object","properties":{"l":{"items":{"properties":{}}}}}`), raw("any_list", `{"type":"object","properties":{"l":{}}}`),
	), thread.Subagent("asks", "Asks.", subagent, thread.ToolPolicy(core.NoApproval())), thread.Subagent("also", "Asks too.", subagent, thread.ToolPolicy(core.NoApproval()))))
	calls := func(tool, args string) string {
		return `"turns": [{"user": "Hi", "checks": {"calls": [{"tool": "` + tool + `", "args": ` + args + `}]}}]`
	}
	for _, c := range []struct{ body, want string }{
		{calls("both", `{"a": 1, "b": 1, "n": {"x": 1, "y": 1}}`), ""},
		{calls("both", `{"c": 1}`), "known: a, b, n"},
		{calls("both", `{"n": {"z": 1}}`), "known: x, y"},
		{calls("half_open", `{"c": 1}`), ""},
		{calls("half_closed", `{"c": 1}`), ""},
		{calls("ref", `{"c": 1}`), ""},
		{calls("any_of", `{"c": 1}`), ""},
		{calls("one_of", `{"c": 1}`), ""},
		{calls("all_of", `{"c": 1}`), ""},
		{calls("pattern", `{"c": 1}`), ""},
		{calls("more", `{"c": 1}`), ""},
		{calls("no_more", `{"c": 1}`), "known: a"},
		{calls("nothing", `{"c": 1}`), "none is known"},
		{calls("tuple", `{"l": [{"c": 1}]}`), ""},
		{calls("any_list", `{"l": [{"c": 1}]}`), ""},
		{calls("list", `{"l": [{"c": 1}]}`), "none is known"},
		{calls("asks", `{"c": 1}`), `the tool "asks" has here; known: prompt`},
		{calls("submit_output", `{}`), `use the check "output"`},
		{`"turns": [{"user": "Hi", "checks": {"output": {"refunded": true}}}]`, "the agent offers no typed answer"},
		{`"turns": [{"user": "Hi", "approvals": {"both": "approve"}, "checks": {"answer_has": ["x"]}}]`, ""},
		{`"tools": {"also": [{"args": {"a": 1}, "result": 1}]}, ` + ok, ""},
	} {
		err := check("refund", fstest.MapFS{"a.json": {Data: []byte(`{"weft_case": 1, "title": "T", ` + c.body + `}`)}}, def, nil)
		if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
			t.Errorf("%s\ngot %v\nwant %q", c.body, err, c.want)
		}
	}
}

// What a file on disk can be beside a file.
func TestCheckFilesOnDisk(t *testing.T) {
	dir := t.TempDir()
	link := func(to, name string) {
		if err := os.Symlink(to, filepath.Join(dir, name)); err != nil {
			t.Skip(err)
		}
	}
	data := `{"weft_case": 1, "title": "T", "values": {"customer": "A"}, ` + ok + `}`
	if err := os.WriteFile(filepath.Join(dir, ".real"), []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	link(".real", "good.json")
	if err := check("refund", os.DirFS(dir), support(), nil); err != nil {
		t.Errorf("a link to a file: %v", err)
	}
	link("/dev/null", "device.json")
	link(".", "folder.json")
	link("gone", "gone.json")
	const want = `eval: suite "refund": 3 problems:
  refund/device.json: not a regular file
  refund/folder.json: not a regular file
  refund/gone.json: no such file or directory`
	if err := check("refund", os.DirFS(dir), support(), nil); err == nil || err.Error() != want {
		t.Errorf("got\n%v\nwant\n%s", err, want)
	}
}

// A file that was not read may name a Go check: none is said to be unused.
// Neither is a refusal said twice.
func TestCheckSaysNoMoreThanItKnows(t *testing.T) {
	good := `{"weft_case": 1, "title": "T", "values": {"customer": "A"}, ` + ok + `}`
	for name, data := range map[string]string{
		"another format": `{"weft_case": 2}`, "no JSON": `{`, "too large": strings.Repeat(" ", maxCase+1),
	} {
		folder := fstest.MapFS{"a.json": {Data: []byte(data)}, "b.json": {Data: []byte(good)}}
		if err := check("refund", folder, support(), goSide); err == nil || strings.Contains(err.Error(), "Setup") {
			t.Errorf("%s: %v", name, err)
		}
	}
	err := check("refund", oneCase(`"turns": [{"user": "Hi", "checks": {"go": ["paid"]}}]`), support(), goSide)
	if err == nil || !strings.Contains(err.Error(), `no Check "paid" is registered; known: "paid exactly once"`) {
		t.Errorf("a name with spaces in a list: %v", err)
	}
	err = check("refund", fstest.MapFS{"a.json": {Data: []byte(`{"weft_case": 1, "title": "T",
		"turns": [{"user": "a", "checks": {"answer_has": ["x"]}}, {"user": "b", "values": {"vip": true}}]}`)}}, support(), nil)
	if err == nil || strings.Count(err.Error(), `value "customer" is missing`) != 1 {
		t.Errorf("a missing value, two turns: %v", err)
	}
}

// Names and lists in a problem, and the problems, have limits.
func TestCheckLimits(t *testing.T) {
	long := strings.Repeat("k", 90)
	err := checkCase("\n\"" + long + "1\": 1,\n\"" + long + "2\": 1, " + ok)
	short := `["` + long[:maxShown] + `…"]: unknown field`
	for _, line := range []string{"2", "3"} {
		if err == nil || !strings.Contains(err.Error(), "refund/a.json:"+line+": "+short) {
			t.Errorf("no problem at line %s with a short name: %v", line, err)
		}
	}

	// Far down, a problem has the place of a field above it.
	deep := strings.Repeat(`{"a":`, 500) + `{"b": 1, "b": 2}` + strings.Repeat("}", 500)
	if err := checkCase(`"x": ` + deep + `, ` + ok); err == nil || len(err.Error()) > 400 {
		t.Errorf("a key twice far down: %v", err)
	}

	var tools []core.Option
	for i := range maxChoice + 3 {
		tools = append(tools, tool[orderID](fmt.Sprintf("tool_%02d", i)))
	}
	def := must(thread.Define("many", core.New(wefttest.Script(), tools...)))
	unknown := make([]string, maxProblems+1)
	for i := range unknown {
		unknown[i] = `"x"`
	}
	err = check("refund", fstest.MapFS{"a.json": {Data: []byte(`{"weft_case": 1, "title": "T",
		"turns": [{"user": "a"}], "checks": {"never_calls": [` + strings.Join(unknown, ",") + `]}}`)}}, def, nil)
	if err == nil {
		t.Fatal("accepted")
	}
	lines := strings.Split(err.Error(), "\n")
	if len(lines) != maxProblems+2 || lines[0] != `eval: suite "refund": 51 problems:` || lines[len(lines)-1] != "  and 1 more" {
		t.Errorf("%d lines, from %q to %q", len(lines), lines[0], lines[len(lines)-1])
	}
	if !strings.HasSuffix(lines[1], "tool_10, tool_11 and 3 more") {
		t.Errorf("got %q", lines[1])
	}
}

// All problems of a folder come at once, in one order, and none holds
// what a value, an argument, a result or a message holds.
func TestCheckReportsAllAtOnce(t *testing.T) {
	folder := fstest.MapFS{
		"b.json": {Data: []byte(`{
  "weft_case": 1,
  "title": "T",
  "values": {"customer": 4711, "s3cret": "s3cret"},
  "turns": [{"user": "s3cret", "checks": {"calls": [{"tool": "refund", "args": {"amnt": "s3cret"}}]}}]
}`)},
		"a.json": {Data: []byte(`{
  "weft_case": 1,
  "title": "T",
  "values": {"customer": "s3cret"},
  "turns": [{"user": "Hi", "checks": {"anwser_has": ["s3cret"]}}],
  "tools": {"find_order": [{"args": "s3cret", "result": "s3cret"}]}
}`)},
	}
	want := `eval: suite "refund": 5 problems:
  refund/a.json:5: turns[0].checks.anwser_has: unknown field; known: answer_has, answer_lacks, calls, go, never_calls, output, waits_for
  refund/a.json:6: tools.find_order[0].args: must be an object {…}
  refund/b.json:4: values: the prompt does not declare the value on this line; known: customer, vip
  refund/b.json:5: turns[0]: the prompt cannot take the values of this turn: support: value "customer" must be a string, got a number
  refund/b.json:5: turns[0].checks.calls[0].args: a field on this line is not one the tool "refund" has here; known: amount, labels, lines, order`
	for range 20 {
		if err := check("refund", folder, support(), nil); err == nil || err.Error() != want {
			t.Fatalf("got\n%v\nwant\n%s", err, want)
		}
	}
}

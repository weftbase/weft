package eval

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"testing/synctest"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/prompt"
	"github.com/weftbase/weft/thread"
)

// echo answers with the last message, after do.
func echo(do func(ctx context.Context, said string)) modelFunc {
	return func(ctx context.Context, req core.ModelRequest) wefttest.Step {
		said := req.Messages[len(req.Messages)-1].Text()
		if do != nil {
			do(ctx, said)
		}
		return wefttest.Say(said)
	}
}

// echoSuite has a case per pair of name and message; an answer of an echo
// must have "good".
func echoSuite(m core.Model, pairs ...string) Suite {
	files := fstest.MapFS{}
	for i := 0; i < len(pairs); i += 2 {
		files[pairs[i]+".json"] = &fstest.MapFile{Data: fmt.Appendf(nil, `{"weft_case": 1, "title": "T", "turns": [{"user": %q, "checks": {"answer_has": ["good"]}}]}`, pairs[i+1])}
	}
	return Suite{Name: "echo", Cases: files, Definition: desk(m), MaxTokens: 100_000}
}

func live(t *testing.T) (dir string) {
	dir = filepath.Join(t.TempDir(), "made", "here")
	t.Setenv("WEFT_EVAL", "live")
	t.Setenv("WEFT_EVAL_OUT", dir)
	return dir
}

func files(t *testing.T, dir string) (names []string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func readResult(t *testing.T, path string) *Result {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var r Result
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(&r); err != nil {
		t.Fatal(err)
	}
	return &r
}

// Test calls a model only with WEFT_EVAL=live (TestProcess has the wrong
// values), Run always.
func TestSwitch(t *testing.T) {
	var asked atomic.Int64
	s := echoSuite(echo(func(context.Context, string) { asked.Add(1) }), "a", "good")
	dir := live(t)
	t.Setenv("WEFT_EVAL", "")
	if r := Test(t, s); r != nil || asked.Load() != 0 || files(t, dir) != nil {
		t.Errorf("a plain go test gave %+v, %d model calls, files %q", r, asked.Load(), files(t, dir))
	}
	for i, v := range []string{"", "1"} {
		t.Setenv("WEFT_EVAL", v)
		if r, err := Run(t.Context(), s); err != nil || r.Totals.Passed != 3 || asked.Load() != int64(3*(i+1)) {
			t.Errorf("%q: %+v, %v after %d model calls", v, r, err, asked.Load())
		}
	}
}

func TestTestPlays(t *testing.T) {
	dir := live(t)
	before := time.Now().UTC().Truncate(time.Second)
	r := Test(t, echoSuite(echo(nil), "a", "good", "b", "bad", "c", "<good>", "d", "<b>"))
	if r == nil || r.Verdict != VerdictNoLimit || r.Totals != (Totals{Cases: 4, Trials: 12, Passed: 6, Failed: 6}) || r.Partial || r.Tokens != 12*callTokens ||
		r.Agent != "desk" || !slices.Equal(r.Models, []string{"func"}) || r.Prompts == nil || len(r.Prompts) != 0 || len(r.Run) != 32 || !strings.HasPrefix(r.SuiteHash, "e1:") ||
		r.Rules != (Rules{Repeats: 3, MaxTokens: 100_000}) || r.Started.Before(before) || r.Ended.Before(r.Started) || r.Started.Location() != time.UTC || r.Weft == "" || r.Format != 1 {
		t.Fatalf("the result is %+v", r)
	}
	for i, x := range r.Trials {
		if x.Case != []string{"a", "b", "c", "d"}[i/3] || x.Repeat != i%3+1 || x.Session != fmt.Sprintf("eval-%d", i+1) {
			t.Errorf("trial %d is %+v", i, x)
		}
	}
	if got := readResult(t, filepath.Join(dir, "echo.result.json")); !reflect.DeepEqual(got, r) {
		t.Errorf("the file has\n%+v\nwant\n%+v", got, r)
	}
	raw, _ := os.ReadFile(filepath.Join(dir, "echo.result.json"))
	if !bytes.Contains(raw, []byte(`"prompts": []`)) || !bytes.Contains(raw, []byte("<b>")) || !bytes.HasSuffix(raw, []byte("}\n")) {
		t.Errorf("the file is %s", raw)
	}

	// Each failed trial is there to look into, in another process too.
	want := []string{"echo.result.json"}
	for _, n := range []int{4, 5, 6, 10, 11, 12} {
		want = append(want, fmt.Sprintf("echo.%s.eval-%d.jsonl", r.Run, n))
	}
	slices.Sort(want)
	if got := files(t, dir); !slices.Equal(got, want) {
		t.Fatalf("the files are %q", got)
	}
	f, err := os.Open(filepath.Join(dir, "echo."+r.Run+".eval-4.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	st := thread.Memory()
	key, err := st.Import(t.Context(), f)
	if err != nil {
		t.Fatal(err)
	}
	if ms, err := st.Session(key).Messages(t.Context()); err != nil || len(ms) != 2 || ms[1].Text() != "bad" {
		t.Errorf("the session has %+v, %v", ms, err)
	}
}

// The repeats of a case are played two at a time, the cases in order.
func TestTwoAtATime(t *testing.T) {
	live(t)
	var mu sync.Mutex
	now, most := map[string]int{}, 0
	var order []string
	pair := make(chan struct{})
	s := echoSuite(echo(func(_ context.Context, said string) {
		mu.Lock()
		now[said]++
		most = max(most, now[said])
		if len(now) != 1 {
			t.Errorf("played together: %v", now)
		}
		if !slices.Contains(order, said) {
			order = append(order, said)
		}
		mu.Unlock()
		select { // the four of a case can only meet in pairs
		case pair <- struct{}{}:
		case <-pair:
		case <-time.After(time.Minute):
			t.Error("no second trial came")
		}
		mu.Lock()
		if now[said]--; now[said] == 0 {
			delete(now, said)
		}
		mu.Unlock()
	}), "a", "good 1", "b", "good 2")
	s.Repeats = 4
	if r, err := Run(t.Context(), s); err != nil || r.Totals.Passed != 8 || most != 2 || !slices.Equal(order, []string{"good 1", "good 2"}) {
		t.Errorf("%+v, %v; %d at once, in the order %q", r, err, most, order)
	}
}

// The first refused model call ends the run.
func TestModelRequestsDenied(t *testing.T) {
	live(t)
	var asked atomic.Int64
	s := echoSuite(modelFunc(func(context.Context, core.ModelRequest) wefttest.Step {
		asked.Add(1)
		return wefttest.Fail(core.ErrModelRequestsDenied)
	}), "a", "good", "b", "good", "c", "good")
	s.Repeats = 10
	r, err := Run(t.Context(), s)
	if err != nil || r.Verdict != VerdictIncomplete || r.Totals.NotPlayed < 28 || asked.Load() > 2 || !strings.HasPrefix(r.Why[len(r.Why)-1], "WEFT_MODEL_REQUESTS=deny refused a model call: ") {
		t.Errorf("%d calls, %+v, %v", asked.Load(), r, err)
	}
}

func TestRunStopped(t *testing.T) {
	dir := live(t)
	ctx, cancel := context.WithCancelCause(t.Context())
	s := echoSuite(echo(func(context.Context, string) { cancel(errors.New("enough")) }), "a", "good", "b", "good")
	s.Repeats = 2
	r, err := Run(ctx, s)
	if err != nil || r.Verdict != VerdictIncomplete || r.Totals.Broken == 0 || r.Totals.NotPlayed < 2 || !strings.Contains(strings.Join(r.Why, "|"), "the run was stopped (enough)") {
		t.Errorf("%+v, %v", r, err)
	}
	if got := readResult(t, filepath.Join(dir, "echo.result.json")); got.Verdict != r.Verdict {
		t.Errorf("the file has %+v", got)
	}
}

// What stands in the way of a run is an error, whatever the user's code
// does, and no model is called.
func TestRunRefuses(t *testing.T) {
	var asked atomic.Int64
	good := func() Suite {
		return echoSuite(echo(func(context.Context, string) { asked.Add(1) }), "a", "good")
	}
	full := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(full, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		change func(*Suite)
		out    string
		want   string
	}{
		"nothing at all":        {func(s *Suite) { *s = Suite{} }, "", "no folder of cases"},
		"no definition":         {func(s *Suite) { s.Definition = nil }, "", "not built by Define"},
		"wrong case":            {func(s *Suite) { s.Cases = fstest.MapFS{"a.json": {Data: []byte("{}")}} }, "", "echo/a.json:1"},
		"no cap":                {func(s *Suite) { s.MaxTokens = 0 }, "", `suite echo: MaxTokens is not set`},
		"rate":                  {func(s *Suite) { s.PassRate = 90 }, "", "suite echo: PassRate is 90"},
		"Setup panics":          {func(s *Suite) { s.Setup = func(*Trial) { panic("no file") } }, "", `suite "echo": Setup panicked: no file`},
		"Setup ends":            {func(s *Suite) { s.Setup = func(*Trial) { runtime.Goexit() } }, "", "Setup ended its goroutine"},
		"Setup wants a session": {func(s *Suite) { s.Setup = func(tr *Trial) { tr.Session() } }, "", "call it inside the check"},
		"folder panics":         {func(s *Suite) { s.Cases = panicFS{} }, "", "reading it panicked: no disk"},
		"source panics": {func(s *Suite) {
			s.Definition = desk(echo(nil), core.ToolSource(func() []*core.ToolDef { panic("no server") }))
		}, "", "no server"},
		"no place for the result": {func(*Suite) {}, filepath.Join(full, "x"), "WEFT_EVAL_OUT cannot take the result"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("WEFT_EVAL_OUT", tc.out)
			s := good()
			tc.change(&s)
			if r, err := Run(t.Context(), s); r != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("got %+v, %v; want %s", r, err, tc.want)
			}
		})
	}
	t.Setenv("WEFT_EVAL_OUT", "")
	ctx, cancel := context.WithCancelCause(t.Context())
	s := good()
	release := make(chan struct{})
	defer close(release)
	s.Setup = func(*Trial) { cancel(errors.New("enough")); <-release }
	if r, err := Run(ctx, s); r != nil || err == nil || !strings.Contains(err.Error(), "enough") {
		t.Errorf("a deaf Setup: %+v, %v", r, err)
	}
	if asked.Load() != 0 {
		t.Errorf("%d model calls", asked.Load())
	}
}

type panicFS struct{}

func (panicFS) Open(string) (fs.File, error) { panic("no disk") }

// A ToolSource that fails only once the run began breaks its trial.
func TestRunSourcePanicsLater(t *testing.T) {
	live(t)
	reads := 0
	s := echoSuite(echo(nil), "a", "good")
	s.Repeats = 1
	s.Definition = desk(echo(nil), core.ToolSource(func() []*core.ToolDef {
		if reads++; reads > 1 {
			panic("no server")
		}
		return []*core.ToolDef{tool[orderID]("find_order")}
	}))
	r, err := Run(t.Context(), s)
	if err != nil || r.Totals.Broken != 1 || !strings.Contains(r.Trials[0].Reasons[0], "no worker can play the agent: ") {
		t.Errorf("%+v, %v", r, err)
	}
}

// A ToolSource that hangs or ends its goroutine once the run began breaks
// its trial too: at the second read, which is making the worker, and at the
// third, which is the worker's own.
func TestRunSourceFailsLater(t *testing.T) {
	live(t)
	suiteOf := func(at int64, fail func()) Suite {
		var reads atomic.Int64
		s := echoSuite(echo(nil), "a", "good")
		s.Repeats = 1
		s.Definition = desk(echo(nil), core.ToolSource(func() []*core.ToolDef {
			if reads.Add(1) >= at {
				fail()
			}
			return []*core.ToolDef{tool[orderID]("find_order")}
		}))
		return s
	}
	for _, at := range []int64{2, 3} {
		t.Run(fmt.Sprint("hangs", at), func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			release := make(chan struct{})
			defer close(release)
			start := time.Now()
			r, err := Run(ctx, suiteOf(at, func() { cancel(errors.New("enough")); <-release }))
			if err != nil || r.Verdict != VerdictIncomplete || r.Trials[0].Case != "a" || r.Trials[0].State != TrialBroken || time.Since(start) > 2*leaveLimit+5*time.Second {
				t.Errorf("%+v, %v after %v", r, err, time.Since(start))
			}
		})
		t.Run(fmt.Sprint("goexit", at), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { // the worker's own ends at turnLimit
				r, err := Run(t.Context(), suiteOf(at, runtime.Goexit))
				if err != nil || r.Verdict != VerdictIncomplete || r.Trials[0].Case != "a" || r.Trials[0].State != TrialBroken || len(r.Trials[0].Reasons) != 1 {
					t.Errorf("%+v, %v", r, err)
				}
			})
		})
	}
}

// A model that reports no tokens cannot be limited, and the result says so;
// not of one that reports them, nor when no model answered.
func TestNoUsage(t *testing.T) {
	live(t)
	run := func(m core.Model) *Result {
		s := echoSuite(m, "a", "good")
		s.PassRate, s.MaxTokens = 0.5, 1000
		r, err := Run(t.Context(), s)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	const why = "the model func reported no tokens, so MaxTokens could not limit it"
	if r := run(noUsage{echo(nil)}); r.Verdict != VerdictPass || !slices.Equal(r.Why, []string{why}) || !strings.Contains(report(r), "PASS  "+why+"\n") {
		t.Errorf("%+v\n%s", r, report(r))
	}
	for _, m := range []core.Model{echo(nil), wefttest.Script()} {
		if r := run(m); strings.Contains(strings.Join(r.Why, "|"), "reported no tokens") {
			t.Errorf("%+v", r)
		}
	}
}

type noUsage struct{ modelFunc }

func (m noUsage) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(yield func(core.ModelEvent, error) bool) {
		for e, err := range m.modelFunc.Stream(ctx, req) {
			if f, ok := e.(core.ModelFinish); ok {
				f.Usage = core.Usage{}
				e = f
			}
			if !yield(e, err) {
				return
			}
		}
	}
}

// A session that cannot be read any more is an error beside the result.
func TestSessionUnreadable(t *testing.T) {
	live(t)
	r, err := Run(t.Context(), Suite{Name: "echo", MaxTokens: 1000, Repeats: 1, Definition: desk(echo(nil)),
		Cases: fstest.MapFS{"a.json": {Data: []byte(`{"weft_case": 1, "title": "T", "turns": [{"user": "x", "checks": {"go": ["erase"]}}]}`)}},
		Setup: func(tr *Trial) {
			tr.Check("erase", func(ctx context.Context) (string, error) { return "", tr.Session().Erase(ctx, "test") })
		}})
	if r == nil || r.Totals.Broken != 1 || err == nil || !strings.Contains(err.Error(), "the session eval-1 of a: ") {
		t.Errorf("%+v, %v", r, err)
	}
}

// The first run of a process removes the results of an older one, also
// when it is refused, and no other file. A name that is no name is no path.
func TestOldResults(t *testing.T) {
	dir := live(t)
	good := echoSuite(echo(nil), "a", "good")
	good.Name = "old"
	noCap, wrong, badName := good, good, good
	noCap.MaxTokens = 0
	wrong.Cases = fstest.MapFS{"a.json": {Data: []byte("{}")}}
	badName.Name = "../old"
	keep := []string{"old-2.result.json", "old.2.result.json.bak", "old.x.result.json", "older.2.result.json"}
	for name, tc := range map[string]struct {
		s       Suite
		removes bool
	}{"no cap": {noCap, true}, "wrong case": {wrong, true}, "bad name": {badName, false}} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(dir, strings.ReplaceAll(name, " ", "-"), "out")
			t.Setenv("WEFT_EVAL_OUT", dir)
			if err := os.MkdirAll(dir, 0o777); err != nil {
				t.Fatal(err)
			}
			up := filepath.Join(filepath.Dir(dir), "old.result.json")
			for _, f := range append([]string{"old.result.json", "old.2.result.json", "old.13.result.json", "../old.result.json"}, keep...) {
				if err := os.WriteFile(filepath.Join(dir, f), []byte("old"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if r, err := Run(t.Context(), tc.s); r != nil || err == nil {
				t.Errorf("%+v, %v", r, err)
			}
			want := keep
			if !tc.removes {
				want = slices.Sorted(slices.Values(append([]string{"old.result.json", "old.2.result.json", "old.13.result.json"}, keep...)))
			}
			if got := files(t, dir); !slices.Equal(got, want) {
				t.Errorf("left are %q, want %q", got, want)
			}
			if _, err := os.Stat(up); err != nil {
				t.Error(err)
			}
		})
	}
}

// A check reads the session of its own trial, which is closed after it,
// also when the trial ended early; and so is a fake's.
func TestTrialSession(t *testing.T) {
	live(t)
	var mu sync.Mutex
	var kept []*thread.Session
	keep := func(s *thread.Session) *thread.Session {
		mu.Lock()
		defer mu.Unlock()
		kept = append(kept, s)
		return s
	}
	s := Suite{Name: "refund", MaxTokens: 100_000, Repeats: 2, Cases: fstest.MapFS{
		"a.json": {Data: []byte(`{"weft_case": 1, "title": "T", "turns": [{"user": "Refund it", "checks": {"go": ["looked up first"]}}]}`)},
		"b.json": {Data: []byte(`{"weft_case": 1, "title": "T", "turns": [{"user": "Delete it", "checks": {"never_calls": ["delete_order"]}}]}`)},
	}, Definition: desk(modelFunc(func(_ context.Context, req core.ModelRequest) wefttest.Step {
		switch last := req.Messages[len(req.Messages)-1]; {
		case last.Text() == "Delete it":
			return wefttest.ToolCalls(wefttest.Call{Name: "find_order", Args: `{"id":1}`}, wefttest.Call{Name: "delete_order", Args: `{"id":1}`})
		case last.Role == core.RoleUser:
			return call1("refund", refund40)
		}
		return wefttest.Say("Done.")
	})), Setup: func(tr *Trial) {
		tr.Fake("find_order", func(context.Context, json.RawMessage) (string, error) { keep(tr.Session()); return "", nil })
		tr.Fake("refund", func(context.Context, json.RawMessage) (string, error) { return "paid", nil })
		tr.Check("looked up first", func(ctx context.Context) (string, error) {
			ms, err := keep(tr.Session()).Messages(ctx)
			if err != nil || len(ms) != 4 {
				return "", fmt.Errorf("%d messages, %w", len(ms), err)
			}
			return "refund before find_order", nil
		})
	}}
	r, err := Run(t.Context(), s)
	if err != nil || r.Totals.Failed != 4 || r.Trials[0].Reasons[0] != `turn 1: the Go check "looked up first" found: refund before find_order` {
		t.Fatalf("%+v, %v", r, err)
	}
	if len(kept) < 2 {
		t.Fatalf("%d sessions", len(kept))
	}
	ids := map[string]bool{}
	for _, s := range kept {
		ids[s.Key().ID] = true
		if _, err := s.Messages(t.Context()); !errors.Is(err, thread.ErrClosed) {
			t.Errorf("%v can still be read: %v", s.Key(), err)
		}
	}
	if !ids["eval-1"] || !ids["eval-2"] {
		t.Errorf("the checks read %v", ids)
	}
}

// The result names every prompt and model that ran: a subagent's, and those
// of a turn that was stopped in the middle.
func TestResultPromptsAndModels(t *testing.T) {
	live(t)
	named := func(name string, steps ...wefttest.Step) core.Model {
		return namedModel{wefttest.Script(steps...), name}
	}
	text := func(name string) *prompt.Prompt { return must(prompt.Parse(name, []byte("You work for "+name))) }
	subagent := must(thread.Define("research", core.New(named("small", wefttest.Say("found"))), thread.Instructions(text("research"))))
	lead := must(thread.Define("lead", core.New(named("large", call1("researcher", `{"message":"Look"}`), call1("delete_order", `{"id":1}`)), tool[orderID]("delete_order")),
		thread.Instructions(text("lead")), thread.Subagent("researcher", "Researches.", subagent, thread.ToolPolicy(core.NoApproval()))))
	r, err := Run(t.Context(), Suite{Name: "both", Repeats: 1, MaxTokens: 1000, Definition: lead, Cases: fstest.MapFS{"a.json": {Data: []byte(`{"weft_case": 1, "title": "T", "turns": [{"user": "Go", "checks": {"never_calls": ["delete_order"]}}]}`)}}})
	if err != nil {
		t.Fatal(err)
	}
	want := []PromptVersion{{"lead", text("lead").Version()}, {"research", text("research").Version()}}
	if r.Totals.Failed != 1 || r.Tokens != 3*callTokens || !slices.Equal(r.Prompts, want) || !slices.Equal(r.Models, []string{"large", "small"}) {
		t.Errorf("%+v", r)
	}
}

// The version in the result is that of the text the model read: another one
// for another text, the same for another comment. A subagent that did not run
// is not in it, and one that ran under the same prompt name with another
// text makes the result one of neither.
func TestResultPromptVersion(t *testing.T) {
	run := func(lead, subagent *prompt.Prompt, steps ...wefttest.Step) *Result {
		t.Helper()
		opts := func(p *prompt.Prompt) (out []thread.DefineOption) {
			if p != nil {
				out = append(out, thread.Instructions(p))
			}
			return out
		}
		h := must(thread.Define("research", core.New(wefttest.Script(wefttest.Say("found"))), opts(subagent)...))
		def := must(thread.Define("lead", core.New(wefttest.Script(steps...)), append(opts(lead), thread.Subagent("researcher", "Researches.", h, thread.ToolPolicy(core.NoApproval())))...))
		s := Suite{Name: "echo", Repeats: 1, MaxTokens: 1000, Definition: def, Cases: fstest.MapFS{"a.json": {Data: []byte(`{"weft_case": 1, "title": "T", "must": true, "turns": [{"user": "Go", "checks": {"answer_has": ["good"]}}]}`)}}}
		r, err := Run(t.Context(), s)
		if err != nil || r.Totals.Passed != 1 {
			t.Fatalf("%+v, %v", r, err)
		}
		return r
	}
	t.Setenv("WEFT_EVAL_OUT", "")
	text := func(s string) *prompt.Prompt { return must(prompt.Parse("support", []byte(s))) }
	say, ask := wefttest.Say("good"), call1("researcher", `{"message":"Look"}`)

	first := run(text("---\n# one\n---\nBe kind."), text("Search."), say)
	if len(first.Prompts) != 1 || first.Prompts[0].Name != "support" || !strings.HasPrefix(first.Prompts[0].Version, "p1:") || first.Verdict != VerdictPass {
		t.Fatalf("%+v", first)
	}
	if r := run(text("---\n# two\n---\nBe kind."), nil, say); !slices.Equal(r.Prompts, first.Prompts) {
		t.Errorf("another comment: %v, was %v", r.Prompts, first.Prompts)
	}
	if r := run(text("Be quick."), nil, say); len(r.Prompts) != 1 || r.Prompts[0] == first.Prompts[0] {
		t.Errorf("another text: %v, was %v", r.Prompts, first.Prompts)
	}
	if r := run(text("Be kind."), text("Be kind."), ask, say); !slices.Equal(r.Prompts, first.Prompts) || r.Verdict != VerdictPass {
		t.Errorf("the subagent has the same: %+v", r)
	}
	if r := run(text("Be kind."), text("Search."), ask, say); len(r.Prompts) != 2 || r.Verdict != VerdictIncomplete {
		t.Errorf("two versions: %+v", r)
	}
	r := run(nil, nil, ask, say)
	if r.Prompts == nil || len(r.Prompts) != 0 || !strings.Contains(report(r), "\nprompt: no prompt version\n") {
		t.Errorf("no prompt: %+v\n%s", r, report(r))
	}
}

// Prompts and models are sorted, by name and then version.
func TestResultSorts(t *testing.T) {
	t.Setenv("WEFT_EVAL_OUT", "")
	l, err := echoSuite(echo(nil), "a", "good").start(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range []string{"d", "b", "e", "a", "c", "f"} {
		l.models[x] = 1
		l.prompts[PromptVersion{"p", x}] = true
		l.prompts[PromptVersion{x, "1"}] = true
	}
	r, err := l.result()
	if got := fmt.Sprint(r.Models, r.Prompts); err != nil || got != "[a b c d e f] [{a 1} {b 1} {c 1} {d 1} {e 1} {f 1} {p a} {p b} {p c} {p d} {p e} {p f}]" {
		t.Errorf("%s, %v", got, err)
	}
}

type namedModel struct {
	core.Model
	name string
}

func (m namedModel) Info() core.ModelInfo { return core.ModelInfo{Provider: "test", Name: m.name} }

func TestWriteWhole(t *testing.T) {
	dir := t.TempDir()
	text := func(s string, err error) func(io.Writer) error {
		return func(w io.Writer) error { _, _ = io.WriteString(w, s); return err }
	}
	if err := writeWhole(dir, "a", text("old", nil)); err != nil {
		t.Fatal(err)
	}
	if err := writeWhole(dir, "a", text("ne", errors.New("full"))); err == nil {
		t.Error("no error")
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "a")); string(b) != "old" || len(files(t, dir)) != 1 {
		t.Errorf("%q, files %q", b, files(t, dir))
	}
}

// A result that cannot be written is an error beside the result.
func TestResultNotWritten(t *testing.T) {
	dir := live(t)
	s := echoSuite(echo(func(context.Context, string) { _ = os.RemoveAll(dir) }), "a", "good")
	s.Repeats = 1
	if r, err := Run(t.Context(), s); err == nil || r == nil || r.Totals.Passed != 1 {
		t.Errorf("%+v, %v", r, err)
	}
}

// The tests below run Test in a process of its own: it has to fail there,
// or gets flags. child is the function that runs in it.

func child(t *testing.T) {
	if os.Getenv("WEFT_TEST_EVAL_CHILD") == "" {
		t.Skip("runs in a process of TestProcess")
	}
}

func TestChildFails(t *testing.T) {
	child(t)
	s := echoSuite(echo(nil), "a", "good", "b", "bad", "c", "good")
	s.PassRate = 0.9
	Test(t, s)
}

func TestChildPasses(t *testing.T) {
	child(t)
	if Test(t, echoSuite(echo(nil), "a", "good", "b", "good")) == nil {
		t.Log("no result")
	}
}

func TestChildHangs(t *testing.T) {
	child(t)
	Test(t, echoSuite(echo(func(ctx context.Context, _ string) { <-ctx.Done() }), "a", "good", "b", "good"))
}

func TestChildDeaf(t *testing.T) {
	child(t)
	Test(t, echoSuite(echo(func(context.Context, string) { select {} }), "a", "good"))
}

func TestChildLosesFolder(t *testing.T) {
	child(t)
	Test(t, echoSuite(echo(func(context.Context, string) { _ = os.RemoveAll(os.Getenv("WEFT_EVAL_OUT")) }), "a", "good"))
}

func TestChildExits(t *testing.T) {
	child(t)
	Test(t, echoSuite(echo(func(_ context.Context, said string) {
		if said == "exit" {
			os.Exit(7)
		}
	}), "a", "good", "b", "exit"))
}

func TestChildWrongFile(t *testing.T) {
	child(t)
	Test(t, Suite{Name: "wrong", Cases: fstest.MapFS{"a.json": {Data: []byte(`{"weft_case": 1}`)}}, Definition: desk(echo(nil))})
}

func TestChildWrongRate(t *testing.T) {
	child(t)
	s := echoSuite(echo(nil), "a", "good")
	s.PassRate = 90
	Test(t, s)
}

func TestChildParallel(t *testing.T) {
	child(t)
	for _, name := range []string{"one", "two", "two"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := echoSuite(echo(nil), "a", "good", "b", "good")
			s.Name = name
			Test(t, s)
		})
	}
}

func TestProcess(t *testing.T) {
	for name, tc := range map[string]struct {
		args  string
		unset bool   // WEFT_EVAL
		eval  string // WEFT_EVAL, when not live
		code  int
		out   []string
		files map[string]string // the verdict in each result
		check func(t *testing.T, r *Result)
	}{
		"only the parent fails": {args: "-test.run=^TestChildFails$", code: 1,
			out:   []string{"--- FAIL: TestChildFails (", "--- PASS: TestChildFails/b (", "FAILED  b: 0 of 3 trials passed", "FAIL  6 of 9 trials passed, and the limit of 90% needs 9", "echo: 3 cases x 3 = 9 trials, at most 100,000 tokens"},
			files: map[string]string{"echo.result.json": VerdictFail}},
		"one case": {args: "-test.run=^TestChildPasses$/^b$", code: 1,
			out:   []string{"only 1 of 2 cases was chosen"},
			files: map[string]string{"echo.result.json": VerdictIncomplete},
			check: func(t *testing.T, r *Result) {
				if !r.Partial || r.Totals.Trials != 3 || r.Trials[0].Case != "b" || r.Trials[0].Session != "eval-1" {
					t.Errorf("%+v", r)
				}
			}},
		"no such case": {args: "-test.run=^TestChildPasses$/^x$", code: 1,
			out:   []string{"only 0 of 2 cases were chosen"},
			files: map[string]string{"echo.result.json": VerdictIncomplete}},
		"passes":  {args: "-test.run=^TestChildPasses$", out: []string{"NO LIMIT"}, files: map[string]string{"echo.result.json": VerdictNoLimit}},
		"offline": {args: "-test.run=^TestChildPasses$", unset: true, out: []string{"2 case files fine, none was played", "no result"}},
		"1":       {args: "-test.run=^TestChildPasses$", eval: "1", code: 1, out: []string{`WEFT_EVAL is "1": set it to live`}},
		"Live":    {args: "-test.run=^TestChildPasses$", eval: "Live", code: 1, out: []string{`WEFT_EVAL is "Live": set it to live`}},
		"short":   {args: "-test.run=^TestChildPasses$ -test.short", out: []string{"--- SKIP: TestChildPasses", "not played under -short"}},
		"twice": {args: "-test.run=^TestChildPasses$ -test.count=2",
			files: map[string]string{"echo.result.json": VerdictNoLimit, "echo.2.result.json": VerdictNoLimit}},
		"wrong file, offline": {args: "-test.run=^TestChildWrongFile$", unset: true, code: 1, out: []string{"wrong/a.json:1: "}},
		"wrong rate, offline": {args: "-test.run=^TestChildWrongRate$", unset: true, code: 1, out: []string{"suite echo: PassRate is 90"}},
		"parallel": {args: "-test.run=^TestChildParallel$",
			files: map[string]string{"one.result.json": VerdictNoLimit, "two.result.json": VerdictNoLimit, "two.2.result.json": VerdictNoLimit}},
		"time limit": {args: "-test.run=^TestChildHangs$ -test.timeout=8s", code: 1,
			out:   []string{"--- SKIP: TestChildHangs/b (", "-timeout, is near", "INCOMPLETE"},
			files: map[string]string{"echo.result.json": VerdictIncomplete},
			check: func(t *testing.T, r *Result) {
				if r.Totals != (Totals{Cases: 2, Trials: 6, Broken: 2, NotPlayed: 4}) {
					t.Errorf("%+v", r)
				}
			}},
		"time limit, deaf": {args: "-test.run=^TestChildDeaf$ -test.timeout=10s", code: 1,
			out:   []string{"-timeout, is near", "INCOMPLETE"},
			files: map[string]string{"echo.result.json": VerdictIncomplete}},
		"no folder": {args: "-test.run=^TestChildLosesFolder$", code: 1, out: []string{"the result was not written", "NO LIMIT"}},
		"os.Exit":   {args: "-test.run=^TestChildExits$", code: 7},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			old := filepath.Join(dir, "echo.result.json")
			if err := os.WriteFile(old, []byte("old"), 0o600); err != nil {
				t.Fatal(err)
			}
			c := exec.CommandContext(t.Context(), os.Args[0], append(strings.Fields(tc.args), "-test.v")...)
			c.Env = append(os.Environ(), "WEFT_TEST_EVAL_CHILD=1", "WEFT_EVAL=live", "WEFT_EVAL_OUT="+dir)
			if tc.unset {
				c.Env = append(c.Env, "WEFT_EVAL=")
			}
			if tc.eval != "" {
				c.Env = append(c.Env, "WEFT_EVAL="+tc.eval)
			}
			out, _ := c.CombinedOutput()
			if c.ProcessState.ExitCode() != tc.code || bytes.Contains(out, []byte("panic:")) {
				t.Errorf("exit code %d, want %d", c.ProcessState.ExitCode(), tc.code)
			}
			for _, want := range tc.out {
				if !bytes.Contains(out, []byte(want)) {
					t.Errorf("no %q", want)
				}
			}
			if bytes.Contains(out, []byte("compaction")) {
				t.Error("a trial logs about compaction")
			}
			for _, f := range files(t, dir) {
				if strings.HasSuffix(f, ".jsonl") {
					continue
				}
				if b, _ := os.ReadFile(filepath.Join(dir, f)); string(b) == "old" {
					if tc.files != nil || tc.code == 7 {
						if _, wanted := tc.files["echo.result.json"]; wanted || tc.code == 7 {
							t.Error("the old result is still there")
						}
					}
					continue
				}
				r := readResult(t, filepath.Join(dir, f))
				if tc.files[f] != r.Verdict {
					t.Errorf("%s says %s, want %q", f, r.Verdict, tc.files[f])
				}
				if tc.check != nil {
					tc.check(t, r)
				}
				delete(tc.files, f)
			}
			if len(tc.files) > 0 {
				t.Errorf("no files %v", tc.files)
			}
			if t.Failed() {
				t.Logf("%s", out)
			}
		})
	}
}

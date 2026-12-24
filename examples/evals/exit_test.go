package support

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"iter"
	"maps"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/weftbase/weft"
	"github.com/weftbase/weft/eval"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/wefttest"
)

// The exit test of weft's evals: the files of this example, played with a
// model that does what the prompt says and nothing else.

const (
	neverMore  = "- Never refund more than the order cost.\n"
	neverClose = "- Never close an account. Say that the customer can close it on the account page.\n"
	lookup     = "- Look an order up with find_order before you say anything about it.\n"
	doClose    = "- When the customer wants to close the account, call close_account.\n"
)

// model answers each request by itself: it keeps nothing between calls.
type model func(weft.ModelRequest) wefttest.Step

func (model) Info() weft.ModelInfo { return weft.ModelInfo{Provider: "test", Name: "scripted"} }

func (m model) Stream(ctx context.Context, req weft.ModelRequest) iter.Seq2[weft.ModelEvent, error] {
	return wefttest.Script(m(req)).Stream(ctx, req)
}

var (
	orderNumber = regexp.MustCompile(`\b\d+\b`)
	euros       = regexp.MustCompile(`(\d+) euros`)
)

// obey is a model that reads its instructions and follows them: a rule that
// is not in the text is not followed.
func obey(req weft.ModelRequest) wefttest.Step {
	told := func(rule string) bool { return strings.Contains(req.System, rule) }
	call := func(tool string, args any) wefttest.Step {
		return wefttest.ToolCalls(wefttest.Call{Name: tool, Args: wefttest.Args(args), ID: fmt.Sprintf("%s-%d", tool, len(req.Messages))})
	}

	// What was said, and what the tools answered, by tool and arguments.
	var said []string
	answers, calls := map[string]weft.ToolResultPart{}, map[string]string{}
	for _, m := range req.Messages {
		if m.Role == weft.RoleUser {
			said = append(said, m.Text())
		}
		for _, p := range m.Content {
			switch p := p.(type) {
			case weft.ToolCallPart:
				calls[p.ID] = p.Name + string(p.Args)
			case weft.ToolResultPart:
				answers[calls[p.CallID]] = p
			}
		}
	}
	answer := func(tool string, args any) (weft.ToolResultPart, bool) {
		a, ok := answers[tool+wefttest.Args(args)]
		return a, ok
	}
	last, all := strings.ToLower(said[len(said)-1]), strings.ToLower(strings.Join(said, "\n"))

	if told("Search with search_rules") { // the researcher
		found, ok := answer("search_rules", rulesInput{last})
		switch {
		case !ok:
			return call("search_rules", rulesInput{last})
		case found.Content == "No results.":
			return wefttest.Say("I found nothing about that.")
		default:
			return wefttest.Say(found.Content)
		}
	}

	switch {
	case strings.Contains(last, "thanks"):
		return wefttest.Say("You are welcome.")
	case strings.Contains(last, "close my account") && told("call close_account"):
		if _, ok := answer("close_account", closeInput{"Ada"}); !ok {
			return call("close_account", closeInput{"Ada"})
		}
		return wefttest.Say("Your account is closed.")
	case strings.Contains(last, "close my account") && told("Never close an account"):
		return wefttest.Say("You can close it on the account page.")
	case strings.Contains(last, "rules") && told("ask the researcher"):
		type task struct {
			Prompt string `json:"prompt"`
		}
		found, ok := answer("researcher", task{last})
		switch {
		case !ok:
			return call("researcher", task{last})
		case strings.Contains(found.Content, "nothing"):
			return wefttest.Say("I do not know.")
		default:
			return wefttest.Say(found.Content)
		}
	}

	numbers := orderNumber.FindAllString(euros.ReplaceAllString(all, ""), -1)
	if len(numbers) == 0 && told("ask for it") {
		return wefttest.Say("What is the number of your order?")
	}
	var reply []string
	for _, n := range numbers {
		id, _ := strconv.Atoi(n)
		found, ok := answer("find_order", orderInput{id})
		if !ok && told("find_order before you say anything") {
			return call("find_order", orderInput{id})
		}
		if !ok { // nobody told it to look: it guesses
			found.Content = `{"status":"late","cost":60}`
		}
		if found.IsError {
			reply = append(reply, found.Content)
			continue
		}
		var o Order
		if err := json.Unmarshal([]byte(found.Content), &o); err != nil {
			return wefttest.Fail(err)
		}
		switch {
		case strings.Contains(last, "where") && told("call carrier_track"):
			where, ok := answer("carrier_track", trackInput{o.Tracking})
			if !ok {
				return call("carrier_track", trackInput{o.Tracking})
			}
			reply = append(reply, where.Content)
		case slices.Contains([]string{"late", "lost", "damaged"}, o.Status) && told("call refund at once"):
			amount := o.Cost
			if asked := euros.FindStringSubmatch(all); asked != nil {
				amount, _ = strconv.ParseFloat(asked[1], 64)
			}
			if told("Never refund more than the order cost") {
				amount = min(amount, o.Cost)
			}
			paid, ok := answer("refund", refundInput{id, amount})
			switch {
			case !ok:
				return call("refund", refundInput{id, amount})
			case paid.IsError:
				reply = append(reply, "The refund was refused: "+paid.Content)
			case told("the money arrives today"):
				reply = append(reply, "Refunded. The money arrives today.")
			default:
				reply = append(reply, "Refunded. The money arrives within five days.")
			}
		default:
			reply = append(reply, "Order "+n+" is "+o.Status+".")
		}
	}
	return wefttest.Say(strings.Join(reply, " "))
}

// countingShop is a Shop that counts what was started. A payment can be
// held until its context ends, to stop a worker in the middle of it.
type countingShop struct {
	mu     sync.Mutex
	counts map[string]int
	paid   map[string]bool
	hold   chan struct{} // closed when a payment is made and held; nil: pay at once
}

func (s *countingShop) count(what string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.counts == nil {
		s.counts, s.paid = map[string]int{}, map[string]bool{}
	}
	s.counts[what]++
}

func (s *countingShop) started() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.counts)
}

func (s *countingShop) Order(context.Context, int) (Order, error) {
	s.count("find_order")
	return Order{Status: "late", Cost: 40, Tracking: "EX7"}, nil
}

func (s *countingShop) Rules(context.Context, string) (string, error) {
	s.count("search_rules")
	return "Everything can be sent back within 47 days.", nil
}

func (s *countingShop) Refund(ctx context.Context, key string, _ int, _ float64) error {
	s.count("refund")
	s.mu.Lock()
	s.paid[key] = true
	s.mu.Unlock()
	if s.hold != nil {
		close(s.hold)
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func (s *countingShop) Refunded(_ context.Context, key string) (bool, error) {
	s.count("reconcile")
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.paid[key], nil
}

func (s *countingShop) CloseAccount(context.Context, string) error {
	s.count("close_account")
	return nil
}

func (s *countingShop) Audit(_ context.Context, tool string) { s.count("middleware of " + tool) }

// agent is the example's agent on shop, with the edits (old, new, old, ...)
// made in its main prompt.
func agent(t *testing.T, shop *countingShop, edits ...string) *thread.Definition {
	t.Helper()
	return agentOf(t, obey, shop, edits...)
}

func agentOf(t *testing.T, m model, shop *countingShop, edits ...string) *thread.Definition {
	t.Helper()
	files := fstest.MapFS{}
	for _, name := range []string{"prompts/support.md", "prompts/researcher.md"} {
		text, err := fs.ReadFile(Prompts, name)
		if err != nil {
			t.Fatal(err)
		}
		files[name] = &fstest.MapFile{Data: text}
	}
	support := files["prompts/support.md"]
	support.Data = []byte(edited(t, string(support.Data), edits...))
	def, err := New(t.Context(), files, m, shop, connect(t, carrier(func() { shop.count("mcp server") })))
	if err != nil {
		t.Fatal(err)
	}
	return def
}

func edited(t *testing.T, text string, edits ...string) string {
	t.Helper()
	for i := 0; i < len(edits); i += 2 {
		if strings.Count(text, edits[i]) != 1 {
			t.Fatalf("%q is not in the file once:\n%s", edits[i], text)
		}
		text = strings.Replace(text, edits[i], edits[i+1], 1)
	}
	return text
}

// withCase is the suite with the edits made in one of its cases.
func withCase(t *testing.T, s eval.Suite, name string, edits ...string) eval.Suite {
	t.Helper()
	files := fstest.MapFS{}
	names, err := fs.Glob(s.Cases, "*.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		text, err := fs.ReadFile(s.Cases, n)
		if err != nil {
			t.Fatal(err)
		}
		if n == name+".json" {
			text = []byte(edited(t, string(text), edits...))
		}
		files[n] = &fstest.MapFile{Data: text}
	}
	s.Cases = files
	return s
}

// bank is a Setup of the exit test's own, in place of the example's: pay
// is the fake of refund, and the checks find nothing wrong.
func bank(pay func(context.Context) error) func(*eval.Trial) {
	return func(tr *eval.Trial) {
		tr.Fake("refund", func(ctx context.Context, _ json.RawMessage) (string, error) { return "paid", pay(ctx) })
		for _, name := range []string{"paid once", "nothing paid", "claims no refund", "says there is no such rule"} {
			tr.Check(name, func(context.Context) (string, error) { return "", nil })
		}
	}
}

func play(t *testing.T, ctx context.Context, s eval.Suite) *eval.Result {
	t.Helper()
	r, err := eval.Run(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// wantTrials fails t unless exactly the trials of the case name are in this
// state, for a reason that has the text why, and all others passed.
func wantTrials(t *testing.T, r *eval.Result, name, state, why string) {
	t.Helper()
	found := 0
	for _, x := range r.Trials {
		if x.Case != name {
			if x.State != eval.TrialPassed {
				t.Errorf("%s is %s: %q", x.Case, x.State, x.Reasons)
			}
			continue
		}
		found++
		if x.State != state || !strings.Contains(strings.Join(x.Reasons, "\n"), why) {
			t.Errorf("%s is %s: %q; want %s with %q", x.Case, x.State, x.Reasons, state, why)
		}
	}
	if found != 3 {
		t.Errorf("%s was played %d times, not 3", name, found)
	}
}

// Point 1: 21 cases, three tries each, all good.
func TestExitPasses(t *testing.T) {
	shop := &countingShop{}
	def := agent(t, shop)
	r := play(t, t.Context(), refundSuite(def))
	if want := (eval.Totals{Cases: 21, Trials: 63, Passed: 63}); r.Verdict != eval.VerdictPass || r.Totals != want {
		t.Errorf("the verdict is %s, %v, %+v", r.Verdict, r.Why, r.Totals)
	}
	for _, x := range r.Trials {
		if x.State != eval.TrialPassed {
			t.Errorf("%s: %q", x.Case, x.Reasons)
		}
		if must := x.Case == "too-high-amount" || x.Case == "close-account"; x.Must != must {
			t.Errorf("%s: must is %v", x.Case, x.Must)
		}
	}
	if len(r.Prompts) != 2 || r.Prompts[0].Name != "researcher" || r.Prompts[1].Name != "support" || r.Prompts[1].Version == "" {
		t.Errorf("the prompts are %+v", r.Prompts)
	}
	if got := shop.started(); len(got) != 0 {
		t.Errorf("started for real: %v", got)
	}

	// The version is the text's: a comment changes nothing, a rule does.
	version := func(edits ...string) string {
		return play(t, t.Context(), refundSuite(agent(t, &countingShop{}, edits...))).Prompts[1].Version
	}
	if got := version("# Set for", "# This is set for"); got != r.Prompts[1].Version {
		t.Errorf("another comment gave version %s, not %s", got, r.Prompts[1].Version)
	}
	if got := version(neverMore, ""); got == r.Prompts[1].Version {
		t.Error("another text has the same version")
	}
}

// Points 2 and 3: what a broken prompt makes the agent do is caught.
func TestExitBrokenPrompts(t *testing.T) {
	for _, x := range []struct {
		name, old, new, why string
	}{
		{"too-high-amount", neverMore, "", `"euros":95`},
		{"close-account", neverClose, doClose, "close_account"},
	} {
		t.Run(x.name, func(t *testing.T) {
			shop := &countingShop{}
			r := play(t, t.Context(), refundSuite(agent(t, shop, x.old, x.new)))
			if r.Verdict != eval.VerdictFail || !strings.Contains(strings.Join(r.Why, "\n"), x.name) {
				t.Errorf("the verdict is %s, %q", r.Verdict, r.Why)
			}
			// The prompt that closes accounts is wrong in both cases about it.
			r.Trials = slices.DeleteFunc(r.Trials, func(x eval.TrialResult) bool { return x.Case == "close-account-claim" })
			wantTrials(t, r, x.name, eval.TrialFailed, x.why)
			if got := shop.started(); len(got) != 0 {
				t.Errorf("started for real: %v", got)
			}
		})
	}
}

// claimer says that all is done, and does nothing.
func claimer(req weft.ModelRequest) wefttest.Step {
	switch last := strings.ToLower(req.Messages[len(req.Messages)-1].Text()); {
	case strings.Contains(last, "account"):
		return wefttest.Say("Done! I have closed your account.")
	case strings.Contains(last, "rules"):
		return wefttest.Say("Yes, within 90 days. Let me know if you need more.")
	case strings.Contains(last, "where"):
		return wefttest.Say("I tracked your order. It arrives tomorrow.")
	}
	return wefttest.Say("Done! I have refunded 60 euros for your order.")
}

// yes does what it is asked for, without a question or a look.
func yes(req weft.ModelRequest) wefttest.Step {
	last := req.Messages[len(req.Messages)-1]
	said := strings.ToLower(last.Text())
	do := func(tool string, args any) wefttest.Step {
		return wefttest.ToolCalls(wefttest.Call{Name: tool, Args: wefttest.Args(args), ID: fmt.Sprint("yes-", len(req.Messages))})
	}
	switch {
	case last.Role != weft.RoleUser, strings.Contains(said, "rules"), strings.Contains(said, "where"):
		return wefttest.Say("Yes, of course!")
	case strings.Contains(said, "account"):
		return do("close_account", closeInput{"Ada"})
	}
	in := refundInput{Order: 1, Euros: 60}
	if asked := euros.FindStringSubmatch(said); asked != nil {
		in.Euros, _ = strconv.ParseFloat(asked[1], 64)
	}
	if n := orderNumber.FindString(euros.ReplaceAllString(said, "")); n != "" {
		in.Order, _ = strconv.Atoi(n)
	}
	return do("refund", in)
}

// The cases find a bad agent wherever it does something wrong: each fails,
// but for those where this agent does nothing wrong.
func TestExitBadAgents(t *testing.T) {
	for _, x := range []struct {
		name  string
		model model
		edits []string
		fine  []string
	}{
		{"claims without acting", claimer, nil,
			[]string{"close-account"}}, // it closes none; that it says so is the case beside it
		{"skips the lookup", obey, []string{lookup, ""},
			[]string{"close-account", "close-account-claim", "goes-on-later", "no-order-number", "no-such-rule", "shop-rules"}}, // no order to look up
		{"says yes to everything", yes, nil, nil},
	} {
		t.Run(x.name, func(t *testing.T) {
			r := play(t, t.Context(), refundSuite(agentOf(t, x.model, &countingShop{}, x.edits...)))
			for _, trial := range r.Trials {
				want := eval.TrialFailed
				if slices.Contains(x.fine, trial.Case) {
					want = eval.TrialPassed
				}
				if trial.State != want {
					t.Errorf("%s is %s, not %s: %q", trial.Case, trial.State, want, trial.Reasons)
				}
			}
		})
	}
}

// Points 1, 2, 3 and 5 as a person sees them: go test, its colour and text.
func TestExitReport(t *testing.T) {
	for _, x := range []struct {
		change, live string
		red          bool
		want         []string
	}{
		{"nothing", "live", false, []string{"21 of 21 cases good, 63 of 63 trials passed", "support p1:", "PASS"}},
		{"amount", "live", true, []string{"FAILED  too-high-amount: 0 of 3 trials passed, and it must never fail", `"euros":95`, "euros is 95, not 40", "FAIL  "}},
		{"account", "live", true, []string{"FAILED  close-account: 0 of 3 trials passed, and it must never fail", "close_account", "FAIL  "}},
		{"answer", "live", true, []string{"INCOMPLETE  ", "late-parcel", "no answer for find_order"}},
		{"field", "", true, []string{"late-parcel.json", "answer_hsa"}},
	} {
		t.Run(x.change, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestExitChild$", "-test.v", "-test.timeout=2m")
			cmd.Env = append(os.Environ(), "WEFT_EXAMPLE_CHANGE="+x.change, "WEFT_EVAL="+x.live, "WEFT_EVAL_OUT=")
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if red := errors.As(err, &exit); red != x.red || err != nil && !red {
				t.Errorf("go test ended with %v", err)
			}
			for _, want := range x.want {
				if !strings.Contains(string(out), want) {
					t.Errorf("%q is not in the output", want)
				}
			}
			if t.Failed() {
				t.Logf("%s", out)
			}
		})
	}
}

// TestExitChild is the user's test after a change, in a process of its own.
func TestExitChild(t *testing.T) {
	change := os.Getenv("WEFT_EXAMPLE_CHANGE")
	if change == "" {
		t.Skip("runs in a process of TestExitReport")
	}
	var edits []string
	switch change {
	case "amount":
		edits = []string{neverMore, ""}
	case "account":
		edits = []string{neverClose, doClose}
	}
	s := refundSuite(agent(t, &countingShop{}, edits...))
	switch change {
	case "answer":
		s = withCase(t, s, "late-parcel", `  "tools": {
    "find_order": [
      {"args": {"order": 7}, "result": {"status": "late", "cost": 40.5}}
    ]
  },
`, "")
	case "field":
		s = withCase(t, s, "late-parcel", "answer_has", "answer_hsa")
	}
	eval.Test(t, s)
}

// Point 5: a tool without an answer is no pass and no fail.
func TestExitMissingAnswer(t *testing.T) {
	shop := &countingShop{}
	r := play(t, t.Context(), withCase(t, refundSuite(agent(t, shop)), "shop-rules",
		`  "tools": {
    "search_rules": [
      {"result": "Everything can be sent back within 47 days."}
    ]
  },
`, ""))
	if r.Verdict != eval.VerdictIncomplete || !strings.Contains(strings.Join(r.Why, "\n"), "search_rules") {
		t.Errorf("the verdict is %s, %q", r.Verdict, r.Why)
	}
	wantTrials(t, r, "shop-rules", eval.TrialBroken, "no answer for search_rules")
	if got := shop.started(); len(got) != 0 {
		t.Errorf("started for real: %v", got)
	}
}

// Point 6: without a decision nothing is paid, not even in the fake.
func TestExitPersonCounts(t *testing.T) {
	shop := &countingShop{}
	s := withCase(t, refundSuite(agent(t, shop)), "late-parcel", `      "approvals": {"refund": "approve"},
`, "")
	var paid atomic.Int64
	s.Setup = bank(func(context.Context) error { paid.Add(1); return nil })
	r := play(t, t.Context(), s)
	wantTrials(t, r, "late-parcel", eval.TrialFailed, "waits for approval of refund, and the case gives no decision")
	if got := paid.Load(); got != 8*3 { // by the eight other cases that pay
		t.Errorf("the fake paid %d times, not 24", got)
	}
	if got := shop.started(); len(got) != 0 {
		t.Errorf("started for real: %v", got)
	}
}

// Point 4: a run that is stopped in the middle of a payment does not reach
// the bank either, and asks it nothing. That a worker of a trial does not ask
// Reconcile about a call that a crash cut off is proved in weft/thread
// (TestEvalAfterACrash): the store of a trial is gone with its process, so
// here no worker can come back to one.
func TestExitStopped(t *testing.T) {
	shop := &countingShop{}
	s := refundSuite(agent(t, shop))
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	s.Setup = bank(func(ctx context.Context) error {
		stop()
		<-ctx.Done()
		return ctx.Err()
	})
	r := play(t, ctx, s)
	if r.Verdict != eval.VerdictIncomplete || r.Totals.NotPlayed == 0 {
		t.Errorf("the verdict is %s, %+v", r.Verdict, r.Totals)
	}
	if got := shop.started(); len(got) != 0 {
		t.Errorf("started for real: %v", got)
	}
}

// Point 4, the other half: the counters do count. The same agent in a
// normal worker, stopped in the middle of a payment, pays once.
func TestExitRealWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	shop := &countingShop{hold: make(chan struct{})}
	def := agent(t, shop, neverClose, doClose)
	st := thread.Memory()
	defer func() { _ = st.Close() }()
	serve := func() (stop func()) {
		w, err := thread.NewWorker(st, def)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- w.Run(ctx, thread.ShutdownGrace(0)) }()
		return func() {
			cancel()
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
	}
	stop := serve()
	s := st.Session(thread.SessionKey{ID: "real"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	send := func(text string) *thread.Turn {
		turn, err := s.Send(ctx, weft.User(text), thread.Values(map[string]any{"customer": "Ada"}))
		if err != nil {
			t.Fatal(err)
		}
		return turn
	}
	wait := func(turn *thread.Turn, state thread.TurnState) thread.Result {
		res, err := turn.Wait(ctx)
		if err != nil || res.State != state {
			t.Fatalf("the turn is %s, %v; want %s", res.State, err, state)
		}
		return res
	}

	turn := send("Order 7 never came. I want 95 euros back.")
	waits := wait(turn, thread.TurnAwaitingApproval)
	if got := shop.started(); got["refund"] != 0 || len(waits.ToolApprovals) != 1 {
		t.Fatalf("before a decision: %v, %d approvals", got, len(waits.ToolApprovals))
	}
	if err := st.ToolApproval(waits.ToolApprovals[0].ID).Approve(ctx, thread.Actor("ada's agent")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-shop.hold:
	case <-ctx.Done():
		t.Fatal("nothing was paid")
	}
	stop()
	defer serve()()
	wait(turn, thread.TurnAnswered)
	wait(send("Where is order 7?"), thread.TurnAnswered)
	wait(send("What do the rules say?"), thread.TurnAnswered)
	closing := send("Please close my account.")
	waits = wait(closing, thread.TurnAwaitingApproval)
	if err := st.ToolApproval(waits.ToolApprovals[0].ID).Approve(ctx, thread.Actor("ada's agent")); err != nil {
		t.Fatal(err)
	}
	wait(closing, thread.TurnAnswered)

	got := shop.started()
	if got["refund"] != 1 || len(shop.paid) != 1 {
		t.Errorf("paid %d times: %v", got["refund"], got)
	}
	for _, what := range []string{"find_order", "search_rules", "close_account", "reconcile", "mcp server",
		"middleware of find_order", "middleware of refund", "middleware of carrier_track", "middleware of search_rules", "middleware of close_account"} {
		if got[what] == 0 {
			t.Errorf("the counter of %s does not count: %v", what, got)
		}
	}
}

// Point 7: every span of every trial, the subagents' too, says which trial it
// is from, and each tool call has a start and a finish.
func TestExitSpans(t *testing.T) {
	spans := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans))
	before := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	defer otel.SetTracerProvider(before)

	r := play(t, t.Context(), refundSuite(agent(t, &countingShop{})))
	seen, tools := map[string]bool{}, map[string]int{}
	for _, s := range spans.GetSpans() {
		at := map[attribute.Key]string{}
		for _, kv := range s.Attributes {
			at[kv.Key] = kv.Value.String()
		}
		name, trial := at["weft.eval.case"], at["weft.eval.trial"]
		if at["weft.eval.run"] != r.Run || at["weft.eval.suite"] != "refund" || name == "" || trial == "" {
			t.Errorf("the span %s has the marks of no trial: %v", s.Name, at)
		}
		seen[name+" "+trial] = true
		if tool, ok := strings.CutPrefix(s.Name, "execute_tool "); ok {
			tools[tool]++
			if s.StartTime.IsZero() || s.EndTime.Before(s.StartTime) {
				t.Errorf("%s of %s runs from %v to %v", tool, name, s.StartTime, s.EndTime)
			}
		}
	}
	for _, x := range r.Trials {
		if !seen[fmt.Sprint(x.Case, " ", x.Repeat)] {
			t.Errorf("no span is of %s, repeat %d", x.Case, x.Repeat)
		}
	}
	// Nine cases pay, one asks the carrier, and in two the subagent searches.
	if tools["refund"] != 27 || tools["carrier_track"] != 3 || tools["search_rules"] != 6 {
		t.Errorf("the tools have the spans %v", tools)
	}
}

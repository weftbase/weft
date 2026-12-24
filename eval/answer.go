package eval

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/weftbase/weft/internal/evalhook"
	"github.com/weftbase/weft/thread"
)

// playedCall is a call that was answered. A subagent's own calls are among
// them, and so is the call that starts a subagent, answered once the subagent
// started.
type playedCall struct {
	session  thread.SessionKey // the session that made the call
	subagent bool              // that session is a subagent's, or a delegated one
	turn     string            // that session's turn
	callID   string
	attempt  uint32 // 1; another one breaks the trial
	tool     string
	args     json.RawMessage
	answer   string // a subagent's: its answer so far, "" while it works
	failed   bool   // answer is an error
	starts   bool   // it started a subagent
}

// answer is the trial's evalhook.Answer: a forbidden tool ends the trial,
// then so does a call the checks have no room for, then the case file
// answers, then a Go fake; a call nobody answers ends the trial. A
// forbidden subagent does not start.
//
// The calls of one step are asked at the same time and answered in the
// order the model wrote them, so that "once" answers and a fake's counter
// come out the same in every play.
//
// ctx ends when the trial does, and when its worker lost the session: then
// the call comes again, or its result is not the trial's (lost).
func (p *played) answer(ctx context.Context, c evalhook.Call) (string, error) {
	n := p.at()
	if p.forbids(n, c.Tool) {
		return "", p.fail(n, forbiddenCall(c.Tool, c.Args))
	}
	if c.Starts {
		return "", nil // read counts it
	}
	if c.Attempt > 1 {
		return "", p.broke(true, "%s was asked for a second time: the trial lost its worker for a while", c.Tool)
	}
	p.ask(c, "")
	if err := p.earlier(ctx, c); err != nil {
		return "", p.broke(true, "the session cannot be read: %v", err)
	}
	args, err := decodeArgs(c.Args)
	if err != nil {
		return "", p.broke(false, "the arguments of %s cannot be read: %v", c.Tool, err)
	}
	if reason := p.count(c.Tool, args); reason != "" {
		return "", p.fail(n, reason)
	}

	a, used := p.saved(c.Tool, args)
	out, failed := "", false
	switch fake := p.fakeOf(c.Tool); {
	case a != nil:
		if out, failed = a.failure, a.failure != ""; !failed {
			out = resultText(a.result)
		}
	case used:
		return "", p.fail(n, fmt.Sprintf("%s was called again with %s, and the answers for that are used up", c.Tool, shown(c.Args)))
	case fake != nil:
		if out, err = p.runFake(ctx, c, fake); err != nil {
			return "", err
		}
	default:
		return "", p.broke(false, "no answer for %s %s", c.Tool, shown(c.Args))
	}
	p.note(playedCall{session: c.Session, subagent: c.Subagent, turn: c.Turn, callID: c.CallID, attempt: c.Attempt,
		tool: c.Tool, args: bytes.Clone(c.Args), answer: out, failed: failed})
	if failed {
		p.ask(c, "error")
		return "", errors.New(out)
	}
	p.ask(c, "ok")
	return out, nil
}

// runFake asks a fake, once no other one runs. The tool's time counts from
// then.
func (p *played) runFake(ctx context.Context, c evalhook.Call, fake func(context.Context, json.RawMessage) (string, error)) (string, error) {
	select {
	case p.one <- struct{}{}:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	in, cancel := context.WithTimeout(ctx, c.Timeout)
	defer cancel()
	var out string // read only once the fake returned: one left behind may still write it
	why, returned := contain(in, func() (err error) {
		defer func() { <-p.one }()
		out, err = fake(in, bytes.Clone(c.Args))
		return err
	})
	switch {
	case ctx.Err() != nil:
		return "", ctx.Err()
	case !returned, in.Err() != nil:
		return "", p.broke(false, "the fake of %s did not return within %v, the time the tool has", c.Tool, c.Timeout)
	case why != "":
		return "", p.broke(false, "the fake of %s %s", c.Tool, why)
	}
	return out, nil
}

// askedCall is a call the trial was asked about, and the status its result
// must have in the records (thread.Entry.Status): "" until it is answered.
type askedCall struct{ tool, status string }

type callStep struct {
	session thread.SessionKey
	id      string
}

func (p *played) ask(c evalhook.Call, status string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.asked[callStep{c.Session, c.Step}] = askedCall{c.Tool, status}
}

// lost names the tool of a call whose result in the records is not the
// trial's answer, "" when all is well. A call the trial was never asked
// about is well when weft refused it: its status then is "denied", or
// "error" for bad arguments and an unknown tool.
func (p *played) lost(k thread.SessionKey, result thread.Entry) (tool string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	c, asked := p.asked[callStep{k, result.Step}]
	switch {
	case asked && c.status != result.Status:
		return c.tool
	case !asked && (result.Status == "unknown" || result.Status == "canceled"):
		return "a call"
	}
	return ""
}

// earlier waits until every call of the session before c has its result in
// the records.
func (p *played) earlier(ctx context.Context, c evalhook.Call) error {
	open, found := map[string]bool{}, false
	for e, err := range p.st.Session(c.Session).Watch(ctx) {
		if err != nil {
			return err
		}
		if e.Kind != thread.KindTool {
			continue
		}
		switch e.Phase {
		case thread.PhaseIntent:
			if e.Step == c.Step {
				found = true
			} else if !found {
				open[e.Step] = true
			}
		case thread.PhaseResult:
			delete(open, e.Step)
		}
		if found && len(open) == 0 {
			break
		}
	}
	return nil
}

// saved is the case file's answer to a call: the first that matches and is
// not used up. used says that there is none, but one used up would match.
func (p *played) saved(tool string, args any) (a *answer, used bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	answers := p.c.tools[tool]
	for i := range answers {
		a := &answers[i]
		switch {
		case a.args != nil && !matches(a.args, args):
		case p.spent[a]:
			used = true
		default:
			p.spent[a] = a.once
			return a, false
		}
	}
	return nil, used
}

func (p *played) fakeOf(tool string) func(context.Context, json.RawMessage) (string, error) {
	for _, f := range p.trial.fakes {
		if f.name == tool {
			return f.fn
		}
	}
	return nil
}

// count adds a call to the tallies of the turn and of the case.
func (p *played) count(tool string, args any) (reason string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if reason = p.ofTurn.add(tool, args); reason == "" {
		reason = p.ofCase.add(tool, args)
	}
	return reason
}

// contain runs fn, which is the user's, in a goroutine of its own and
// waits for it until ctx ends. why says how fn failed, "" when it did not.
// One that does not return is left behind.
func contain(ctx context.Context, fn func() error) (why string, returned bool) {
	done := make(chan string, 1)
	go func() {
		why := "ended its goroutine (runtime.Goexit; t.Fatal does that)"
		defer func() {
			if v := recover(); v != nil {
				why = fmt.Sprintf("panicked: %v", v)
			}
			done <- why
		}()
		err := fn()
		if why = ""; err != nil {
			why = "returned an error: " + err.Error()
		}
	}()
	select {
	case why = <-done:
		return why, true
	case <-ctx.Done():
		return "", false
	}
}

func decodeArgs(b json.RawMessage) (v any, err error) {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	err = d.Decode(&v)
	return v, err
}

// resultText is a "result" as the model reads it.
func resultText(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return string(appendJSON(nil, v))
}

// shown is JSON for a reason, not too long.
func shown(b []byte) string {
	const most = 300
	if r := []rune(string(b)); len(r) > most {
		return string(r[:most]) + "…"
	}
	return string(b)
}

// matches is how format 1 compares "args" and "output": an object matches
// when each field of want is there and matches, a list when it is as long
// and its items are equal, a number by its value.
func matches(want, got any) bool { return match(want, got, false) }

// match compares; whole is set inside a list, where every field counts.
func match(want, got any, whole bool) bool {
	switch want := want.(type) {
	case map[string]any:
		got, ok := got.(map[string]any)
		if !ok || whole && len(got) != len(want) {
			return false
		}
		for k, w := range want {
			if g, ok := got[k]; !ok || !match(w, g, whole) {
				return false
			}
		}
		return true
	case []any:
		got, ok := got.([]any)
		return ok && slices.EqualFunc(want, got, func(w, g any) bool { return match(w, g, true) })
	case json.Number:
		got, ok := got.(json.Number)
		return ok && sameNumber(string(want), string(got))
	}
	return want == got // a text, true, false or null; got may be of another type
}

// sameNumber compares two JSON numbers by value, exactly and whatever
// their size.
func sameNumber(a, b string) bool {
	an, ad, ae, aok := number(a)
	bn, bd, be, bok := number(b)
	if !aok || !bok {
		return a == b
	}
	return ad == bd && (ad == "" || an == bn && ae == be)
}

// number is a JSON number as its sign, its digits without zeros at either
// end ("" for zero) and the exponent of the last digit; ok is false for an
// exponent out of any reason.
func number(s string) (negative bool, digits string, exp int64, ok bool) {
	s, negative = strings.CutPrefix(s, "-")
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		var err error
		if exp, err = strconv.ParseInt(s[i+1:], 10, 62); err != nil {
			return false, "", 0, strings.Trim(s[:i], "0.") == ""
		}
		s = s[:i]
	}
	whole, fraction, _ := strings.Cut(s, ".")
	digits = strings.TrimLeft(whole+fraction, "0")
	exp -= int64(len(fraction))
	n := len(digits)
	digits = strings.TrimRight(digits, "0")
	return negative, digits, exp + int64(n-len(digits)), true
}

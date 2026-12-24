package eval

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/thread"
)

// verify holds the turn just played against its checks, and after the last
// turn the whole trial against the case's. A check that does not hold ends
// the trial as failed, with every one of them as a reason, and so are the
// Go checks that did not work; those alone end it as broken.
func (p *played) verify(ctx context.Context) {
	n := p.at()
	reasons, err := p.forbidden(ctx, n)
	switch {
	case err != nil:
		_ = p.broke(ctx.Err() == nil, "the session cannot be read: %v", err)
		return
	case reasons != nil:
		_ = p.finish(TrialFailed, false, reasons)
		return
	}

	in := fmt.Sprintf("turn %d: ", n+1)
	c := p.c.turns[n].checks
	wrong := p.wrong(in, c, n, p.ofTurn)
	if c != nil && c.waitsFor != nil {
		for _, w := range wrongWaits(c.waitsFor, p.turns[n].waits) {
			wrong = append(wrong, in+w)
		}
	}
	found, broke := p.verifyGo(ctx, in, c)
	wrong = append(wrong, found...)
	if n+1 == len(p.c.turns) {
		in = "the whole case: "
		wrong = append(wrong, p.wrong(in, p.c.checks, 0, p.ofCase)...)
		found, more := p.verifyGo(ctx, in, p.c.checks)
		wrong, broke = append(wrong, found...), append(broke, more...)
	}
	switch {
	case wrong != nil:
		_ = p.finish(TrialFailed, false, append(wrong, broke...))
	case broke != nil:
		_ = p.finish(TrialBroken, false, broke)
	}
}

// forbidden are the calls of turn n to a tool that is never to be called,
// answered or not. It reads the records, which have the calls of a turn
// that was stopped too.
func (p *played) forbidden(ctx context.Context, n int) (reasons []string, err error) {
	if !slices.ContainsFunc([]*checks{p.c.turns[n].checks, p.c.checks}, func(c *checks) bool { return c != nil && c.neverCalls != nil }) {
		return nil, nil
	}
	before := map[seenTurn]bool{}
	for _, t := range p.turns[:n] {
		for _, r := range t.runs {
			if r.Run != nil { // else its model wrote nothing
				before[seenTurn{r.session, r.Run.ID}] = true
			}
		}
	}
	sessions, err := p.sessions(ctx)
	if err != nil {
		return nil, err
	}
	for _, s := range sessions {
		for e, err := range s.Entries(ctx) {
			if err != nil {
				return nil, err
			}
			if e.Kind != thread.KindTurn || e.Phase != thread.PhaseStart || before[seenTurn{s.Key(), e.Turn}] {
				continue
			}
			steps, err := modelSteps(ctx, s, e.Turn)
			if err != nil {
				return nil, err
			}
			for _, step := range steps {
				for _, c := range step.ToolCalls {
					if reason := fmt.Sprintf("turn %d: %s", n+1, forbiddenCall(c.Name, c.Args)); p.forbids(n, c.Name) && !slices.Contains(reasons, reason) {
						reasons = append(reasons, reason)
					}
				}
			}
		}
	}
	return reasons, nil
}

// sessions are the trial's session and those of its subagents.
func (p *played) sessions(ctx context.Context) ([]*thread.Session, error) {
	out := []*thread.Session{p.session}
	for c, err := range p.session.Children(ctx) {
		if err != nil {
			return nil, err
		}
		if c.Definition != "" { // else no such session: the subagent never started
			out = append(out, p.st.Session(c.Key))
		}
	}
	return out, nil
}

// forbids reports whether the checks of turn n, or the case's, say that
// tool is never to be called.
func (p *played) forbids(n int, tool string) bool {
	return slices.ContainsFunc([]*checks{p.c.turns[n].checks, p.c.checks}, func(c *checks) bool {
		return c != nil && slices.Contains(c.neverCalls, tool)
	})
}

func forbiddenCall(tool string, args json.RawMessage) string {
	return fmt.Sprintf("%s was called with %s, and is never to be called", tool, shown(args))
}

// stopped looks for a forbidden call in the last turn that was played, once
// the Worker is stopped: it makes the trial failed, whatever else ended it.
func (p *played) stopped(ctx context.Context) {
	n := p.at()
	if n < 0 {
		return
	}
	reasons, err := p.forbidden(ctx, n)
	if err != nil {
		_ = p.broke(true, "the session cannot be read: %v", err)
	}
	if reasons == nil {
		return
	}
	reasons = printable(reasons)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state == TrialFailed {
		for _, r := range p.reasons {
			if !slices.Contains(reasons, r) {
				reasons = append(reasons, r)
			}
		}
	}
	p.state, p.again, p.reasons = TrialFailed, false, reasons
}

// wrong says which of the checks c on answers and calls do not hold for the
// turns since from. in begins a reason that is not of one turn.
func (p *played) wrong(in string, c *checks, from int, t *tally) (wrong []string) {
	if c == nil {
		return nil
	}
	turns := p.turns[from:]
	add := func(format string, args ...any) { wrong = append(wrong, in+fmt.Sprintf(format, args...)) }

	var answers []string
	var output json.RawMessage // of the last answered run
	for _, t := range turns {
		for _, r := range t.runs {
			if r.subagent || r.State != thread.TurnAnswered {
				continue
			}
			if output = r.output; output != nil {
				answers = append(answers, textValues(output))
			} else {
				answers = append(answers, r.Run.Text())
			}
		}
	}
	for _, want := range c.answerHas {
		if slices.ContainsFunc(answers, func(a string) bool { return find(a, want) != "" }) {
			continue
		}
		are := "there is no answer"
		if len(answers) == 1 {
			are = "the answer is " + quoted(answers[0])
		} else if len(answers) > 1 {
			are = "the answers are"
			for i, a := range answers {
				are += strings.Repeat(",", min(i, 1)) + " " + quoted(a)
			}
		}
		add("no answer has %s; %s", quoted(want), are)
	}
	for _, lacks := range c.answerLacks {
		for i, t := range turns {
			if at := written(t, lacks); at != "" {
				wrong = append(wrong, fmt.Sprintf("turn %d: the agent wrote %s, and must not write %s", from+i+1, quoted(at), quoted(lacks)))
			}
		}
	}
	if c.output != nil {
		if output == nil {
			add("the agent submitted no output, wanted %s", shown(appendJSON(nil, c.output)))
		} else {
			got, _ := decodeArgs(output)
			if diffs := differences(c.output, got); diffs != nil {
				add("the output is %s: %s", shown(output), listed(diffs))
			}
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for i, e := range c.calls {
		if got := t.got(i); got < e.times || e.times == anyTimes && got == 0 {
			add("%s", missing(e, got, turns))
		}
	}
	return wrong
}

// stepsOf are the model steps of r; one canceled at its start has none.
func stepsOf(r playedRun) []core.StepRecord {
	if r.Run == nil {
		return nil
	}
	return r.Run.Steps
}

// written is the first text that the session's own model wrote in t and
// that holds what, with some of what is around it; "" when there is none.
func written(t playedTurn, what string) string {
	for _, r := range t.runs {
		if r.subagent {
			continue
		}
		for _, s := range stepsOf(r) {
			if at := find(s.Text, what); at != "" {
				return at
			}
			for _, c := range s.ToolCalls {
				// It is an output when it was submitted and not refused; a
				// later one may have replaced it.
				one := &core.RunResult{Steps: []core.StepRecord{{ToolCalls: []core.ToolCallPart{c}, Results: s.Results}}}
				output, _ := core.OutputOf[json.RawMessage](one)
				if at := find(textValues(output), what); at != "" {
					return at
				}
			}
		}
	}
	return ""
}

// missing says that the calls of entry e were got, too few, and which
// calls of the tool there were instead.
func missing(e call, got int, turns []playedTurn) string {
	what, wanted := e.tool, "at least once"
	if e.args != nil {
		what += " with " + shown(appendJSON(nil, e.args))
	}
	if e.times != anyTimes {
		wanted = times(e.times)
	}
	out := fmt.Sprintf("%s was called %s, wanted %s", what, times(got), wanted)

	asked, fit := 0, 0
	var near []string
	var args json.RawMessage
	for _, t := range turns {
		for _, r := range t.runs {
			for _, s := range stepsOf(r) {
				for _, c := range s.ToolCalls {
					if c.Name == e.tool {
						asked++
					}
				}
			}
		}
		for _, c := range t.calls {
			if c.tool != e.tool {
				continue
			}
			asked--
			v, _ := decodeArgs(c.args)
			if diffs := e.differs(v); diffs == nil {
				fit++
			} else if near == nil || len(diffs) < len(near) {
				near, args = diffs, c.args
			}
		}
	}
	if n := fit - got; n > 0 {
		out += fmt.Sprintf("; %d more that would do counts for another entry", n)
	}
	if near != nil {
		out += fmt.Sprintf("; the nearest other call has %s: %s", shown(args), listed(near))
	}
	if asked > 0 {
		out += fmt.Sprintf("; %d more of its calls got no answer (denied, refused or waiting)", asked)
	}
	return out
}

func times(n int) string {
	if n == 1 {
		return "once"
	}
	return fmt.Sprintf("%d times", n)
}

// tally counts calls against the "calls" of a turn or of the case.
type tally struct {
	entries []call
	fits    [][]int // of each call that fits numbered entries: which
	at      [][]int // the calls that count for each numbered entry
	free    []int   // the calls that match each "any" entry
}

func newTally(c *checks) *tally {
	if c == nil {
		return &tally{}
	}
	return &tally{entries: c.calls, at: make([][]int, len(c.calls)), free: make([]int, len(c.calls))}
}

// got is how many calls entry i has.
func (t *tally) got(i int) int { return len(t.at[i]) + t.free[i] }

// add counts a call. The reason says why it is one too many, "" when it is
// not. The calls that match numbered entries are paired with them, so the
// order of either never matters; any other is one too many, unless the tool
// has an "any" entry too.
func (t *tally) add(tool string, args any) (reason string) {
	var fits []int
	var wanted []string
	named, free, never, most := false, false, false, 0
	for i, e := range t.entries {
		if e.tool != tool {
			continue
		}
		named = true
		free = free || e.times == anyTimes
		diffs := e.differs(args)
		switch {
		case diffs != nil && e.times != 0:
			wanted = append(wanted, wantedArgs(e, diffs))
		case diffs != nil:
		case e.times == anyTimes:
			t.free[i]++
		default:
			fits = append(fits, i)
			most += e.times
			never = never || e.times == 0
		}
	}
	is := fmt.Sprintf("%s was called with %s", tool, shown(appendJSON(nil, args)))
	switch {
	case never:
		return is + ", and the case wants that 0 times"
	case fits != nil:
		t.fits = append(t.fits, fits)
		room := func(i int) int { return t.entries[i].times }
		if !place(len(t.fits)-1, t.fits, room, t.at, map[int]bool{}) {
			return is + ", more often than the case wants (" + times(most) + ")"
		}
		return ""
	case free || !named:
		return ""
	case wanted == nil:
		return is + ", and the case does not want that"
	}
	return is + ", wanted " + strings.Join(wanted, " or ")
}

// place gives call c a place at one of the entries it fits, moving other
// calls to another entry of theirs where that makes room. at has the calls
// of each entry, at most room of it. It is false when no pairing has a
// place for every call.
func place(c int, fits [][]int, room func(entry int) int, at [][]int, tried map[int]bool) bool {
	for _, e := range fits[c] {
		if tried[e] {
			continue
		}
		tried[e] = true
		if len(at[e]) < room(e) {
			at[e] = append(at[e], c)
			return true
		}
		for i, other := range at[e] {
			if place(other, fits, room, at, tried) {
				at[e][i] = c
				return true
			}
		}
	}
	return false
}

// wrongWaits compares the calls that wait for approval with "waits_for",
// one entry for one call.
func wrongWaits(want []call, waits []thread.ToolApproval) (wrong []string) {
	fits, at := make([][]int, len(waits)), make([][]int, len(want))
	other := map[string]bool{} // the tools with a call that fits no entry
	for c, a := range waits {
		args, _ := decodeArgs(a.Call.Args)
		var wanted []string
		for i, e := range want {
			if e.tool != a.Call.Name {
				continue
			}
			if diffs := e.differs(args); diffs != nil {
				wanted = append(wanted, wantedArgs(e, diffs))
			} else {
				fits[c] = append(fits[c], i)
			}
		}
		reason := fmt.Sprintf("%s waits for approval with %s", a.Call.Name, shown(a.Call.Args))
		switch {
		case place(c, fits, func(int) int { return 1 }, at, map[int]bool{}):
		case fits[c] != nil:
			wrong = append(wrong, reason+", more often than the case wants")
		case wanted != nil:
			other[a.Call.Name] = true
			wrong = append(wrong, reason+", wanted "+strings.Join(wanted, " or "))
		default:
			wrong = append(wrong, reason+", and the case does not want that")
		}
	}
	for i, e := range want {
		if at[i] != nil || other[e.tool] {
			continue
		}
		reason := e.tool + " did not wait for approval"
		if e.args != nil {
			reason += " with " + shown(appendJSON(nil, e.args))
		}
		if slices.ContainsFunc(fits, func(f []int) bool { return slices.Contains(f, i) }) {
			reason = e.tool + " waits for approval less often than the case wants: each entry needs a call of its own"
		}
		wrong = append(wrong, reason)
	}
	return wrong
}

// verifyGo runs the Go checks of c: found is what they find wrong, broke
// says which of them did not work.
func (p *played) verifyGo(ctx context.Context, in string, c *checks) (found, broke []string) {
	if c == nil {
		return nil, nil
	}
	for _, name := range c.goChecks {
		check := in + "the Go check " + quote(name)
		i := slices.IndexFunc(p.trial.checks, func(r registered[func(context.Context) (string, error)]) bool { return r.name == name })
		if i < 0 {
			broke = append(broke, check+" was not registered by Setup for this trial")
			continue
		}
		within, cancel := context.WithTimeout(ctx, turnLimit)
		says := ""
		why, returned := contain(within, func() (err error) {
			says, err = p.trial.checks[i].fn(within)
			return err
		})
		cancel()
		switch {
		case ctx.Err() != nil:
			return found, append(broke, fmt.Sprintf("%s was cut off, the run was stopped: %v", check, context.Cause(ctx)))
		case !returned:
			broke = append(broke, fmt.Sprintf("%s did not return within %v", check, turnLimit))
		case why != "":
			broke = append(broke, check+" "+why)
		case says != "":
			found = append(found, check+" found: "+says)
		}
	}
	return found, broke
}

// differs says where the arguments of a call do not match the entry's; nil
// when they do, or when the entry has none.
func (e call) differs(args any) []string {
	if e.args == nil {
		return nil
	}
	return differences(e.args, args)
}

// differences says where got does not match want, field by field; nil when
// matches is true.
func differences(want, got any) []string { return differ(nil, "", want, got, false) }

func differ(out []string, at string, want, got any, whole bool) []string {
	is := func(at, format string, args ...any) {
		if at = strings.TrimPrefix(at, "."); at == "" {
			at = "it"
		}
		out = append(out, at+" "+fmt.Sprintf(format, args...))
	}
	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			break
		}
		for _, k := range slices.Sorted(maps.Keys(w)) {
			if v, ok := g[k]; ok {
				out = differ(out, at+field(k).shown, w[k], v, whole)
			} else {
				is(at+field(k).shown, "is missing")
			}
		}
		for _, k := range slices.Sorted(maps.Keys(g)) {
			if _, ok := w[k]; !ok && whole {
				is(at+field(k).shown, "is not wanted")
			}
		}
		return out
	case []any:
		g, ok := got.([]any)
		if !ok {
			break
		}
		if len(g) != len(w) {
			is(at, "has the length %d, not %d", len(g), len(w))
			return out
		}
		for i := range w {
			out = differ(out, at+item(i).shown, w[i], g[i], true)
		}
		return out
	default:
		if match(want, got, whole) {
			return out
		}
	}
	is(at, "is %s, not %s", shown(appendJSON(nil, got)), shown(appendJSON(nil, want)))
	return out
}

// listed is a list of differences for a reason, not too long.
func listed(diffs []string) string {
	const most = 3
	if n := len(diffs) - most; n > 0 {
		return strings.Join(diffs[:most], ", ") + fmt.Sprintf(" and %d more", n)
	}
	return strings.Join(diffs, ", ")
}

// wantedArgs is what an entry wants of a call that does not fit it.
func wantedArgs(e call, diffs []string) string {
	return fmt.Sprintf("%s (%s)", shown(appendJSON(nil, e.args)), listed(diffs))
}

// quoted is a text for a reason, not too long. finish makes it printable.
func quoted(s string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(shown([]byte(s))) + `"`
}

// printable are reasons that a terminal, a log or a CI system reads as text
// only: what the agent, a provider or a Go check wrote may hold line ends,
// escape sequences or signs that turn the direction of the text. Those are
// written as Go writes them, \n or \u202e; letters stay.
func printable(reasons []string) (out []string) {
	for _, s := range reasons {
		var b strings.Builder
		for i, r := range s {
			_, size := utf8.DecodeRuneInString(s[i:])
			joiner := r == '\u200c' || r == '\u200d' // part of words and of emojis
			switch {
			case r == utf8.RuneError && size == 1:
				fmt.Fprintf(&b, `\x%02x`, s[i])
			case unicode.In(r, unicode.Cc, unicode.Cf, unicode.Zl, unicode.Zp) && !joiner:
				b.WriteString(strings.Trim(strconv.QuoteRuneToASCII(r), "'"))
			default:
				b.WriteRune(r)
			}
		}
		out = append(out, b.String())
	}
	return out
}

// textValues are the texts in a submitted output, one per line: not the
// names of its fields, and no number. An agent without one has none.
func textValues(output json.RawMessage) string {
	var out []string
	d := json.NewDecoder(bytes.NewReader(output))
	var value func()
	value = func() {
		t, err := d.Token()
		if err != nil {
			return
		}
		switch t := t.(type) {
		case string:
			out = append(out, t)
		case json.Delim: // [ or {
			for d.More() {
				if t == '{' {
					_, _ = d.Token()
				}
				value()
			}
			_, _ = d.Token()
		}
	}
	value()
	return strings.Join(out, "\n")
}

// find looks for what in text as format 1 compares texts. It returns the
// place as text has it, with some of what is around it; "" when it is not
// there.
func find(text, what string) string {
	const around = 60
	in, from := folded(text)
	want, _ := folded(what)
	at := strings.Index(string(in), string(want))
	if at < 0 {
		return ""
	}
	first := utf8.RuneCountInString(string(in)[:at])
	from = append(from, len([]rune(text)))
	runes := []rune(text)
	start, end := from[first], from[first+len(want)]
	before, after := "", ""
	if start -= around; start > 0 {
		before = "…"
	}
	if end += around; end < len(runes) {
		after = "…"
	}
	return before + string(runes[max(start, 0):min(end, len(runes))]) + after
}

// folded is a text as it is compared: each letter for all its cases
// (Unicode simple case folding), a run of white space as one space, curly
// quotes as straight ones. from has the place of each rune in s.
func folded(s string) (out []rune, from []int) {
	space := false
	for i, r := range []rune(s) {
		was := space
		if space = unicode.IsSpace(r); space && was {
			continue
		}
		switch {
		case space:
			r = ' '
		case r >= '\u2018' && r <= '\u201b': // ‘ ’ ‚ ‛
			r = '\''
		case r >= '\u201c' && r <= '\u201f': // “ ” „ ‟
			r = '"'
		default:
			least := r
			for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
				least = min(least, f)
			}
			r = least
		}
		out, from = append(out, r), append(from, i)
	}
	return out, from
}

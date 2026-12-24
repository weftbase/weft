package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// What a subagent is given of its parent's limit (docs/journal-format.md §3,
// ext.limit). The child session of a call gets, when it is created, what
// the run that made the call has left of its usage limit (limitUsage), per
// limited kind, in its header. It is written once: a repeat of the
// creation finds the session and changes nothing. In a core.Usage limit a
// zero field is no limit, so a child is never given 0: with nothing left
// it is not created.

// ExtLimit is the header ext key holding the tokens the child session may
// spend in the run its parent started: an object of input and output, whole
// numbers of at least 1, at least one of them; a kind that is missing has
// no limit. Only a call's child has it: no fork, no session delegated by
// code.
const ExtLimit = "limit"

// codeUsageLimit starts the text a call reads whose child was not created
// because nothing was left of the run's limit.
const codeUsageLimit = "USAGE_LIMIT"

// limitExt is l, with a field above 0, as the value of ExtLimit.
func limitExt(l core.Usage) json.RawMessage {
	b, _ := journal.Marshal(struct {
		Input  int64 `json:"input,omitempty"`
		Output int64 `json:"output,omitempty"`
	}{l.InputTokens, l.OutputTokens}) // two numbers always marshal
	return b
}

// headerLimit is the limit header h holds (ExtLimit); zero for none. A
// value that is no limit as limitExt writes one is ErrDamaged: a session
// that was given a limit never runs without it.
func headerLimit(h journal.Header) (core.Usage, error) {
	raw, ok := h.Ext[ExtLimit]
	if !ok {
		return core.Usage{}, nil
	}
	var l core.Usage
	kinds := map[string]*int64{"input": &l.InputTokens, "output": &l.OutputTokens}
	var m map[string]json.RawMessage
	err := json.Unmarshal(raw, &m)
	if err == nil && len(m) == 0 {
		err = errors.New("it limits nothing")
	}
	for k, v := range m {
		n, perr := strconv.ParseInt(string(v), 10, 64)
		if kinds[k] == nil || perr != nil || n < 1 {
			err = fmt.Errorf("the member %q", k)
			break
		}
		*kinds[k] = n
	}
	if err != nil {
		return core.Usage{}, fmt.Errorf("session %q: %w: the limit it was given (ext.%s): %w", h.ID, ErrDamaged, ExtLimit, err)
	}
	return l, nil
}

// limitOf is the usage limit of turn t: the worker's, and in the turn the
// parent started (GivenTurn) per kind the smaller of it and Given.
func (x *Exec) limitOf(t *Turn) core.Usage {
	l := x.UsageLimit
	if x.GivenTurn == "" || t.ID != x.GivenTurn {
		return l
	}
	smaller := func(a, b int64) int64 {
		if a <= 0 || b > 0 && b < a {
			return b
		}
		return a
	}
	l.InputTokens = smaller(l.InputTokens, x.Given.InputTokens)
	l.OutputTokens = smaller(l.OutputTokens, x.Given.OutputTokens)
	return l
}

// limited reports whether some turn may have a usage limit (limitOf).
func (x *Exec) limited() bool {
	return x.UsageLimit.InputTokens > 0 || x.UsageLimit.OutputTokens > 0 || x.Given != (core.Usage{})
}

// rest is what a child of call cur is given now: per limited kind, what
// the turn that made the call has left, zero for a kind with no limit.
// Beside what that turn's limit counts (limitUsage), what its children that
// ended and did not report yet spent is gone too (spent, by step:
// unreported).
// none, when not empty, says that nothing is left of a kind, so no child
// may be created; rest then holds 1 for it, never 0, for a child that
// exists already (findChild).
func (x *wake) rest(cur Intent, spent map[string]core.Usage) (rest core.Usage, none string) {
	pos, ok := x.st.models[cur.Model]
	if !ok {
		return rest, ""
	}
	t := &x.st.Turns[pos[0]]
	l, u := x.exec.limitOf(t), limitUsage(&x.st, t)
	for _, m := range t.Models {
		for _, id := range m.Tools {
			if ts := x.st.Steps[id]; ts != nil && ts.childSpent == (core.Usage{}) { // else its report counts
				u = u.Add(spent[id])
			}
		}
	}
	var of []string
	over := false
	left := func(kind string, limit, used int64) int64 {
		if limit <= 0 {
			return 0
		}
		of = append(of, fmt.Sprintf("%s %d/%d", kind, used, limit))
		over = over || used >= limit
		return max(limit-used, 1)
	}
	rest.InputTokens = left("input", l.InputTokens, u.InputTokens)
	rest.OutputTokens = left("output", l.OutputTokens, u.OutputTokens)
	if over {
		none = (&core.ToolError{Code: codeUsageLimit, Message: fmt.Sprintf("subagent %q was not started: nothing is left of the token limit of this run (%s)", cur.Name, strings.Join(of, ", "))}).Error()
	}
	return rest, none
}

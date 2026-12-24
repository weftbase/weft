package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"unicode/utf8"

	"github.com/weftbase/weft/journal"
)

// ExtEval is the header ext key that marks a session of a test run
// (package eval): an object of the five texts of EvalMarks. The session's
// children and forks carry it too. A header with the key, whatever its
// value, is of a test run: its calls must never reach a real tool.
const ExtEval = "eval"

// EvalMarks says which trial of a test run a session belongs to.
type EvalMarks struct {
	Run, Suite, Case string
	Trial            string // counted from "1"
	Replay           string // "0", and "1" or "2" for a broken trial played again
}

// pairs is m by member name.
func (m EvalMarks) pairs() map[string]string {
	return map[string]string{"run": m.Run, "suite": m.Suite, "case": m.Case, "trial": m.Trial, "replay": m.Replay}
}

// check is why m is not five usable marks; nil when it is. Each rides
// every call as metadata, so it is held to the limit of a metadata value.
func (m EvalMarks) check() error {
	ps := m.pairs()
	for _, k := range slices.Sorted(maps.Keys(ps)) {
		if v := ps[k]; v == "" || len(v) > MaxMetaValueBytes || !utf8.ValidString(v) {
			return fmt.Errorf("the mark %q is not a text of 1 to %d bytes", k, MaxMetaValueBytes)
		}
	}
	if n, err := strconv.ParseUint(m.Trial, 10, 32); err != nil || n == 0 || strconv.FormatUint(n, 10) != m.Trial {
		return fmt.Errorf("the mark \"trial\" is %q, want a number from 1", m.Trial)
	}
	if !slices.Contains([]string{"0", "1", "2"}, m.Replay) {
		return fmt.Errorf("the mark \"replay\" is %q, want 0, 1 or 2", m.Replay)
	}
	return nil
}

// Ext is m as the value of ExtEval; ErrInboxInput when a mark is missing
// or malformed.
func (m EvalMarks) Ext() (json.RawMessage, error) {
	if err := m.check(); err != nil {
		return nil, fmt.Errorf("%w: test run: %w", ErrInboxInput, err)
	}
	return journal.Marshal(m.pairs())
}

// ReadEvalMarks returns the marks of the session of header h. marked says
// that it has the key at all, and so belongs to a test run, also when its
// value is not the five marks and nothing else (ErrDamaged): what is not
// understood is no reason to run a tool.
func ReadEvalMarks(h journal.Header) (m EvalMarks, marked bool, err error) {
	raw, marked := h.Ext[ExtEval]
	if !marked {
		return EvalMarks{}, false, nil
	}
	ps := map[string]string{}
	err = json.Unmarshal(raw, &ps)
	m = EvalMarks{Run: ps["run"], Suite: ps["suite"], Case: ps["case"], Trial: ps["trial"], Replay: ps["replay"]}
	if err == nil {
		err = m.check()
	}
	if err == nil && len(ps) != len(m.pairs()) {
		err = errors.New("it has a member this build does not know")
	}
	if err != nil {
		return EvalMarks{}, true, fmt.Errorf("%w: the marks of its test run (ext.%s): %w", ErrDamaged, ExtEval, err)
	}
	return m, true, nil
}

// inheritEval gives ext, of a child or a fork of the session of header h,
// h's marks as they are stored.
func inheritEval(ext map[string]json.RawMessage, h journal.Header) {
	if raw, marked := h.Ext[ExtEval]; marked {
		ext[ExtEval] = raw
	}
}

// headerReader is the min_reader a session of header h needs from its
// creation: LimitProto with a limit from its parent, else EvalProto with
// marks, else 0.
func headerReader(h journal.Header) journal.Proto {
	if _, given := h.Ext[ExtLimit]; given {
		return LimitProto
	}
	if _, marked := h.Ext[ExtEval]; marked {
		return EvalProto
	}
	return 0
}

package engine

import (
	"errors"
	"slices"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/mw"
)

// causes is the closed list of the errors a failed turn is still matched
// with once it is read back: the named errors of a model step a caller
// branches on, each with the code a turn's end stores for it
// (journal.TurnEndHead.Causes; core's error.type word where it has one).
// A code is stored data: never change or reuse one, only add.
//
// The errors of a guard are not here, the end's reason names them. Nor
// are the context's: a caller of thread's Turn.Wait reads those as its
// own context's end.
var causes = []struct {
	code string
	err  error
}{
	{"context_overflow", core.ErrContextOverflow},
	{"stream_idle", core.ErrStreamIdle},
	{"unsupported", core.ErrUnsupported},
	{"model_contract", core.ErrModelContract},
	{"run_panicked", core.ErrRunPanicked},
	{"model_requests_denied", core.ErrModelRequestsDenied},
	{"retry_after_too_long", mw.ErrRetryAfterTooLong},
	{"prompt", ErrPrompt},
}

// causeCodes are the codes of the listed errors err matches, in the
// list's order; nil when it matches none.
func causeCodes(err error) []string {
	var out []string
	for _, c := range causes {
		if errors.Is(err, c.err) {
			out = append(out, c.code)
		}
	}
	return out
}

// Cause is an error matching every listed error t's end names; nil when
// it names none. A code this build does not know, a newer weft's, is
// passed over.
func (t *Turn) Cause() error {
	var errs []error
	for _, c := range causes {
		if slices.Contains(t.Causes, c.code) {
			errs = append(errs, c.err)
		}
	}
	return errors.Join(errs...)
}

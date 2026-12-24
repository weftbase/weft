package engine_test

import (
	"testing"

	. "github.com/weftbase/weft/internal/engine"

	"github.com/weftbase/weft/journal"
)

// A session without marks names each of them with "", which removes one
// that the context of a trial's call carries.
func TestRunMetadataClearsMarks(t *testing.T) {
	md := RunMetadata(ObservedRun{Header: journal.Header{ID: "s1"}})
	for _, k := range []string{"run", "suite", "case", "trial", "replay"} {
		if v, ok := md["weft.eval."+k]; !ok || v != "" {
			t.Errorf("weft.eval.%s is %q, %v; want it named and empty", k, v, ok)
		}
	}
}

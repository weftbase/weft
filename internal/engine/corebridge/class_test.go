package corebridge_test

import (
	"testing"

	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/journal"
)

// TestClassMatchesCore: the stored tool classes are journal's own
// literals; they must keep equal to the classes core reports through
// seam.ToolFacts (core.Idempotent, core.IdempotentByKey, neither), which
// the bridge stores as each tool's class, so a rename in core fails here
// instead of changing stored bytes.
func TestClassMatchesCore(t *testing.T) {
	for _, c := range []struct{ journal, literal, core string }{
		{journal.ClassNever, "never", seam.ClassNever},
		{journal.ClassSafe, "safe", seam.ClassSafe},
		{journal.ClassKeyed, "keyed", seam.ClassKeyed},
	} {
		if c.journal != c.literal || c.journal != c.core {
			t.Errorf("class %q: literal %q, core %q", c.journal, c.literal, c.core)
		}
	}
}

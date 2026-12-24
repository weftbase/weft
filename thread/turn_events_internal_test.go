package thread

import (
	"errors"
	"testing"

	"github.com/weftbase/weft/journal"
)

// A refused message reads the reason of the note that consumed it:
// busy is ErrBusy, bad input ErrBadInput, any other reason ErrBusy.
func TestRefusalReadsTheNoteReason(t *testing.T) {
	for reason, want := range map[string]error{journal.NoteBusy: ErrBusy, journal.NoteInput: ErrBadInput, "": ErrBusy} {
		if err := refusal(reason); !errors.Is(err, want) {
			t.Errorf("reason %q: %v, want %v", reason, err, want)
		}
	}
}

package engine_test

import (
	"errors"
	"testing"

	"github.com/weftbase/weft/journal"
)

// TestWakeWithoutSaltTakesNoLease: a wake whose keyring cannot resolve
// the session's key_ref (a stale Session over a session deleted and
// created again) fails with ErrNoSalt before Claim, so it leaves no lease
// that would block the session's own writer for a TTL.
func TestWakeWithoutSaltTakesNoLease(t *testing.T) {
	e := newEnv(t)
	noSalt := e.worker(nil, nil)
	noSalt.Keyring = map[string][]byte{"another-key": []byte("salt")}
	if err := noSalt.Wake(ctx, e.k); !errors.Is(err, journal.ErrNoSalt) {
		t.Fatalf("Wake = %v, want ErrNoSalt", err)
	}
	st, err := e.store.Stat(ctx, e.k)
	if err != nil {
		t.Fatal(err)
	}
	if st.Holder != "" || st.Epoch != 0 {
		t.Errorf("a wake with no salt left holder %q, epoch %d", st.Holder, st.Epoch)
	}
	if err := e.worker(nil, nil).Wake(ctx, e.k); err != nil {
		t.Errorf("the session's own wake after it: %v", err)
	}
}

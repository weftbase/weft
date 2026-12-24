package engine_test

import (
	"encoding/json"
	"errors"
	"math/rand/v2"
	"testing"

	. "github.com/weftbase/weft/internal/engine"

	"github.com/weftbase/weft/journal"
)

// FuzzDecideSigned (ported from thread): an offered signed decision is
// hostile input. Each run parks scenario B's email call, signs the
// genuine approval for its wait, decodes the fuzzed bytes over it (the
// decoder of a decision that crossed the wire: present fields replace
// the genuine ones), offers the result with DecideSigned and wakes the
// worker. DecideSigned never panics and answers only ErrInboxInput,
// ErrArgsChanged or journal.ErrCap; the wake never fails; the call runs only if the
// decision offered verifies under the worker's ring and binds the wait.
// A decision whose row would pass an offer cap is refused with that
// *journal.CapError (journal.ErrCap).
// The seed {} is the genuine decision, which runs it; the others are the
// near misses a hostile signer would try.
func FuzzDecideSigned(f *testing.F) {
	for _, s := range []string{
		`{}`,
		`not json`,
		`{"sig":null}`,
		`{"sig":{"alg":"hmac-sha256","key_id":"dk1","value":"00"}}`,
		`{"sig":{"alg":"ed25519"}}`,
		`{"sig":{"key_id":"dk9"}}`,
		`{"rev":1}`,
		`{"commitment":"m1:00"}`,
		`{"wait_id":"wother"}`,
		`{"step":"m1.c9"}`,
		`{"step":"m1 c9"}`,
		`{"session":"s9"}`,
		`{"outcome":"deny"}`,
		`{"outcome":"edit","payload":"eyJ0byI6ImIifQ=="}`,
		`{"payload":"e30="}`,
		`{"always":true}`,
		`{"approved_by":"operator"}`,
		`{"not_after":"2026-11-12T12:00:00Z"}`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		e := newEnvOn(t, "memory")
		rnd := rand.NewChaCha8([32]byte{})
		log := &argLog{}
		wk := func() Worker { w := e.workerQ(0, log); w.Rand = rnd; return w }
		w := parkQ(t, e, wk())
		sd, err := SignDecision(ctx, SigningKey{ID: "dk1", Key: decKey}, e.k, DecisionFor(w, OutcomeApprove))
		if err != nil {
			t.Fatal(err)
		}
		_ = json.Unmarshal(data, &sd) // what does not decode keeps the genuine fields
		_, err = (Inbox{Store: e.store}).DecideSigned(ctx, e.k, user, sd)
		if err != nil && !errors.Is(err, ErrInboxInput) && !errors.Is(err, ErrArgsChanged) && !errors.Is(err, journal.ErrCap) {
			t.Fatalf("DecideSigned answered outside its catalogue: %v", err)
		}
		e.wake(wk())
		binds := sd.Step == w.Head.Step && sd.WaitID == w.Head.WaitID && sd.Rev == w.Head.Rev && sd.Commitment == w.Head.Commitment
		ran := len(log.ran())
		if ran > 0 && (err != nil || !binds || !VerifyDecision(Keyring{"dk1": decKey, "dk2": dk2}, sd)) {
			t.Fatalf("the call ran on a decision that does not verify or bind: %+v (offer: %v)", sd, err)
		}
		if string(data) == `{}` && ran != 1 {
			t.Fatalf("the genuine decision did not run the call: ran %d, offer %v", ran, err)
		}
	})
}

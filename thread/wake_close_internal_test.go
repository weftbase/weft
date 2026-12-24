package thread

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
)

// countingKeys is a KeySource that counts the secrets it is asked for.
type countingKeys struct{ n atomic.Int64 }

func (c *countingKeys) Secret(_ context.Context, keyRef string) ([]byte, error) {
	c.n.Add(1)
	return []byte("secret of " + keyRef), nil
}

// A Worker's wake that starts after the Storage's Close fails with
// ErrClosed before it reads the session or asks the KeySource for a
// secret.
func TestWakeAfterCloseAsksNoSecret(t *testing.T) {
	ctx := context.Background()
	keys := &countingKeys{}
	st := Memory(Keys(keys))
	s, def := startTest(t, st, core.New(wefttest.Script(), core.Name("test-agent")))
	w, err := NewWorker(st, def)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	before := keys.n.Load()
	if _, err := w.Wake(ctx, s.Key()); !errors.Is(err, ErrClosed) {
		t.Errorf("wake after Close = %v, want ErrClosed", err)
	}
	if n := keys.n.Load() - before; n != 0 {
		t.Errorf("a wake after Close asked the KeySource %d times, want 0", n)
	}
}

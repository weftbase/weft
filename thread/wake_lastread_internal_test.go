package thread

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
)

// errStoreDown is the failure of a store that does not answer.
var errStoreDown = errors.New("store down")

// statAfterRelease is a store whose first Stat after a Release fails
// while armed: the read a wake makes of the session once it released
// its lease.
type statAfterRelease struct {
	journal.Store
	armed, failNext atomic.Bool
}

func (d *statAfterRelease) Release(ctx context.Context, k journal.SessionKey, token string, wake time.Time) error {
	err := d.Store.Release(ctx, k, token, wake)
	if d.armed.Load() {
		d.failNext.Store(true)
	}
	return err
}

func (d *statAfterRelease) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	if d.failNext.CompareAndSwap(true, false) {
		d.armed.Store(false)
		return journal.Stat{}, errStoreDown
	}
	return d.Store.Stat(ctx, k)
}

// A read that fails right after a turn's last append (the read for
// OnApproval of a wake that wrote) leaves the journal as the wake wrote
// it: the turn's records committed and the lease released. Worker.Wake
// returns the wake's own result, nil, and the failed read is logged; the
// turn reads answered, by State and by Wait.
func TestWakeWhoseLastReadFailedKeepsTheTurn(t *testing.T) {
	ctx := context.Background()
	js := &statAfterRelease{Store: memstore.New(time.Now)}
	st, err := NewStorage(js, Keys(&countingKeys{}), OnApproval(func(context.Context, ToolApproval) {}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	var logs bytes.Buffer
	agent := core.New(wefttest.Script(wefttest.Say("done")), core.Name("test-agent"), core.Logger(slog.New(slog.NewTextHandler(&logs, nil))))
	def, err := Define(agent.Name(), agent)
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewWorker(st, def)
	if err != nil {
		t.Fatal(err)
	}
	s := st.Session(SessionKey{ID: NewSessionID()})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(ctx, core.User("hi"))
	if err != nil {
		t.Fatal(err)
	}
	js.armed.Store(true)
	if _, err := w.Wake(ctx, s.Key()); err != nil {
		t.Fatalf("Wake = %v, want nil: the wake committed and released", err)
	}
	if js.armed.Load() {
		t.Fatal("no read of the session followed the wake's release")
	}
	if got := logs.String(); !strings.Contains(got, "level=WARN") || !strings.Contains(got, "reading the session after the wake failed") || !strings.Contains(got, errStoreDown.Error()) {
		t.Fatalf("logs = %q, want the failed read logged", got)
	}
	stat, err := js.Stat(ctx, s.Key())
	if err != nil || stat.Holder != "" || stat.OpenTurn != "" {
		t.Fatalf("the session after the wake: %+v, %v; want no lease held and no turn open", stat, err)
	}
	if state, err := turn.State(ctx); err != nil || state != TurnAnswered {
		t.Fatalf("turn state = %v, %v; want answered", state, err)
	}
	wctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if res, err := turn.Wait(wctx); err != nil || res.State != TurnAnswered || res.Run.Text() != "done" {
		t.Fatalf("Wait = %+v, %v; want answered", res, err)
	}
}

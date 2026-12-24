package thread

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
)

// parkedList is a memory store whose List waits, once entered, until
// release is closed.
type parkedList struct {
	journal.Store
	entered, release chan struct{}
}

func (p *parkedList) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	close(p.entered)
	<-p.release
	return p.Store.List(ctx, q)
}

// Close waits for the store calls in flight: while one is parked inside
// the store, Close is held at the gate and does not return; once the
// call returns, Close does.
func TestCloseWaitsForTheCallInFlight(t *testing.T) {
	p := &parkedList{Store: memstore.New(time.Now), entered: make(chan struct{}), release: make(chan struct{})}
	st, err := NewStorage(p, Keys(derivedKeys{}))
	if err != nil {
		t.Fatal(err)
	}
	listed := make(chan error, 1)
	go func() {
		for _, err := range st.Sessions(context.Background(), SessionQuery{}) {
			if err != nil {
				listed <- err
				return
			}
		}
		listed <- nil
	}()
	<-p.entered
	closed := make(chan error, 1)
	go func() { closed <- st.Close() }()
	// Close is at the gate once a reader can no longer enter it.
	for st.gate.TryRLock() {
		st.gate.RUnlock()
		select {
		case err := <-closed:
			t.Fatalf("Close returned (%v) while a store call was in flight", err)
		default:
		}
		runtime.Gosched()
	}
	for range 1000 {
		select {
		case err := <-closed:
			t.Fatalf("Close returned (%v) while a store call was in flight", err)
		default:
		}
		runtime.Gosched()
	}
	close(p.release)
	if err := <-listed; err != nil {
		t.Errorf("the call in flight when Close ran: %v, want it completed", err)
	}
	if err := <-closed; err != nil {
		t.Fatalf("Close: %v", err)
	}
}

package memstore_test

import (
	"context"
	"fmt"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// New is the in-memory journal store behind thread.Memory: pass it to
// thread.NewStorage, or drive it through journal.Store directly. Its clock
// is the store clock every time rule reads (here a fixed one).
func ExampleNew() {
	ctx := context.Background()
	at := time.Date(2026, 11, 13, 9, 0, 0, 0, time.UTC)
	st := memstore.New(func() time.Time { return at })
	store, err := thread.NewStorage(st) // in memory: no Keys needed
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = store.Close() }()

	assistant, err := thread.Define("assistant", core.New(wefttest.Script(wefttest.Say("hi"))))
	if err != nil {
		fmt.Println(err)
		return
	}
	worker, err := thread.NewWorker(store, assistant)
	if err != nil {
		fmt.Println(err)
		return
	}
	s := store.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(ctx, assistant); err != nil {
		fmt.Println(err)
		return
	}
	_, _ = s.Send(ctx, core.User("hello"))
	_, _ = worker.Wake(ctx, s.Key()) // one wake, in this goroutine: the turn ends and the lease is released

	stat, err := st.Stat(ctx, journal.SessionKey{ID: s.Key().ID})
	if err != nil {
		fmt.Println(err)
		return
	}
	recs, _ := st.Read(ctx, journal.SessionKey{ID: s.Key().ID}, 0, 0)
	fmt.Println("head:", stat.HeadSeq, "released:", stat.Holder == "", "records:", len(recs), "at:", recs[0].At.Format(time.TimeOnly))
	// Output:
	// head: 4 released: true records: 4 at: 09:00:00
}

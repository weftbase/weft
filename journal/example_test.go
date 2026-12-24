package journal_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// session runs one scripted turn in a new session of st and returns its
// key.
func session(st journal.Store, prompt, answer string) journal.SessionKey {
	ctx := context.Background()
	store, err := thread.NewStorage(st)
	if err != nil {
		panic(err)
	}
	defer func() { _ = store.Close() }()
	assistant, err := thread.Define("assistant", core.New(wefttest.Script(wefttest.Say(answer))))
	if err != nil {
		panic(err)
	}
	worker, err := thread.NewWorker(store, assistant)
	if err != nil {
		panic(err)
	}
	s := store.Session(thread.SessionKey{ID: thread.NewSessionID()})
	if _, err := s.Start(ctx, assistant); err != nil {
		panic(err)
	}
	if _, err := s.Send(ctx, core.User(prompt)); err != nil {
		panic(err)
	}
	if _, err := worker.Wake(ctx, s.Key()); err != nil { // one wake, in this goroutine
		panic(err)
	}
	return s.Key()
}

// Export writes a session in the canonical export form, ReadExport reads
// it back, and Store.Import creates the same session, byte for byte, in
// another store: a move between stores or machines.
func ExampleExport() {
	ctx := context.Background()
	from := memstore.New(time.Now)
	k := session(from, "hello", "Hi there.")

	var buf bytes.Buffer
	if err := journal.Export(ctx, from, k, &buf); err != nil {
		fmt.Println(err)
		return
	}
	x, err := journal.ReadExport(&buf)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("records:", len(x.Records))

	to := memstore.New(time.Now)
	if _, err := to.Import(ctx, x); err != nil {
		fmt.Println(err)
		return
	}
	store, err := thread.NewStorage(to)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = store.Close() }()
	msgs, err := store.Session(k).Messages(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, m := range msgs {
		fmt.Println(m.Role, m.Text())
	}
	// Output:
	// records: 4
	// user hello
	// assistant Hi there.
}

// ChainHash links a session's stored bytes: the first record's Prev is
// the hash of the stored header, each later record's the hash of the
// envelope before it. A reader of an export can walk the chain (it is a
// corruption and order check, not tamper-proof).
func ExampleChainHash() {
	ctx := context.Background()
	st := memstore.New(time.Now)
	k := session(st, "hello", "Hi.")
	var buf bytes.Buffer
	_ = journal.Export(ctx, st, k, &buf)
	x, _ := journal.ReadExport(&buf)

	prev := journal.ChainHash(x.Header)
	for _, r := range x.Records {
		rec, err := journal.DecodeEnvelope(r.Envelope)
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Println(rec.Seq, rec.Kind, rec.Prev == prev)
		prev = journal.ChainHash(r.Envelope)
	}
	fmt.Println(strings.HasPrefix(prev, journal.TagH1+":"))
	// Output:
	// 1 turn true
	// 2 model true
	// 3 model true
	// 4 turn true
	// true
}

// Canonicalize gives JSON its one canonical form, the bytes every stored
// head and hash input takes: keys sorted, no insignificant space, and
// '<', '>' and '&' written literally. Marshal encodes a Go value with
// that escaping rule.
func ExampleCanonicalize() {
	b, err := journal.Canonicalize([]byte(`{ "b": 1, "a": "<ok> & done" }`))
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(string(b))
	m, _ := journal.Marshal(map[string]string{"html": "<b>"})
	fmt.Println(string(m))
	_, err = journal.Canonicalize([]byte(`{"a":1,"a":2}`))
	fmt.Println("duplicate key:", errors.Is(err, journal.ErrNotCanonical))
	// Output:
	// {"a":"<ok> & done","b":1}
	// {"html":"<b>"}
	// duplicate key: true
}

// ValidSessionID checks a caller-chosen session id: a value over a
// published cap is a *CapError, matched by ErrCap.
func ExampleValidSessionID() {
	fmt.Println(journal.ValidSessionID("ticket-42") == nil)
	fmt.Println(errors.Is(journal.ValidSessionID("bad id"), journal.ErrBadID))
	err := journal.ValidSessionID(strings.Repeat("a", journal.MaxSessionIDBytes+1))
	var ce *journal.CapError
	fmt.Println(errors.Is(err, journal.ErrCap), errors.As(err, &ce) && ce.Limit == journal.MaxSessionIDBytes)
	// Output:
	// true
	// true
	// true true
}

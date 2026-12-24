package thread_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// Page through every session of a namespace: Sessions yields them in
// byte order of id, so the next page starts After the last id of the
// one before. Format 8 lists by id alone (ADR 0034: no title or
// metadata filters, no creation-time cursor).
func ExampleStorage_Sessions() {
	ctx := context.Background()
	st := thread.Memory()
	assistant, _ := thread.Define("assistant", core.New(wefttest.Script()))
	for _, id := range []string{"s_c", "s_a", "s_d", "s_b", "s_e"} {
		if _, err := st.Session(thread.SessionKey{ID: id}).Start(ctx, assistant); err != nil {
			fmt.Println(err)
			return
		}
	}
	q := thread.SessionQuery{Limit: 2}
	for page := 1; ; page++ {
		n := 0
		for info, err := range st.Sessions(ctx, q) {
			if err != nil {
				fmt.Println(err)
				return
			}
			if n == 0 {
				fmt.Print("page ", page, ":")
			}
			n++
			fmt.Print(" ", info.Key.ID)
			q.After = info.Key.ID
		}
		if n == 0 {
			break
		}
		fmt.Println()
	}
	// Output:
	// page 1: s_a s_b
	// page 2: s_c s_d
	// page 3: s_e
}

// Export writes a session in the canonical export form; Import stores it
// whole in another Storage, under the key its header names.
func ExampleStorage_Import() {
	ctx := context.Background()
	src := thread.Memory()
	assistant, _ := thread.Define("assistant", core.New(wefttest.Script()))
	if _, err := src.Session(thread.SessionKey{Namespace: "tenant-a", ID: "ticket-1"}).Start(ctx, assistant); err != nil {
		fmt.Println(err)
		return
	}
	var buf bytes.Buffer
	if err := src.Session(thread.SessionKey{Namespace: "tenant-a", ID: "ticket-1"}).Export(ctx, &buf); err != nil {
		fmt.Println(err)
		return
	}
	dst := thread.Memory()
	export := buf.Bytes()
	key, err := dst.Import(ctx, bytes.NewReader(export))
	fmt.Println(key, err)
	_, err = dst.Import(ctx, bytes.NewReader(export))
	fmt.Println("again:", errors.Is(err, thread.ErrExists))
	// Output:
	// tenant-a~ticket-1 <nil>
	// again: true
}

// A session key's text form is one URL-safe token: a queue message or a
// URL carries it, and ParseSessionKey reads it back.
func ExampleParseSessionKey() {
	key := thread.SessionKey{Namespace: "tenant-a", ID: "ticket-1"}
	fmt.Println(key)
	back, err := thread.ParseSessionKey(key.String())
	fmt.Println(back == key, err)
	_, err = thread.ParseSessionKey("tenant-a~")
	fmt.Println(errors.Is(err, thread.ErrBadInput))
	// Output:
	// tenant-a~ticket-1
	// true <nil>
	// true
}

// A Storage is built once per process and shared by every session on
// it: SQLite with a key service, Memory on a test clock, or a store of
// your own through NewStorage.
func ExampleNewStorage() {
	var (
		kms     thread.KeySource // your key service
		clk     thread.Clock     // a test clock
		pgstore journal.Store    // a third-party journal store
	)
	store, err := thread.SQLite("app.db", thread.Keys(kms))
	if err != nil {
		return
	}
	defer func() { _ = store.Close() }()
	mem := thread.Memory(thread.WithClock(clk))
	ext, err := thread.NewStorage(pgstore, thread.Keys(kms))
	if err != nil {
		return
	}
	_, _ = mem, ext
}

// The lease, the approver keys and the clock are the Storage's: every
// session on it runs under them, whoever started it. A lease the store
// cannot hold is refused when the Storage is built.
func ExampleLeaseTTL() {
	ring, err := thread.NewKeyring(thread.ApproverKey{ID: "ops", Secret: []byte("the ops team's sixteen-byte key")})
	if err != nil {
		return
	}
	st := thread.Memory(thread.LeaseTTL(time.Minute), thread.ApproverKeys(ring))
	defer func() { _ = st.Close() }()
	_, err = thread.NewStorage(memstore.New(time.Now), thread.LeaseTTL(time.Microsecond))
	fmt.Println(errors.Is(err, thread.ErrBadInput))
	// Output:
	// true
}

// Key is the key a reference was made with, its namespace included:
// what a queue or a URL carries to reach the session elsewhere.
func ExampleSession_Key() {
	st := thread.Memory()
	defer func() { _ = st.Close() }()
	s := st.Session(thread.SessionKey{Namespace: "tenant-a", ID: "ticket-7"})
	fmt.Println(s.Key().Namespace, s.Key().ID, s.Key())
	// Output:
	// tenant-a ticket-7 tenant-a~ticket-7
}

// The Storage finds sessions and imports them; the session acts on
// itself: it exports, deletes and erases itself. Erase erases the
// content, destroys the secret when the KeySource can (KeyDestroyer),
// and checkpoints SQLite until clean.
func ExampleSession_Erase_operations() {
	var (
		ctx = context.Background()
		kms thread.KeySource // your key service; with Destroy it is a KeyDestroyer
		key thread.SessionKey
		w   io.Writer
		r   io.Reader
	)
	store, err := thread.SQLite("app.db", thread.Keys(kms))
	if err != nil {
		return
	}
	defer func() { _ = store.Close() }()
	for info, err := range store.Sessions(ctx, thread.SessionQuery{Namespace: "tenant-a", Limit: 50}) {
		_, _ = info, err // SessionInfo; Unreadable is set for a session this build cannot read
	}
	session := store.Session(key)
	if err := session.Delete(ctx); err != nil {
		return
	}
	err = session.Erase(ctx, thread.Actor("dpo:request-881")) // erase, destroy the secret if the source can, checkpoint until clean
	switch {
	case errors.Is(err, thread.ErrKeyNotDestroyed): // the content is erased; Erase again if Destroy failed, else rotate the master key
	case errors.Is(err, thread.ErrErasureIncomplete): // a reader held SQLite's log; Erase again once it is gone
	}
	if err := session.Export(ctx, w); err != nil {
		return
	}
	imported, err := store.Import(ctx, r) // wraps ErrExists
	_, _ = imported, err
}

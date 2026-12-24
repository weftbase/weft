package sqlitestore_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/sqlitestore"
)

// A Delete or an Erase commits first, then empties the write-ahead log of
// the removed bytes. When another connection kept reading from the log
// past the busy timeout, the call returns an error wrapping
// ErrErasureIncomplete: the session is gone, but its old bytes may still
// be in the log. Checkpoint, once that reader is done, finishes the
// erasure.
func ExampleStore_Checkpoint() {
	dir, err := os.MkdirTemp("", "weft-sqlitestore")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = os.RemoveAll(dir) }()
	s, err := sqlitestore.Open(filepath.Join(dir, "journal.db"), time.Now)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = s.Close() }()

	ctx := context.Background()
	k := journal.SessionKey{Namespace: "support", ID: "ticket-42"}
	if _, err := s.Create(ctx, journal.Header{Format: journal.Format, Namespace: k.Namespace, ID: k.ID,
		KeyRef: "salt-42", IDScheme: journal.IDSchemeI1}); err != nil {
		fmt.Println(err)
		return
	}

	err = s.Delete(ctx, k)
	if errors.Is(err, sqlitestore.ErrErasureIncomplete) {
		// The delete stands; retry the checkpoint (here at once, in
		// practice once the reader is gone) until it returns nil.
		err = s.Checkpoint(ctx)
	}
	fmt.Println("deleted, no bytes left:", err == nil)
	// Output: deleted, no bytes left: true
}

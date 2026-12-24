package thread_test

import (
	"path/filepath"
	"reflect"
	"testing"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// A Storage is opaque: user code holding one cannot claim, renew,
// append, release, offer or read an inbox behind the engine, and cannot
// pass it where a journal.Store is wanted.
func TestStorageIsOpaque(t *testing.T) {
	sq, err := thread.SQLite(filepath.Join(t.TempDir(), "s.db"), thread.InsecureDerivedKeys())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sq.Close() })
	store := reflect.TypeFor[journal.Store]()
	for name, typ := range map[string]reflect.Type{"Memory": reflect.TypeOf(thread.Memory()), "SQLite": reflect.TypeOf(sq)} {
		for _, m := range []string{"Claim", "Renew", "Append", "Release", "Offer", "Inbox"} {
			if _, ok := typ.MethodByName(m); ok {
				t.Errorf("%s returns a %v with a %s method: user code could write behind the engine", name, typ, m)
			}
		}
		if typ.Implements(store) {
			t.Errorf("%s returns a %v, which is a journal.Store", name, typ)
		}
	}
}

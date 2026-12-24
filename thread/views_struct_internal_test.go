package thread

import (
	"reflect"
	"testing"

	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// A Session keeps no fold and no records of its own: what it reads of
// the session it reads through its Storage's Views, which holds them
// once. No field of a Session, nor of a struct it holds by value, is a
// folded state, a slice of records, or a Views of its own.
func TestSessionHoldsNoRecordsOfItsOwn(t *testing.T) {
	state := reflect.TypeFor[engine.State]()
	records := reflect.TypeFor[[]journal.StoredRecord]()
	views := reflect.TypeFor[*engine.Views]()
	var walk func(path string, typ reflect.Type)
	walk = func(path string, typ reflect.Type) {
		switch {
		case typ == state || typ == records:
			t.Errorf("Session field %s is a %v: a second copy of what the Storage's Views holds", path, typ)
			return
		case typ == views:
			t.Errorf("Session field %s is a %v: the Storage owns the one Views", path, typ)
			return
		case typ.Kind() != reflect.Struct:
			return
		}
		for i := range typ.NumField() {
			f := typ.Field(i)
			walk(path+"."+f.Name, f.Type)
		}
	}
	walk("Session", reflect.TypeFor[Session]())
}

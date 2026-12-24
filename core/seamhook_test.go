package core

import (
	"reflect"
	"testing"

	"github.com/weftbase/weft/core/internal/seamhook"
)

// Every hook of the seam table is registered: a field added to
// seamhook.Table and left unset in core's init fails here.
func TestSeamHooksAreRegistered(t *testing.T) {
	v := reflect.ValueOf(seamhook.Hooks)
	if v.NumField() == 0 {
		t.Fatal("seamhook.Table has no hook")
	}
	for i := range v.NumField() {
		f := v.Field(i)
		if f.IsNil() {
			t.Errorf("seamhook.Hooks.%s is not registered by core", v.Type().Field(i).Name)
			continue
		}
		if f.Elem().Kind() != reflect.Func {
			t.Errorf("seamhook.Hooks.%s holds a %s, want a func", v.Type().Field(i).Name, f.Elem().Kind())
		}
	}
}

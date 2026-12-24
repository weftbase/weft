package thread_test

import (
	"go/importer"
	"go/token"
	"go/types"
	"strings"
	"testing"
)

// No exported identifier of thread names a type of an
// internal package: not as its own type, an alias target, a field, a
// parameter, a result or a method. A user could not name such a type
// from its real package, and godoc and apidiff would show the internal
// path.
func TestPublicAPINamesNoInternalType(t *testing.T) {
	if testing.Short() {
		t.Skip("type-checks thread and its dependencies from source")
	}
	imp := importer.ForCompiler(token.NewFileSet(), "source", nil)
	for _, path := range []string{"github.com/weftbase/weft/thread"} {
		pkg, err := imp.Import(path)
		if err != nil {
			t.Fatal(err)
		}
		w := surfaceWalker{pkg: pkg, seen: map[types.Type]bool{}}
		for _, name := range pkg.Scope().Names() {
			obj := pkg.Scope().Lookup(name)
			if !obj.Exported() {
				continue
			}
			w.at = path + "." + name
			if tn, ok := obj.(*types.TypeName); ok && !tn.IsAlias() {
				w.defined(tn.Type())
				continue
			}
			w.walk(obj.Type())
		}
		for _, bad := range w.bad {
			t.Error(bad)
		}
	}
}

type surfaceWalker struct {
	pkg  *types.Package
	at   string
	seen map[types.Type]bool
	bad  []string
}

func internalPath(p string) bool {
	return strings.Contains(p, "/internal/") || strings.HasSuffix(p, "/internal")
}

// defined checks a type the package defines: its exported fields,
// interface methods and methods.
func (w *surfaceWalker) defined(t types.Type) {
	switch u := t.Underlying().(type) {
	case *types.Struct:
		for f := range u.Fields() {
			if f.Exported() {
				w.walk(f.Type())
			}
		}
	case *types.Interface:
		for m := range u.Methods() {
			if m.Exported() {
				w.walk(m.Type())
			}
		}
	default:
		w.walk(u)
	}
	for _, typ := range []types.Type{t, types.NewPointer(t)} {
		ms := types.NewMethodSet(typ)
		for sel := range ms.Methods() {
			if sel.Obj().Exported() {
				w.walk(sel.Type())
			}
		}
	}
}

// walk reports every named type of an internal package t reaches.
// Types of another public package (core, journal) are that package's
// own surface.
func (w *surfaceWalker) walk(t types.Type) {
	if t == nil || w.seen[t] {
		return
	}
	switch t := t.(type) {
	case *types.Alias:
		w.walk(types.Unalias(t))
	case *types.Named:
		if p := t.Obj().Pkg(); p != nil && internalPath(p.Path()) {
			w.bad = append(w.bad, w.at+": "+t.String())
		}
		for a := range t.TypeArgs().Types() {
			w.walk(a)
		}
	case *types.Pointer:
		w.walk(t.Elem())
	case *types.Slice:
		w.walk(t.Elem())
	case *types.Array:
		w.walk(t.Elem())
	case *types.Map:
		w.walk(t.Key())
		w.walk(t.Elem())
	case *types.Chan:
		w.walk(t.Elem())
	case *types.Signature:
		for v := range t.Params().Variables() {
			w.walk(v.Type())
		}
		for v := range t.Results().Variables() {
			w.walk(v.Type())
		}
	case *types.Struct:
		for f := range t.Fields() {
			if f.Exported() {
				w.walk(f.Type())
			}
		}
	case *types.Interface:
		for m := range t.Methods() {
			if m.Exported() {
				w.walk(m.Type())
			}
		}
	}
}

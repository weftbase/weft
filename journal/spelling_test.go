package journal_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// TestOneCancelSpelling pins one spelling: weft spells it "canceled", in Go
// names and in stored values alike. It parses the non-test sources of
// journal, thread and internal/engine and fails on any
// exported name, or any constant's string value, that says "cancelled".
func TestOneCancelSpelling(t *testing.T) {
	for _, dir := range []string{".", "../thread", "../internal/engine"} {
		fset := token.NewFileSet()
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() && path != dir {
				return filepath.SkipDir // each package on its own
			}
			if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			f, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			bad := func(s string) bool { return strings.Contains(strings.ToLower(s), "cancelled") }
			ast.Inspect(f, func(n ast.Node) bool {
				switch n := n.(type) {
				case *ast.Ident:
					if n.IsExported() && bad(n.Name) {
						t.Errorf("%s: exported name %s spells cancelled", fset.Position(n.Pos()), n.Name)
					}
				case *ast.GenDecl:
					if n.Tok != token.CONST {
						return true
					}
					ast.Inspect(n, func(m ast.Node) bool {
						if lit, ok := m.(*ast.BasicLit); ok && lit.Kind == token.STRING && bad(lit.Value) {
							t.Errorf("%s: constant value %s spells cancelled", fset.Position(lit.Pos()), lit.Value)
						}
						return true
					})
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatalf("%s: %v", dir, err)
		}
	}
}

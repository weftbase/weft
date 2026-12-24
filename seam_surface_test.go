package weft

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/weftbase/weft/internal/facadegen"
)

// removedSeams are the seams 0.27 deleted outright (no core/seam
// replacement): the dispatch seams, and the engine seams no engine
// called (core keeps their behaviour for its own tests only). None may
// come back on the public surface.
var removedSeams = []string{
	"AfterDispatch", "AfterDispatchFunc", "BeforeDispatch", "IdempotencyKeys", "ParkUnknown",
	"ApproveBy", "DenyBy", "ResumeOf", "KeptSteps", "UseModel", "ServeCall", "CurrentTools",
	"TapPanics", "SettingsOf", "RunSettings", "ParkRule",
}

// sharedNames are core/seam names that also name a different, public
// declaration of core: the user-facing option whose effect the seam
// reads back.
var sharedNames = map[string]bool{
	"ApprovalRuleTimeout": true, // core's option sets the bound; seam.ApprovalRuleTimeout(agent, tool) reads the resolved one
}

// The engine seams live in core/seam, never on the public surface: no
// exported top-level name of core or of the facades (this package, mw)
// is a core/seam name or a deleted dispatch seam; no exported method of
// core.Agent is a core/seam function that takes the agent; no exported
// method of core.ToolDef is a field of seam.Facts (ToolFacts reads
// them); RunResult carries no Park field (the run's park rule rides on
// Resume). Re-adding any of them fails here. The names are read from
// core/seam's source, so a seam added later is covered without an edit.
func TestNoSeamOnThePublicSurface(t *testing.T) {
	if _, err := os.Stat(filepath.Join("core", "go.mod")); err != nil {
		t.Skip("core/ is not beside this module (module cache?); the surface gate runs from the repository")
	}
	seam := parsePkg(t, filepath.Join("core", "seam"))
	forbidden := map[string]string{}
	decls, err := facadegen.Exported(filepath.Join("core", "seam"))
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range decls {
		if !sharedNames[d.Name] {
			forbidden[d.Name] = "core/seam." + d.Name
		}
	}
	for _, n := range removedSeams {
		forbidden[n] = "the deleted dispatch seam " + n
	}
	if len(decls) < 40 {
		t.Fatalf("core/seam exports %d names; the parse found too few to trust", len(decls))
	}
	for _, dir := range []string{"core", ".", filepath.Join("core", "mw"), "mw"} {
		got, err := facadegen.Exported(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range got {
			if what, ok := forbidden[d.Name]; ok {
				t.Errorf("%s exports %s %s: it is %s, which stays off the public surface", dir, d.Kind, d.Name, what)
			}
		}
	}

	// Methods: a core/seam function whose agent parameter is a
	// *core.Agent may not be an Agent method; a seam.Facts field may not
	// be a ToolDef method.
	agentFuncs := map[string]bool{}
	var facts []string
	for _, f := range seam {
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Recv != nil || !d.Name.IsExported() {
					continue
				}
				for _, p := range d.Type.Params.List {
					if star, ok := p.Type.(*ast.StarExpr); ok && exprString(star.X) == "core.Agent" {
						agentFuncs[d.Name.Name] = true
					}
				}
			case *ast.GenDecl:
				for _, s := range d.Specs {
					ts, ok := s.(*ast.TypeSpec)
					if !ok || ts.Name.Name != "Facts" {
						continue
					}
					st, ok := ts.Type.(*ast.StructType)
					if !ok {
						t.Fatal("seam.Facts is not a struct")
					}
					for _, fl := range st.Fields.List {
						for _, n := range fl.Names {
							facts = append(facts, n.Name)
						}
					}
				}
			}
		}
	}
	if len(agentFuncs) < 10 || len(facts) < 8 {
		t.Fatalf("read %d agent seams and %d Facts fields from core/seam; too few to trust", len(agentFuncs), len(facts))
	}
	methods, fields := members(parsePkg(t, "core"))
	for _, m := range methods["Agent"] {
		if agentFuncs[m] {
			t.Errorf("core.Agent has method %s: it is core/seam.%s, which stays off the public surface", m, m)
		}
	}
	for _, m := range methods["ToolDef"] {
		for _, f := range facts {
			if m == f {
				t.Errorf("core.ToolDef has method %s: it is a field of seam.Facts (seam.ToolFacts), which stays off the public surface", m)
			}
		}
	}
	for _, f := range fields["RunResult"] {
		if f == "Park" {
			t.Error("core.RunResult has field Park: the run's park rule is carried by Resume, off the public surface")
		}
	}
}

// parsePkg parses the non-test Go files of dir.
func parsePkg(t *testing.T, dir string) []*ast.File {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	var files []*ast.File
	for _, e := range entries {
		n := e.Name()
		if e.IsDir() || !strings.HasSuffix(n, ".go") || strings.HasSuffix(n, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(dir, n), nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, f)
	}
	return files
}

// members returns the exported methods and exported struct fields of
// each type declared in files, by type name.
func members(files []*ast.File) (methods, fields map[string][]string) {
	methods, fields = map[string][]string{}, map[string][]string{}
	for _, f := range files {
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil || !d.Name.IsExported() {
					continue
				}
				typ := d.Recv.List[0].Type
				if star, ok := typ.(*ast.StarExpr); ok {
					typ = star.X
				}
				if idx, ok := typ.(*ast.IndexExpr); ok {
					typ = idx.X
				}
				if id, ok := typ.(*ast.Ident); ok {
					methods[id.Name] = append(methods[id.Name], d.Name.Name)
				}
			case *ast.GenDecl:
				for _, s := range d.Specs {
					ts, ok := s.(*ast.TypeSpec)
					if !ok {
						continue
					}
					st, ok := ts.Type.(*ast.StructType)
					if !ok {
						continue
					}
					for _, fl := range st.Fields.List {
						for _, n := range fl.Names {
							if n.IsExported() {
								fields[ts.Name.Name] = append(fields[ts.Name.Name], n.Name)
							}
						}
					}
				}
			}
		}
	}
	return methods, fields
}

// exprString renders a selector expression such as core.Agent.
func exprString(e ast.Expr) string {
	if sel, ok := e.(*ast.SelectorExpr); ok {
		if id, ok := sel.X.(*ast.Ident); ok {
			return id.Name + "." + sel.Sel.Name
		}
	}
	if id, ok := e.(*ast.Ident); ok {
		return id.Name
	}
	return ""
}

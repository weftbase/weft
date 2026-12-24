package weft_test

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// docsPrelude declares the names the docs' snippets take as given (the
// agent, the session, the request a person decides, …). Each snippet
// becomes the body of its own function after it, so a snippet may
// redeclare any of them with :=.
const docsPrelude = `package docsblocks

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"time"

	weft "github.com/weftbase/weft"
	"github.com/weftbase/weft/eval"
	"github.com/weftbase/weft/prompt"
	"github.com/weftbase/weft/thread"
)

var (
	_ = time.Second
	_ = json.Valid
	_ = errors.Is
	_ = prompt.Load

	ctx        context.Context
	agent      *weft.Agent
	researcher *weft.Agent
	model      weft.Model
	cheap      weft.Model
	st         *thread.Storage
	s          *thread.Session
	turn       *thread.Turn
	res        thread.Result
	entryID    string
	callID     string
	secret     []byte
	hook       func(context.Context, *thread.Preparation) (thread.CompactionVerdict, error)
	kms        thread.KeySource
	prompts    fs.FS
	queue      interface{ Push(thread.SessionKey) }
	suite      eval.Suite
)
`

// docsImports are the packages docsPrelude and the docs' whole files
// import.
var docsImports = []string{
	"context", "embed", "encoding/json", "errors", "fmt", "io/fs", "log", "testing", "time",
	"github.com/weftbase/weft", "github.com/weftbase/weft/eval", "github.com/weftbase/weft/prompt",
	"github.com/weftbase/weft/thread", "github.com/weftbase/weft/wefttest",
}

// docsBlock is one fenced Go block of a doc, with the line its code
// starts on.
type docsBlock struct {
	file string
	line int
	code string
}

// TestDocsSessionsBlocksCompile type-checks the docs' Go snippets against
// the workspace: every ```go block of README's Sessions section, and
// every ```go block in README.md, AGENTS.md or
// docs/*.md whose fence line directly follows a `<!-- compile -->` line. A snippet is a
// function body; "{ … }" and a line holding only "…" stand for elided
// code, and unused names are fine (a snippet shows calls, not a whole
// program). A block that starts with "package" is a whole file; those of
// one doc are checked together, as one package. Any other type error
// fails, at the doc's own line.
func TestDocsSessionsBlocksCompile(t *testing.T) {
	var blocks []docsBlock
	readme := docsBlocks(t, "README.md", "## Sessions")
	if len(readme) == 0 {
		t.Fatal("README.md: no Go blocks in the Sessions section")
	}
	blocks = append(blocks, readme...)
	docs, err := filepath.Glob(filepath.Join("docs", "*.md"))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range append([]string{"README.md", "AGENTS.md"}, docs...) {
		blocks = append(blocks, docsBlocks(t, f, "")...)
	}

	var src strings.Builder
	src.WriteString(docsPrelude)
	fset := token.NewFileSet()
	programs := map[string][]*ast.File{} // by doc
	for i, b := range blocks {
		if strings.HasPrefix(b.code, "package ") {
			f, err := parser.ParseFile(fset, fmt.Sprintf("docsfile%d.go", i), fmt.Sprintf("//line %s:%d\n%s", b.file, b.line, b.code), parser.SkipObjectResolution)
			if err != nil {
				t.Fatalf("a file in the docs does not parse:\n%v", err)
			}
			programs[b.file] = append(programs[b.file], f)
			continue
		}
		code := strings.ReplaceAll(b.code, "{ … }", "{}")
		code = strings.ReplaceAll(code, "{ ... }", "{}")
		var body strings.Builder
		for _, l := range strings.SplitAfter(code, "\n") {
			if s := strings.TrimSpace(l); s == "…" || s == "..." {
				l = "\n"
			}
			body.WriteString(l)
		}
		fmt.Fprintf(&src, "\nfunc block%d() {\n//line %s:%d\n%s}\n", i, b.file, b.line, body.String())
	}

	f, err := parser.ParseFile(fset, "docsblocks.go", src.String(), parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("docs blocks do not parse:\n%v", err)
	}
	exports := exportData(t, docsImports)
	conf := types.Config{
		Importer: importer.ForCompiler(fset, "gc", func(path string) (io.ReadCloser, error) {
			file, ok := exports[path]
			if !ok {
				return nil, fmt.Errorf("no export data for %q", path)
			}
			return os.Open(file)
		}),
		Error: func(err error) {
			var te types.Error
			if errors.As(err, &te) && te.Soft {
				return // declared and not used, imported and not used
			}
			t.Error(err)
		},
	}
	_, _ = conf.Check("docsblocks", fset, []*ast.File{f}, nil)
	for doc, files := range programs {
		_, _ = conf.Check(doc, fset, files, nil)
	}
}

// docsBlocks returns file's ```go blocks: with a section heading, every
// block under it (up to the next "## " heading); without one, every block
// marked `<!-- compile -->`.
func docsBlocks(t *testing.T, file, section string) []docsBlock {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var (
		out              []docsBlock
		in, take, marked bool
		cur              *docsBlock
		n                int
	)
	in = section == ""
	sc := bufio.NewScanner(bytes.NewReader(data))
	for sc.Scan() {
		n++
		l := sc.Text()
		switch {
		case cur != nil && l == "```":
			out = append(out, *cur)
			cur = nil
		case cur != nil:
			cur.code += l + "\n"
		case section != "" && strings.HasPrefix(l, "## "):
			in = strings.HasPrefix(l, section)
		case l == "```go":
			take = (section != "" && in) || (section == "" && marked)
			if take {
				cur = &docsBlock{file: file, line: n + 1}
			}
		}
		marked = strings.TrimSpace(l) == "<!-- compile -->"
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if cur != nil {
		t.Fatalf("%s:%d: unterminated Go block", file, cur.line)
	}
	return out
}

// exportData maps every package pkgs need to its compiled export data,
// built by the go command (the build cache keeps it cheap).
func exportData(t *testing.T, pkgs []string) map[string]string {
	t.Helper()
	args := append([]string{"list", "-export", "-deps", "-f", "{{if .Export}}{{.ImportPath}}={{.Export}}{{end}}"}, pkgs...)
	cmd := exec.Command("go", args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list -export: %v\n%s", err, stderr.String())
	}
	m := map[string]string{}
	for _, l := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if path, file, ok := strings.Cut(l, "="); ok {
			m[path] = file
		}
	}
	return m
}

// TestDocsEvalsQuotesTheExample holds docs/evals.md to examples/evals: each
// of its Go and JSON blocks is a part of a file there, but for the
// indentation. A Go block marked `<!-- compile -->` is type-checked instead.
func TestDocsEvalsQuotesTheExample(t *testing.T) {
	flat := func(s string) string {
		var out strings.Builder
		for l := range strings.Lines(s) {
			out.WriteString(strings.TrimSpace(l) + "\n")
		}
		return out.String()
	}
	sources := map[string]string{}
	for lang, pattern := range map[string]string{"go": "examples/evals/*.go", "json": "examples/evals/evals/refund/*.json"} {
		files, err := filepath.Glob(pattern)
		if err != nil || len(files) == 0 {
			t.Fatalf("%s: %d files, %v", pattern, len(files), err)
		}
		for _, f := range files {
			b, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			sources[lang] += "\n" + flat(string(b))
		}
	}
	doc, err := os.ReadFile(filepath.Join("docs", "evals.md"))
	if err != nil {
		t.Fatal(err)
	}
	blocks := regexp.MustCompile("(?ms)^(<!-- compile -->\n)?```(go|json)\n(.*?)^```$").FindAllStringSubmatch(string(doc), -1)
	if len(blocks) < 10 {
		t.Fatalf("found %d blocks", len(blocks))
	}
	for _, b := range blocks {
		if b[1] == "" && !strings.Contains(sources[b[2]], "\n"+flat(b[3])) {
			t.Errorf("no file of examples/evals has this %s block of docs/evals.md:\n%s", b[2], b[3])
		}
	}
}

// TestUserCodeNamesNoJournalKinds keeps the journal package out of what
// users read and copy: the examples, the godoc examples, README.md,
// AGENTS.md and docs/*.md name record kinds and phases with thread's
// constants (thread.KindTurn, thread.PhaseEnd, …), never journal's.
// The ADRs record history and are not scanned.
func TestUserCodeNamesNoJournalKinds(t *testing.T) {
	files := []string{"README.md", "AGENTS.md"}
	for _, pattern := range []string{"docs/*.md", "example_test.go", "thread/example_*_test.go"} {
		m, err := filepath.Glob(pattern)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, m...)
	}
	for _, dir := range []string{"examples", "thread/examples", "mcp/examples"} {
		err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
			if err == nil && !d.IsDir() && (strings.HasSuffix(path, ".go") || strings.HasSuffix(path, ".md")) {
				files = append(files, path)
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(files) < 10 {
		t.Fatalf("scanned %d files: the globs find nothing", len(files))
	}
	bad := regexp.MustCompile(`\bjournal\.(Kind|Phase)[A-Z]\w*`)
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for i, line := range strings.Split(string(data), "\n") {
			if m := bad.FindString(line); m != "" {
				t.Errorf("%s:%d: %s: name thread.%s instead", f, i+1, m, strings.TrimPrefix(m, "journal."))
			}
		}
	}
}

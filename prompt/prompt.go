// Package prompt reads an agent's instructions from a file: a Markdown
// text with declared values, checked when it is read and rendered with
// the values of one run.
//
//	---
//	values:
//	  customer: string
//	  tone:
//	    type: string
//	    default: friendly
//	    description: how the agent speaks
//	---
//	You help {{.customer}}. Be {{.tone}} and short.
//
// The header between the two --- lines is optional and has one key,
// values. A value is a string, a number or a boolean; one without a
// default is required. Its name is an ASCII letter or _, then letters,
// digits and _, at most 64 in all. A default has its type as YAML reads it: the text
// no needs quotes. YAML comments hold notes. A model, a setting or a tool
// is Go code and is refused here, as is every other key.
//
// The text is Go's text/template, held to {{.name}}; {{if}}, {{else if}},
// {{else}} and {{end}}; eq, ne, and, or, not in a condition, with
// declared names and literals; comments; and the trim markers {{- and -}}.
// Everything else is refused when the file is read, a comparison of two
// types included. A value is put in exactly as it is and is never read as
// template code. A literal {{ is written {{"{{"}}.
//
// A file is UTF-8, of at most 256 KiB. Its version is a hash of what it
// says (Prompt.Version), so two files with the same text and values have
// the same one.
//
// Values may be personal data. No error of this package holds a value
// given to Render or Check; it names the value.
package prompt

import (
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"
	"text/template"
	"unicode/utf8"
)

const (
	maxText   = 256 << 10 // of a file, and of a rendered text
	maxValues = 64 << 10  // of the values given to one Render, as JSON
)

// Prompt is one prompt file, read and checked by Load or Parse. It never
// changes and is safe for concurrent use.
type Prompt struct {
	name     string
	version  string
	text     string // the canonical text: what the version counts and Render runs
	values   []Value
	defaults map[string]any // in the engine's form (Value.convert)
	tmpl     *template.Template
}

// Load reads and checks one prompt file. path ends in .md; the rest of its
// base name is the prompt's name. An error names the file, the line and
// the reason; a file that cannot be read keeps fsys's error (errors.Is
// with fs.ErrNotExist).
func Load(fsys fs.FS, path string) (*Prompt, error) {
	name, err := nameOf(path)
	if err != nil {
		return nil, err
	}
	source, err := fs.ReadFile(fsys, path)
	if err != nil {
		return nil, fmt.Errorf("prompt: %s: %w", path, err)
	}
	return read(path, name, source)
}

func nameOf(file string) (string, error) {
	name, ok := strings.CutSuffix(path.Base(file), ".md")
	if !ok {
		return "", fmt.Errorf("prompt: %s: a prompt file ends in .md", file)
	}
	return name, nil
}

// Parse checks a prompt held in memory; source is what the file would
// hold. name follows the rule for an agent's name: 1 to 64 letters,
// digits, '.', '_', ':' and '-', the first a letter or a digit. An error
// names the prompt, the line and the reason.
func Parse(name string, source []byte) (*Prompt, error) { return read(name, name, source) }

// Name returns the prompt's name: the file's base name without .md.
func (p *Prompt) Name() string { return p.name }

// Version returns the id of what the prompt says: "p1:" and the SHA-256 of
// its text and its declared values in hex. The name, descriptions, YAML
// comments, the order of the values, the kind of line ends, and blank
// lines around the text do not count.
func (p *Prompt) Version() string { return p.version }

// Values returns the declared values in the order of the file. The slice
// is the caller's.
func (p *Prompt) Values() []Value { return slices.Clone(p.values) }

// Render returns the text with values in it. A declared value that is not
// given takes its default.
//
// It refuses a missing required value, a name that is not declared, a
// value Check refuses, more than 64 KiB of given values (as JSON), and a
// text over 256 KiB. The error names every missing, undeclared or refused
// value and never prints one.
//
// Passed to weft.Instructions, the text is like any other: the run's trace
// holds a plain hash of it (weft.instructions.hash), also with content off,
// so who reads the trace can test a guess of a value. thread.Instructions
// records the prompt's name and version instead.
func (p *Prompt) Render(values map[string]any) (string, error) {
	if p.tmpl == nil {
		return "", errors.New("prompt: this Prompt was not made by Load or Parse")
	}
	var problems []string
	for name := range values {
		if !p.declares(name) {
			problems = append(problems, fmt.Sprintf("value %q is not declared", name))
		}
	}
	slices.Sort(problems)

	data := make(map[string]any, len(p.values))
	size := len("{}")
	for _, v := range p.values {
		given, ok := values[v.Name]
		if !ok {
			if data[v.Name], ok = p.defaults[v.Name]; !ok {
				problems = append(problems, fmt.Sprintf("value %q is missing", v.Name))
			}
			continue
		}
		x, err := v.convert(given)
		if err != nil {
			problems = append(problems, err.Error())
			continue
		}
		data[v.Name] = x
		if size > len("{}") {
			size += len(",")
		}
		size += len(appendString(nil, v.Name)) + len(":") + len(appendValue(nil, x))
	}
	if len(problems) > 0 {
		return "", fmt.Errorf("prompt: %s: %s", p.name, strings.Join(problems, "; "))
	}
	if size > maxValues {
		return "", fmt.Errorf("prompt: %s: the values are over the limit of 64 KiB as JSON", p.name)
	}

	var out limited
	if err := p.tmpl.Execute(&out, data); err != nil {
		if errors.Is(err, errTooLong) {
			return "", fmt.Errorf("prompt: %s: the text is over the limit of 256 KiB", p.name)
		}
		// The checks at load leave no other error. The engine's words could
		// hold a value, so they are not passed on.
		return "", fmt.Errorf("prompt: %s: the text could not be rendered", p.name)
	}
	return out.text.String(), nil
}

func (p *Prompt) declares(name string) bool {
	return slices.ContainsFunc(p.values, func(v Value) bool { return v.Name == name })
}

var errTooLong = errors.New("too long")

// limited keeps at most maxText bytes and fails the write that goes over.
type limited struct{ text strings.Builder }

func (l *limited) Write(b []byte) (int, error) {
	if l.text.Len()+len(b) > maxText {
		return 0, errTooLong
	}
	return l.text.Write(b)
}

// Value is the declaration of one value of a prompt.
type Value struct {
	Name string
	// Type is "string", "number" or "boolean".
	Type string
	// Default is used when the value is not given: a string, a float64 or a
	// bool, as Type says. nil means the value is required.
	Default any
	// Description is a note for the people who fill in the value.
	Description string
}

// Check reports whether given can be the value: nil when it can, else an
// error that names the value and the reason and never prints given.
//
// A string is a Go string of valid UTF-8. A number is any Go integer or
// float type or a json.Number, and finite; a Go integer, and a json.Number
// of digits only, is at most 2^53 in size. A boolean is a bool. Nothing is
// converted, and a type of your own (type Plan string) is refused: pass
// string(plan). nil is no value.
func (v Value) Check(given any) error {
	_, err := v.convert(given)
	return err
}

// convert returns given in the engine's form: a string, a number or a bool.
func (v Value) convert(given any) (any, error) {
	refuse := func(reason string) (any, error) { return nil, fmt.Errorf("value %q %s", v.Name, reason) }
	switch v.Type {
	case "string":
		if s, ok := given.(string); ok {
			if !utf8.ValidString(s) {
				return refuse("is not valid UTF-8")
			}
			return s, nil
		}
	case "boolean":
		if b, ok := given.(bool); ok {
			return b, nil
		}
	case "number":
		f, isNumber, reason := toNumber(given)
		if reason != "" {
			return refuse(reason)
		}
		if isNumber {
			return number(f), nil
		}
	default:
		return refuse(fmt.Sprintf("has the unknown type %q", v.Type))
	}
	got := "nil"
	if given != nil {
		got = fmt.Sprintf("%T", given)
	}
	return refuse("must be a " + v.Type + ", got " + got)
}

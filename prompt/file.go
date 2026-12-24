package prompt

import (
	"cmp"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"go.yaml.in/yaml/v4"

	"github.com/weftbase/weft/journal"
)

// file is a prompt file being read. at makes its errors: they name the
// file as the caller knows it and a line of the file, counted from 1.
type file string

func (f file) at(line int, format string, args ...any) error {
	return fmt.Errorf("prompt: %s:%d: %s", string(f), max(line, 1), fmt.Sprintf(format, args...))
}

func read(where, name string, source []byte) (*Prompt, error) {
	f := file(where)
	if journal.ValidAgentName(name) != nil {
		return nil, fmt.Errorf("prompt: %s: the name %q is refused: use 1 to %d letters, digits, '.', '_', ':' and '-', the first a letter or a digit", where, name, journal.MaxAgentNameBytes)
	}
	// The limit also bounds how deep a text can nest: the readers recurse.
	if len(source) > maxText {
		return nil, fmt.Errorf("prompt: %s: the file is over the limit of 256 KiB", where)
	}
	for i, line := range strings.Split(string(source), "\n") {
		if !utf8.ValidString(line) {
			return nil, f.at(i+1, "not valid UTF-8")
		}
	}
	src := strings.TrimPrefix(string(source), "\ufeff")
	src = strings.NewReplacer("\r\n", "\n", "\r", "\n").Replace(src)

	header, text, line, err := f.split(src)
	if err != nil {
		return nil, err
	}
	// The canonical text: no space, tab or line end at its end, and no line
	// at its start that is empty or holds only spaces and tabs. line is the
	// file's line where it starts.
	text = strings.TrimRight(text, " \t\n")
	blank := text[:len(text)-len(strings.TrimLeft(text, " \t\n"))]
	text = text[strings.LastIndexByte(blank, '\n')+1:]
	line += strings.Count(blank, "\n")

	p := &Prompt{name: name, text: text, defaults: map[string]any{}}
	if p.values, err = f.header(header); err != nil {
		return nil, err
	}
	for _, v := range p.values {
		if v.Default != nil {
			if p.defaults[v.Name], err = v.convert(v.Default); err != nil {
				return nil, fmt.Errorf("prompt: %s: %w", where, err)
			}
		}
	}
	if p.tmpl, err = f.template(text, line, p.values); err != nil {
		return nil, err
	}
	p.version = versionOf(text, p.values)
	return p, nil
}

// split cuts src into the lines between the two --- lines and the text
// after them; line is where that text starts. The header starts on line 1,
// so its first line is line 2.
func (f file) split(src string) (header []string, text string, line int, err error) {
	fence := func(s string) bool { return strings.TrimRight(s, " \t") == "---" }
	lines := strings.Split(src, "\n")
	if !fence(lines[0]) {
		// A header one line too low, or indented, would reach the model as text.
		i := slices.IndexFunc(lines, func(s string) bool { return strings.TrimSpace(s) != "" })
		if i >= 0 && strings.TrimSpace(lines[i]) == "---" {
			return nil, "", 0, f.at(i+1, "a header starts on the first line, with --- and no space before it; a text that starts with --- needs an empty header (two lines ---) before it")
		}
		return nil, src, 1, nil
	}
	end := slices.IndexFunc(lines[1:], fence)
	if end < 0 {
		return nil, "", 0, f.at(1, "the header is not closed: the second line --- is missing")
	}
	return lines[1 : 1+end], strings.Join(lines[end+2:], "\n"), end + 3, nil
}

// header reads the declared values.
func (f file) header(lines []string) ([]Value, error) {
	empty := true
	for i, l := range lines {
		t := strings.TrimSpace(l)
		empty = empty && (t == "" || t[0] == '#')
		if at := strings.IndexFunc(l, hidden); at >= 0 {
			r, _ := utf8.DecodeRuneInString(l[at:])
			return nil, f.at(i+2, "the character U+%04X is not allowed in the header; write it as an escape in double quotes", r)
		}
		// The marks that end a YAML document or start another one.
		if (strings.HasPrefix(l, "...") || strings.HasPrefix(l, "---")) && (len(l) == 3 || l[3] == ' ' || l[3] == '\t') {
			return nil, f.at(i+2, "the header holds one YAML document")
		}
	}
	if empty {
		return nil, nil
	}
	var doc yaml.Node
	// The empty first line stands for the --- line, so that YAML's line
	// numbers are the file's. The last line keeps its end: a text written
	// with | has it.
	if err := yaml.Load([]byte("\n"+strings.Join(lines, "\n")+"\n"), &doc); err != nil {
		line, reason := 1, err.Error()
		if e := (*yaml.LoadError)(nil); errors.As(err, &e) {
			line, reason = e.Mark.Line, e.Message
			// An unclosed quote is seen at the end of the header.
			if from := e.ContextMark.Line; from > 0 && from != line {
				reason += fmt.Sprintf(" (%s, from line %d)", e.ContextMsg, from)
			}
		}
		return nil, f.at(line, "the header is not valid YAML: %s", strings.TrimPrefix(reason, "yaml: "))
	}
	if len(doc.Content) != 1 {
		return nil, f.at(2, "the header holds one YAML document")
	}
	var values []Value
	err := f.each(doc.Content[0], "the header must be values: and the declared values", func(k, v *yaml.Node) (err error) {
		switch k.Value {
		case "values":
			values, err = f.values(v)
			return err
		case "model", "config", "settings", "tools", "output":
			return f.at(k.Line, "%q is not allowed: a prompt file holds only text and values; set it in Go code", k.Value)
		}
		return f.at(k.Line, `unknown key %q: the only header key is "values"`, k.Value)
	})
	return values, err
}

// hidden reports a character YAML refuses or takes for the end of a line.
// U+2028 and U+2029 would end a comment, so that what follows it counts.
func hidden(r rune) bool {
	switch r {
	case '\t':
		return false
	case '\u2028', '\u2029', '\ufeff', '\ufffe', '\uffff':
		return true
	}
	return unicode.IsControl(r)
}

// plain refuses what makes one YAML text read in two ways.
func (f file) plain(n *yaml.Node) error {
	if n.Kind == yaml.AliasNode || n.Anchor != "" || n.Style&yaml.TaggedStyle != 0 || n.Tag == "!" {
		return f.at(n.Line, "anchors, aliases and tags are not allowed")
	}
	return nil
}

// each calls fn for every key of the mapping n and refuses a repeated key.
func (f file) each(n *yaml.Node, want string, fn func(k, v *yaml.Node) error) error {
	if err := f.plain(n); err != nil {
		return err
	}
	if n.Kind != yaml.MappingNode {
		return f.at(n.Line, "%s", want)
	}
	seen := map[string]bool{}
	for i := 0; i+1 < len(n.Content); i += 2 {
		k, v := n.Content[i], n.Content[i+1]
		if err := cmp.Or(f.plain(k), f.plain(v)); err != nil {
			return err
		}
		if k.Kind != yaml.ScalarNode {
			return f.at(k.Line, "a key must be a plain word")
		}
		if seen[k.Value] {
			return f.at(k.Line, "%q is given twice", k.Value)
		}
		seen[k.Value] = true
		if err := fn(k, v); err != nil {
			return err
		}
	}
	return nil
}

func (f file) values(n *yaml.Node) ([]Value, error) {
	var values []Value
	if f.plain(n) == nil && n.ShortTag() == "!!null" { // all of them commented out
		return nil, nil
	}
	err := f.each(n, `"values" must be a list of name: type`, func(k, n *yaml.Node) error {
		if !validValueName(k.Value) {
			return f.at(k.Line, "value name %q is refused: use a letter from a to z or _, then such letters, digits and _, at most %d", k.Value, maxValueName)
		}
		v, err := f.value(k, n)
		values = append(values, v)
		return err
	})
	return values, err
}

const maxValueName = 64

var valueName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func validValueName(s string) bool { return len(s) <= maxValueName && valueName.MatchString(s) }

func (f file) value(k, n *yaml.Node) (Value, error) {
	v := Value{Name: k.Value}
	if n.Kind == yaml.ScalarNode {
		return v, f.setType(&v, k.Line, n)
	}
	var typ, def *yaml.Node
	err := f.each(n, fmt.Sprintf("value %q must be a type, or have the keys type, default and description", v.Name), func(key, n *yaml.Node) error {
		switch key.Value {
		case "type":
			typ = n
		case "default":
			def = n
		case "description":
			if !isText(n) {
				return f.at(n.Line, "value %q: the description must be text; put it in quotes", v.Name)
			}
			v.Description = n.Value
		default:
			return f.at(key.Line, "value %q has the unknown key %q: use type, default and description", v.Name, key.Value)
		}
		return nil
	})
	if err != nil {
		return v, err
	}
	if typ == nil {
		return v, f.at(k.Line, "value %q has no type", v.Name)
	}
	if err := f.setType(&v, k.Line, typ); err != nil || def == nil {
		return v, err
	}
	var reason string
	if v.Default, reason = readDefault(v.Type, def); reason != "" {
		return v, f.at(def.Line, "the default of value %q %s", v.Name, reason)
	}
	return v, nil
}

func (f file) setType(v *Value, line int, n *yaml.Node) error {
	switch {
	case n.Kind != yaml.ScalarNode:
		return f.at(n.Line, "value %q: the type must be string, number or boolean", v.Name)
	case n.ShortTag() == "!!null":
		return f.at(line, "value %q has no type", v.Name)
	case n.Value != "string" && n.Value != "number" && n.Value != "boolean":
		return f.at(n.Line, "value %q has the unknown type %q: use string, number or boolean", v.Name, n.Value)
	}
	v.Type = n.Value
	return nil
}

// yamlBoolean are the words older YAML readers take for a boolean.
var yamlBoolean = regexp.MustCompile(`^(?i:y|n|yes|no|on|off|true|false)$`)

const quotedStyle = yaml.DoubleQuotedStyle | yaml.SingleQuotedStyle | yaml.LiteralStyle | yaml.FoldedStyle

// isText reports whether every YAML reader takes n for a text.
func isText(n *yaml.Node) bool {
	return n.Kind == yaml.ScalarNode &&
		(n.Style&quotedStyle != 0 || n.ShortTag() == "!!str" && !yamlBoolean.MatchString(n.Value) && !jsonNumber.MatchString(n.Value))
}

// readDefault returns the default n, of the type typ, or why it is refused.
func readDefault(typ string, n *yaml.Node) (def any, reason string) {
	scalar := n.Kind == yaml.ScalarNode
	switch typ {
	case "string":
		switch {
		case !scalar:
			return nil, "must be a string"
		case !isText(n):
			return nil, "must be a string, and YAML reads something else here: put it in quotes"
		}
		return n.Value, ""
	case "number":
		if scalar && n.Style&quotedStyle == 0 {
			if f, ok, reason := parseNumber(n.Value); ok {
				if reason != "" {
					return nil, reason
				}
				return f, ""
			}
		}
		return nil, "must be a number, written like 1250 or 9.5 and without quotes"
	default:
		if scalar && n.Style&quotedStyle == 0 && n.ShortTag() == "!!bool" {
			return n.Value[0] == 't' || n.Value[0] == 'T', ""
		}
		return nil, "must be true or false, without quotes"
	}
}

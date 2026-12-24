package prompt

import (
	"errors"
	"regexp"
	"strconv"
	"strings"
	"text/template"
	"text/template/parse"
	"unicode/utf8"
)

const allowed = "a prompt allows only {{.name}}, {{if}} with eq, ne, and, or and not, and comments"

// funcs replaces the engine's eq and ne: its own refuse a number that is a
// float64 beside the literal 3. The checker lets only values of one type
// reach them, so a comparison cannot fail.
var funcs = template.FuncMap{
	"eq": func(a any, b ...any) bool {
		for _, x := range b {
			if same(a, x) {
				return true
			}
		}
		return false
	},
	"ne": func(a, b any) bool { return !same(a, b) },
}

func same(a, b any) bool { return operandOf(a) == operandOf(b) }

// operandOf gives a number literal, which the engine passes as a float64
// (checker.operand), the type a number value has.
func operandOf(v any) any {
	if f, ok := v.(float64); ok {
		return number(f)
	}
	return v
}

// template reads text, which starts on the given line of the file, and
// checks every node of it against the short list of what a prompt may hold.
func (f file) template(text string, line int, values []Value) (*template.Template, error) {
	c := checker{f: f, text: text, line: line, types: map[string]string{}}
	for _, v := range values {
		c.types[v.Name] = v.Type
	}
	// A {{define}} leaves no node: it only adds a tree, and one with the
	// name of the text itself would vanish. No name in the text is as long
	// as this one.
	name := strings.Repeat("p", len(text)+1)
	tree := parse.New(name)
	tree.Mode = parse.SkipFuncCheck // the checker names an unknown function better
	trees := map[string]*parse.Tree{}
	if _, err := tree.Parse(text, "", "", trees); err != nil {
		return nil, c.syntax(name, err)
	}
	first := parse.Pos(len(text))
	for n, t := range trees {
		if n != name && t.Root != nil {
			first = min(first, t.Root.Pos)
		}
	}
	if len(trees) > 1 {
		return nil, c.refuse(first, `"define" and "block" are not allowed: %s`, allowed)
	}
	if err := c.list(tree.Root); err != nil {
		return nil, err
	}
	if parse.IsEmptyTree(tree.Root) { // nothing, or only comments
		return nil, errors.New("prompt: " + string(f) + ": the file has no text")
	}
	return template.New("prompt").Funcs(funcs).AddParseTree("prompt", tree)
}

type checker struct {
	f     file
	text  string
	line  int
	types map[string]string // the declared values
}

func (c *checker) refuse(pos parse.Pos, format string, args ...any) error {
	at := min(int(pos), len(c.text))
	return c.f.at(c.line+strings.Count(c.text[:at], "\n"), format, args...)
}

// syntax gives an error of the parser the file's name and line. The parser
// writes "template: name:line: reason", and may name a second line.
func (c *checker) syntax(name string, err error) error {
	parts := strings.Split(err.Error(), name+":")
	for i, s := range parts[1:] {
		digits := len(s) - len(strings.TrimLeft(s, "0123456789"))
		n, _ := strconv.Atoi(s[:digits])
		parts[i+1] = strconv.Itoa(c.line+n-1) + s[digits:]
	}
	line, reason, _ := strings.Cut(strings.Join(parts[1:], string(c.f)+":"), ": ")
	switch {
	case reason == "unexpected EOF":
		reason = "an {{end}} is missing: every {{if}} needs one, and {{if}} is the only block a prompt allows"
	case strings.HasPrefix(reason, `bad number syntax: "-`) && noSpace.MatchString(c.text):
		reason += ": a space is needed after {{-"
	default:
		reason += ` (a literal {{ is written {{"{{"}})`
	}
	return errors.New("prompt: " + string(c.f) + ":" + line + ": " + reason)
}

// noSpace finds a trim marker that the parser reads as a minus sign.
var noSpace = regexp.MustCompile(`\{\{-[^\s]`)

func (c *checker) list(l *parse.ListNode) error {
	if l == nil {
		return nil
	}
	for _, n := range l.Nodes {
		if err := c.node(n); err != nil {
			return err
		}
	}
	return nil
}

func (c *checker) node(n parse.Node) error {
	switch n := n.(type) {
	case *parse.TextNode:
		return nil
	case *parse.ActionNode:
		return c.action(n.Pipe)
	case *parse.IfNode:
		if _, err := c.condition(n.Pipe); err != nil {
			return err
		}
		if err := c.list(n.List); err != nil {
			return err
		}
		return c.list(n.ElseList)
	case *parse.RangeNode:
		return c.refuse(n.Pos, `"range" is not allowed: %s`, allowed)
	case *parse.WithNode:
		return c.refuse(n.Pos, `"with" is not allowed: %s`, allowed)
	case *parse.TemplateNode:
		return c.refuse(n.Pos, `"template" and "block" are not allowed: %s`, allowed)
	}
	return c.refuse(n.Position(), "%s", allowed)
}

// command returns the one command of p: no variable is set and nothing is
// piped.
func (c *checker) command(p *parse.PipeNode) ([]parse.Node, error) {
	if len(p.Decl) > 0 || len(p.Cmds) != 1 || len(p.Cmds[0].Args) == 0 {
		return nil, c.refuse(p.Pos, "no variable and no pipe: %s", allowed)
	}
	return p.Cmds[0].Args, nil
}

// action checks what is printed: one value, or a text literal.
func (c *checker) action(p *parse.PipeNode) error {
	args, err := c.command(p)
	if err != nil {
		return err
	}
	switch n := args[0].(type) {
	case *parse.IdentifierNode:
		return c.word(n, len(args) == 1)
	case *parse.FieldNode, *parse.StringNode:
		if len(args) == 1 {
			_, err := c.operand(n)
			return err
		}
	}
	return c.refuse(p.Pos, "%s", allowed)
}

// mixed is the type of an and/or over two types: it is true or false in a
// condition, and cannot be compared.
const mixed = "mixed"

// condition checks an expression of {{if}} and returns its type.
func (c *checker) condition(p *parse.PipeNode) (string, error) {
	args, err := c.command(p)
	if err != nil {
		return "", err
	}
	fn, ok := args[0].(*parse.IdentifierNode)
	if !ok {
		if len(args) > 1 {
			return "", c.refuse(p.Pos, "%s", allowed)
		}
		return c.operand(args[0])
	}
	args = args[1:]
	takes := ""
	switch fn.Ident {
	case "eq":
		if len(args) < 2 {
			takes = "two or more operands"
		}
	case "ne":
		if len(args) != 2 {
			takes = "two operands"
		}
	case "not":
		if len(args) != 1 {
			takes = "one operand"
		}
	case "and", "or":
		if len(args) < 1 {
			takes = "one or more operands"
		}
	default:
		return "", c.word(fn, len(args) == 0)
	}
	if takes != "" {
		return "", c.refuse(fn.Pos, "%q takes %s", fn.Ident, takes)
	}
	common := ""
	for _, a := range args {
		t, err := c.operand(a)
		if err != nil {
			return "", err
		}
		if common != "" && t != common {
			t = mixed
		}
		common = t
	}
	switch fn.Ident {
	case "and", "or":
		return common, nil // the engine returns one of the operands
	case "eq", "ne":
		if common == mixed {
			return "", c.refuse(fn.Pos, "values of different types cannot be compared: %q needs operands of one type", fn.Ident)
		}
	}
	return "boolean", nil
}

// operand checks one name, literal or expression in parentheses and
// returns its type.
func (c *checker) operand(n parse.Node) (string, error) {
	switch n := n.(type) {
	case *parse.FieldNode:
		if len(n.Ident) != 1 {
			return "", c.refuse(n.Pos, "a value has no fields: %s", allowed)
		}
		t, ok := c.types[n.Ident[0]]
		if !ok {
			return "", c.refuse(n.Pos, "value %q is not declared in the header", n.Ident[0])
		}
		return t, nil
	case *parse.StringNode:
		if !utf8.ValidString(n.Text) {
			return "", c.refuse(n.Pos, "a text in quotes is not valid UTF-8")
		}
		return "string", nil
	case *parse.NumberNode:
		_, ok, reason := parseNumber(n.Text)
		if !ok {
			reason = "is not allowed: write a number like 1250 or 9.5"
		}
		if reason != "" {
			return "", c.refuse(n.Pos, "%s %s", n.Text, reason)
		}
		// The engine passes digits alone as an int, which has 32 bits on some
		// machines. With an exponent it passes a float64.
		if !strings.ContainsAny(n.Text, ".eE") {
			n.Text += "e0"
		}
		return "number", nil
	case *parse.BoolNode:
		return "boolean", nil
	case *parse.PipeNode:
		return c.condition(n)
	case *parse.IdentifierNode:
		return "", c.word(n, true)
	}
	return "", c.refuse(n.Position(), "%s", allowed)
}

// word refuses a word without a dot: a value whose dot was forgotten when
// it stands alone, else a function.
func (c *checker) word(n *parse.IdentifierNode, alone bool) error {
	switch n.Ident {
	case "eq", "ne", "and", "or", "not":
		return c.refuse(n.Pos, "%q belongs in a condition: %s", n.Ident, allowed)
	case "html", "js", "urlquery", "print", "printf", "println", "len", "index", "slice", "call", "lt", "le", "gt", "ge":
		alone = false
	}
	if alone {
		return c.refuse(n.Pos, "write {{.%s}}, with a dot", n.Ident)
	}
	return c.refuse(n.Pos, "%q is not allowed: %s", n.Ident, allowed)
}

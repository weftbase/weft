package core

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
)

// checkArgs refuses arguments two readers can read differently, an error
// wrapping ErrInvalidToolInput that names the key: an approval rule, a
// session grant, a person and the tool each decode them on their own, and
// encoding/json takes PATH for path and keeps the last of a key written
// twice where another decoder does not. Refused are, in any object, a key
// written twice; where def's input schema declares properties, a key that
// is one of them but for its case; and anything after the arguments. It
// is asked before the approval rule, the approval boundary and the
// handler, of every tool alike, a RawTool's by its schema. The keys of an
// object the schema leaves open may differ by case alone.
//
// Arguments that are not one JSON value at all are left to the tool's own
// decode. A top-level string is what a durable session keeps of such
// arguments (weft/thread), so its text is read as the arguments were.
//
// The schema is read as Schema holds it: a level it describes in keywords
// that type has no field for ($ref, oneOf, …) declares nothing here.
func checkArgs(def *ToolDef, args json.RawMessage) error {
	if def == nil || plainArgs(def.InputSchema, args) {
		return nil
	}
	return checkArgTokens(def, args)
}

// maxPlainKeys and maxPlainDepth bound plainArgs: the keys of one object it
// compares with each other, and how deep it follows them.
const (
	maxPlainKeys  = 16
	maxPlainDepth = 32
)

// plainArgs reports whether checkArgTokens has nothing to refuse, for the
// arguments almost every call has: one JSON object in which every key is
// plain ASCII with no escape, written once, and declared where the schema
// declares any. It allocates nothing. false says nothing: the arguments
// are then read token by token.
func plainArgs(schema *Schema, args []byte) bool {
	if !json.Valid(args) {
		return false
	}
	p := plainScan{b: args}
	return p.skip() == '{' && p.value(schema, 0)
}

// plainScan walks JSON that is known to be valid.
type plainScan struct {
	b []byte
	i int
}

// skip passes white space and gives the byte it stops at, 0 at the end.
func (p *plainScan) skip() byte {
	for ; p.i < len(p.b); p.i++ {
		switch c := p.b[p.i]; c {
		case ' ', '\t', '\r', '\n':
		default:
			return c
		}
	}
	return 0
}

// value walks the value that starts at the scan's place, which s describes
// (nil: nothing known), and reports whether every key in it is plain.
func (p *plainScan) value(s *Schema, depth int) bool {
	if depth > maxPlainDepth {
		return false
	}
	switch p.skip() {
	case '{':
		var keys [maxPlainKeys][]byte
		n := 0
		for p.i++; ; p.i++ {
			switch p.skip() {
			case '}':
				p.i++
				return true
			case ',':
				continue
			}
			p.i++ // the key's quote
			start := p.i
			for ; p.b[p.i] != '"'; p.i++ {
				if c := p.b[p.i]; c == '\\' || c >= 0x80 {
					return false
				}
			}
			key := p.b[start:p.i]
			p.i++
			if n == len(keys) || slices.ContainsFunc(keys[:n], func(k []byte) bool { return bytes.Equal(k, key) }) {
				return false
			}
			keys[n] = key
			n++
			var child *Schema
			if s != nil {
				declared := false
				if child, declared = s.Properties[string(key)]; !declared {
					if len(s.Properties) > 0 {
						return false // another key in another case?
					}
					child = s.AdditionalProperties
				}
			}
			p.skip()
			p.i++ // the colon
			if !p.value(child, depth+1) {
				return false
			}
			p.i-- // the loop goes on at the byte after the value
		}
	case '[':
		var items *Schema
		if s != nil {
			items = s.Items
		}
		for p.i++; ; {
			switch p.skip() {
			case ']':
				p.i++
				return true
			case ',':
				p.i++
			default:
				if !p.value(items, depth+1) {
					return false
				}
			}
		}
	case '"':
		for p.i++; p.b[p.i] != '"'; p.i++ {
			if p.b[p.i] == '\\' {
				p.i++
			}
		}
		p.i++
	default: // a number, true, false or null
		for p.i < len(p.b) && !bytes.ContainsRune([]byte(",]} \t\r\n"), rune(p.b[p.i])) {
			p.i++
		}
	}
	return true
}

// checkArgTokens is checkArgs for any arguments.
func checkArgTokens(def *ToolDef, args json.RawMessage) error {
	// One frame per open object or array.
	type frame struct {
		schema *Schema         // of this object or array; nil: nothing known
		keys   map[string]bool // the keys an object has shown; nil for an array
		key    string          // the object's key whose value is next
		isKey  bool            // the next string is a key
	}
	refuse := func(kind, format string, a ...any) error {
		return invalidInput(def.Name, fmt.Sprintf(format, a...), kind)
	}
	var stack []frame
	// value is the schema of the value that starts now.
	value := func() *Schema {
		if len(stack) == 0 {
			return def.InputSchema
		}
		f := &stack[len(stack)-1]
		if f.schema == nil {
			return nil
		}
		if f.keys == nil {
			return f.schema.Items
		}
		if p, ok := f.schema.Properties[f.key]; ok {
			return p
		}
		return f.schema.AdditionalProperties
	}
	dec := json.NewDecoder(bytes.NewReader(args))
	dec.UseNumber()
	for {
		tok, err := dec.Token()
		if err != nil {
			return nil // empty, or not JSON: the tool's decode says so
		}
		if s, ok := tok.(string); ok && len(stack) > 0 && stack[len(stack)-1].isKey {
			f := &stack[len(stack)-1]
			if f.keys[s] {
				return refuse(inputErrorSyntax, "key %q appears twice in one object: send each key once", s)
			}
			if want, ok := otherCase(f.schema, s); ok {
				return refuse(inputErrorSchema, "unknown key %q: the schema declares %q, and keys are case-sensitive", s, want)
			}
			f.keys[s], f.key, f.isKey = true, s, false
			continue
		}
		switch tok {
		case json.Delim('{'):
			stack = append(stack, frame{schema: value(), keys: map[string]bool{}, isKey: true})
			continue
		case json.Delim('['):
			stack = append(stack, frame{schema: value()})
			continue
		case json.Delim('}'), json.Delim(']'):
			stack = stack[:len(stack)-1]
		}
		// A value ended.
		if n := len(stack); n > 0 {
			stack[n-1].isKey = stack[n-1].keys != nil
			continue
		}
		if _, err := dec.Token(); !errors.Is(err, io.EOF) {
			return refuse(inputErrorSyntax, "trailing data after the JSON arguments")
		}
		if s, ok := tok.(string); ok && strings.HasPrefix(strings.TrimSpace(s), "{") {
			return checkArgTokens(def, json.RawMessage(s))
		}
		return nil
	}
}

// otherCase finds the property of s that key is but for its case, as
// encoding/json folds it; none when s declares key itself.
func otherCase(s *Schema, key string) (string, bool) {
	if s == nil {
		return "", false
	}
	if _, ok := s.Properties[key]; ok {
		return "", false
	}
	found, ok := "", false
	for name := range s.Properties {
		if strings.EqualFold(name, key) && (!ok || name < found) {
			found, ok = name, true
		}
	}
	return found, ok
}

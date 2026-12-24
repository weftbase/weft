package core

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	if def == nil {
		return nil
	}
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
			return checkArgs(def, json.RawMessage(s))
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

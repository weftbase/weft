package adapterkit

import (
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"sync"

	"github.com/weftbase/weft/core"
)

// ToolCache keeps a Model's converted tools from one request to the next:
// a run sends the same set at every step. It holds the tools of the last
// request that had any and nothing older, so a ToolSource that makes new
// tools at every step leaves nothing behind. A tool is known by what it says
// (name, description, schema), not by its pointer: one changed in place
// converts again. The zero value is ready; safe for concurrent use.
//
// What Convert gives is shared between requests: nobody may write to
// anything it points at.
type ToolCache[T any] struct {
	mu   sync.Mutex
	last map[toolKey]T
}

type toolKey struct{ name, description, schema string }

// Convert is convert of every tool, in order.
func (c *ToolCache[T]) Convert(tools []*core.ToolDef, convert func(*core.ToolDef) T) []T {
	if len(tools) == 0 {
		return nil
	}
	c.mu.Lock()
	last := c.last
	c.mu.Unlock()
	out := make([]T, 0, len(tools))
	now := make(map[toolKey]T, len(tools))
	var buf []byte
	for _, t := range tools {
		key := toolKey{name: t.Name, description: t.Description}
		if t.InputSchema != nil {
			b, err := json.Marshal(t.InputSchema)
			// A parsed schema keeps its JSON when a field changes, and the
			// converters read fields too.
			ok := err == nil // see SchemaMap
			if ok {
				buf, ok = appendFields(append(append(buf[:0], b...), '\n'), t.InputSchema, maxDepth)
			}
			if !ok {
				out = append(out, convert(t))
				continue
			}
			key.schema = string(buf)
		}
		v, ok := last[key]
		if !ok {
			v = convert(t)
		}
		now[key] = v
		out = append(out, v)
	}
	c.mu.Lock()
	c.last = now
	c.mu.Unlock()
	return out
}

// A schema nested deeper than maxDepth, as one that contains itself is, or
// with a key over maxKey bytes is converted for every request.
const (
	maxDepth = 100
	maxKey   = 1 << 20
)

// appendFields appends every field of s, so that two schemas give the same
// bytes only when they are equal; not ok: s is over a bound.
func appendFields(b []byte, s *core.Schema, depth int) (_ []byte, ok bool) {
	if s == nil {
		return append(b, '-'), true
	}
	if depth == 0 || len(b) > maxKey {
		return b, false
	}
	b = append(b, '(')
	for _, text := range []string{s.Type, s.Format, s.Description} {
		b = strconv.AppendQuote(b, text)
	}
	b = appendList(b, s.Required == nil, len(s.Required))
	for _, name := range s.Required {
		b = strconv.AppendQuote(b, name)
	}
	b = appendList(b, s.Properties == nil, len(s.Properties))
	if len(s.Properties) > 0 {
		for _, name := range slices.Sorted(maps.Keys(s.Properties)) {
			if b, ok = appendFields(strconv.AppendQuote(b, name), s.Properties[name], depth-1); !ok {
				return b, false
			}
		}
	}
	for _, sub := range []*core.Schema{s.Items, s.AdditionalProperties} {
		if b, ok = appendFields(b, sub, depth-1); !ok {
			return b, false
		}
	}
	return append(b, ')'), true
}

func appendList(b []byte, isNil bool, n int) []byte {
	if isNil {
		return append(b, 'n')
	}
	return append(strconv.AppendInt(b, int64(n), 10), ':')
}

package adapterkit

import (
	"fmt"
	"slices"
	"testing"

	"github.com/weftbase/weft/core"
)

// TestToolCache: a tool converts once while requests carry it, again when
// anything about it changed, in place too, and what a request no longer
// carries is gone.
func TestToolCache(t *testing.T) {
	var c ToolCache[string]
	converted := 0
	ask := func(tools ...*core.ToolDef) []string {
		return c.Convert(tools, func(d *core.ToolDef) string {
			converted++
			s := d.Name + "/" + d.Description
			if d.InputSchema != nil {
				s += "/" + d.InputSchema.Type
			}
			return s
		})
	}
	a := &core.ToolDef{Name: "a", Description: "x", InputSchema: &core.Schema{Type: "object"}}
	b := &core.ToolDef{Name: "b"}
	check := func(what string, got []string, conversions int, want ...string) {
		t.Helper()
		if !slices.Equal(got, want) || converted != conversions {
			t.Errorf("%s: %v after %d conversions, want %v after %d", what, got, converted, want, conversions)
		}
	}
	check("first", ask(a, b), 2, "a/x/object", "b/")
	check("again, another order", ask(b, a), 2, "b/", "a/x/object")
	check("an equal tool", ask(&core.ToolDef{Name: "a", Description: "x", InputSchema: &core.Schema{Type: "object"}}, b), 2, "a/x/object", "b/")
	check("no tools", ask(), 2)
	a.InputSchema.Type = "string"
	check("the schema changed in place", ask(a, b), 3, "a/x/string", "b/")
	a.Description = "y"
	check("the description changed", ask(a), 4, "a/y/string")
	check("b was left out and comes back", ask(a, b), 5, "a/y/string", "b/")
	b.InputSchema = &core.Schema{}
	check("an empty schema is not none", ask(b), 6, "b//")
	// Fields a parsed schema's JSON does not show.
	parsed, err := core.ParseSchema([]byte(`{"type":"object","properties":{"p":{"type":"string"}},"items":{"type":"string"}}`))
	if err != nil {
		t.Fatal(err)
	}
	b.InputSchema = parsed
	check("a parsed schema", ask(b), 7, "b//object")
	check("the same again", ask(b), 7, "b//object")
	for i, change := range []func(){
		func() { parsed.Required = []string{} },
		func() { parsed.Required = append(parsed.Required, "p") },
		func() { parsed.Required[0] = "q" },
		func() { parsed.Format = "f" },
		func() { parsed.Description = "d" },
		func() { parsed.Properties["p"].Type = "integer" },
		func() { parsed.Properties["q"] = nil },
		func() { parsed.Items.Description = "d" },
		func() { parsed.Items = nil },
		func() { parsed.AdditionalProperties = &core.Schema{} },
	} {
		change()
		check(fmt.Sprint("field change ", i), ask(b), 8+i, "b//object")
	}
	for i := range 1000 {
		ask(&core.ToolDef{Name: fmt.Sprint("t", i)})
	}
	if len(c.last) != 1 {
		t.Errorf("%d tools held, want those of the last request", len(c.last))
	}
}

// TestToolCacheEndlessSchema: a parsed schema that contains itself is
// converted for every request, and what it holds is not read without end.
func TestToolCacheEndlessSchema(t *testing.T) {
	parse := func() *core.Schema {
		s, err := core.ParseSchema([]byte(`{"type":"object","properties":{"a":{"$ref":"#"},"b":{"$ref":"#"}}}`))
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	one, two := parse(), parse()
	one.Properties["a"] = one
	two.Properties["a"], two.Properties["b"], two.Items = two, two, two
	var c ToolCache[string]
	converted := 0
	for range 3 {
		got := c.Convert([]*core.ToolDef{{Name: "one", InputSchema: one}, {Name: "plain", InputSchema: parse()}, {Name: "two", InputSchema: two}},
			func(d *core.ToolDef) string { converted++; return d.Name })
		if !slices.Equal(got, []string{"one", "plain", "two"}) {
			t.Errorf("got %v", got)
		}
	}
	if converted != 7 { // the plain one once
		t.Errorf("%d conversions, want 7", converted)
	}
}

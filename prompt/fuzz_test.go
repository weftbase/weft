package prompt

import (
	"strings"
	"testing"
	"unicode/utf8"
)

// FuzzPrompt reads any file and renders it: no panic, a refusal names the
// file, a rendered text is within its limit, and no error holds a value.
func FuzzPrompt(f *testing.F) {
	const head = "---\nvalues:\n  s: string\n  n: {type: number, default: 3}\n  b: {type: boolean, default: true}\n---\n"
	for _, text := range []string{
		"Hello.", "{{.s}} {{.n}} {{.b}}", "{{if and .b (eq .n 3 4)}}{{.s}}{{else if not .s}}no{{end}}", "{{\"{{\"}}",
		"{{range .s}}{{end}}", "{{define \"p\"}}{{end}}x", "{{.s | html}}", "{{- /* note */ -}}", "{{if", "{{$x := .s}}",
	} {
		f.Add([]byte(head+text), "Acme", 9.5, true)
	}
	f.Add([]byte("---\nvalues:\n  s: &a string\n  t: *a\n---\nx"), "", 0.0, false)
	f.Add([]byte("\ufeff---\r\nvalues:\r\n  s:\r\n    type: string\r\n    default: \"\\0\"\r\n---\r\n{{.s}}"), "{{.s}}", 1e21, false)
	f.Fuzz(func(t *testing.T, source []byte, s string, n float64, b bool) {
		const secret = "\u2603s3cr3t\u2603"
		p, err := Parse("fuzz", source)
		if err != nil {
			if !strings.HasPrefix(err.Error(), "prompt: fuzz") {
				t.Fatalf("no file in %q", err)
			}
			return
		}
		if again, err := Parse("fuzz", source); err != nil || again.Version() != p.Version() {
			t.Fatalf("a second read differs: %v", err)
		}
		values, wrong := map[string]any{}, map[string]any{"\x00": secret}
		for _, v := range p.Values() {
			switch v.Type {
			case "string":
				values[v.Name] = s
			case "number":
				values[v.Name], wrong[v.Name] = n, secret
			case "boolean":
				values[v.Name], wrong[v.Name] = b, secret
			default:
				t.Fatalf("type %q", v.Type)
			}
		}
		text, err := p.Render(values)
		switch {
		case err != nil:
			// What may refuse a value of the right type.
			if utf8.ValidString(s) && n-n == 0 && !strings.Contains(err.Error(), "over the limit") {
				t.Fatal(err)
			}
		case len(text) > 256<<10:
			t.Fatalf("%d bytes", len(text))
		case !utf8.ValidString(text):
			t.Fatal("the text is not valid UTF-8")
		}
		if _, err := p.Render(wrong); err == nil || strings.Contains(err.Error(), "s3cr3t") {
			t.Fatalf("wrong values: %v", err)
		}
		for name := range values {
			values[name] = secret + s
		}
		if _, err := p.Render(values); err != nil && strings.Contains(err.Error(), "s3cr3t") {
			t.Fatalf("an error holds a value: %v", err)
		}
	})
}

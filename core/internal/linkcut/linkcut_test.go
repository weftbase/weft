package linkcut

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

const (
	sig  = "c2VjcmV0/2VjcmV0+2VjcmV0"
	link = "https://bucket.example/dir/a%20b.jpg?X-Amz-Date=20261224T000000Z&n=7&X-Amz-Signature=c2VjcmV0%2F2VjcmV0%2B2VjcmV0"
)

func from(links ...string) *Links { return From(With(context.Background(), links)) }

// However a provider quotes the link or its signature, no part of the
// signature is left.
func TestCutLeavesNoSignature(t *testing.T) {
	js := func(s string) string { b, _ := json.Marshal(s); return string(b) }
	php := func(s string) string { return strings.ReplaceAll(js(s), "/", `\/`) }
	bare := strings.TrimPrefix(link, "https://")
	_, query, _ := strings.Cut(link, "?")
	percent := "https%3A%2F%2Fbucket.example%2Fdir%3FX-Amz-Signature%3Dc2VjcmV0%252F2VjcmV0"
	l := from(link)
	for name, in := range map[string]string{
		"whole":                          "GET " + link + ": 404",
		"json":                           js(link),
		"json in json":                   js(js(link)),
		"slashes escaped":                php(link),
		"slashes escaped, in json":       js(php(link)),
		"slashes escaped twice":          php(php(link)),
		"unicode escapes":                `https:\u002f\u002fbucket.example\u002fdir?X-Amz-Signature\u003dc2VjcmV0\u002F2VjcmV0`,
		"percent-encoded":                percent,
		"percent-encoded, upper":         strings.ToUpper(percent),
		"percent-encoded twice":          strings.ReplaceAll(percent, "%", "%25"),
		"upper case":                     strings.ToUpper(link),
		"mixed-case scheme":              "Https" + link[5:],
		"another scheme":                 "http" + link[5:],
		"with a port":                    strings.Replace(link, "example", "example:443", 1),
		"end cut":                        link[:len(link)-9],
		"front cut":                      "…nz-Date=" + strings.SplitN(query, "=", 2)[1],
		"no scheme":                      bare,
		"no scheme, end cut":             bare[:len(bare)-1],
		"no host, end cut":               "GET /dir/a%20b.jpg?" + query[:len(query)-1],
		"signature alone":                "<SignatureProvided>" + sig + "</SignatureProvided>",
		"signature alone, raw":           "refused c2VjcmV0%2F2VjcmV0%2B2VjcmV0.",
		"signature alone, escaped":       `sig \"c2VjcmV0\/2VjcmV0\u002b2VjcmV0\"`,
		"signature alone, escaped twice": `sig c2VjcmV0\\u002f2VjcmV0\\u002b2VjcmV0`,
		"signature alone, end cut":       "sig " + sig[:17] + "...",
		"after an escaped line break":    `failed:\nbucket.example/dir?X-Amz-Signature=c2VjcmV0`,
	} {
		if got := l.Cut(in); strings.Contains(strings.ToLower(got), "vjcm") || !strings.Contains(got, mark) {
			t.Errorf("%s: %q", name, got)
		}
	}
}

// What stands around a link stays readable.
func TestCut(t *testing.T) {
	l := from(link, "https://user:pw@Cdn.ex:8443/x?t=1", "http://files/a?t=1", "short", "opaque-file-id-0001", "https://h.example/images/photo-0001.jpg", "https://h2.example/?bare-token-000001", "https://h3.example?t=1", "file:///a")
	for _, c := range []struct{ name, in, want string }{
		{"whole", "GET " + link + " 404", "GET [link] 404"},
		{"what stands with it in the word", "u=https://cdn.ex/x, token=opaque-file-id-0001; n=7", "[link] [link] n=7"},
		{"json", `{"url":"` + strings.ReplaceAll(link, "&", `\u0026`) + `","n":1}`, `{"url":"[link]","n":1}`},
		{"json in json", `{"m":"{\"url\":\"https:\/\/bucket.example\/dir\",\"n\":1}"}`, `{"m":"{\"url\":\"[link]\",\"n\":1}"}`},
		{"xml", "<S>" + sig + "</S>", "<S>[link]</S>"},
		{"with the user", "from https://user:pw@cdn.ex:8443/x now", "from [link] now"},
		{"without the user", "from https://cdn.ex/x now", "from [link] now"},
		{"no path", "from https://cdn.ex now", "from [link] now"},
		{"text right after it", "图片https://cdn.ex/x?t=1无法下载,错误码1210", "图片[link]无法下载,错误码1210"},
		{"backquotes", "`https://cdn.ex/x`,", "`[link]`,"},
		{"a backslash at the end", `https://cdn.ex/x\`, "[link]"},
		{"two links", "https://cdn.ex/x https://cdn.ex/x", "[link] [link]"},
		{"no host", "opaque-file-id-0001 short", "[link] short"},
		{"a query without a name", "token bare-token-000001", "token [link]"},
		{"a longer host", "see https://cdn.example.com/help", "see https://cdn.example.com/help"},
		{"a host that goes on", "see https://cdn.ex.com/help and https://my-cdn.ex/help", "see https://cdn.ex.com/help and https://my-cdn.ex/help"},
		{"a host as a word", `{"files":["cdn.ex"],"n":7}`, `{"files":["cdn.ex"],"n":7}`},
		{"the same path elsewhere", "s3://bucket/images/photo-0001.jpg", "s3://bucket/images/photo-0001.jpg"},
		{"a query without a path", "from h3.example?t=1 now", "from [link] now"},
		{"the end of a line", "https://cdn.ex/x\nnext", "[link]\nnext"},
		{"the end of a sentence", "at https://cdn.ex. Then", "at [link] Then"},
		{"behind a longer host", "https://my-cdn.ex/?u=https://cdn.ex/x", "[link]"},
		{"percent signs", "100% of 5%2 %zz \\", "100% of 5%2 %zz \\"},
	} {
		if got := l.Cut(c.in); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

func TestWithKeepsOuterLinks(t *testing.T) {
	outer := With(context.Background(), []string{"https://a.example/x"})
	inner := With(outer, []string{"https://b.example/x"})
	if got := From(inner).Cut("https://a.example/x https://b.example/x"); got != "[link] [link]" {
		t.Errorf("inner: %q", got)
	}
	if got := From(outer).Cut("https://b.example/x"); got != "https://b.example/x" {
		t.Errorf("outer: %q", got)
	}
}

func TestNoLinks(t *testing.T) {
	err := errors.New("x")
	if l := From(context.Background()); l.Cut("x") != "x" || l.Err(err) != err {
		t.Error("the nil Links changed something")
	}
	if from(link).Err(nil) != nil {
		t.Error("no error became one")
	}
}

func BenchmarkCut(b *testing.B) {
	links := make([]string, 50)
	for i := range links {
		links[i] = fmt.Sprintf("https://bucket.example/photo-%d.jpg?X-Amz-Credential=AKIA%%2F2026&X-Amz-Signature=%064d", i, i)
	}
	l := from(links...)
	body := strings.Repeat("some ordinary words and /slashes ", 256<<10/33)
	b.ReportAllocs()
	for b.Loop() {
		l.Cut(body)
	}
}

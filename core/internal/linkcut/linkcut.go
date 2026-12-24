// Package linkcut keeps the links mw.Files opened out of what weft
// writes: mw.Files puts them on the context it hands down the chain, and
// core.Reporter and mw.Log take them out of the errors and wire bodies
// they are given there.
package linkcut

import (
	"context"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

type key struct{}

// Links are the links of one model call, as what to look for in the plain
// form of a word. The nil *Links cuts nothing.
type Links struct {
	hosts  []string
	values []string // starts of the queries and of their values, the signature among them
}

// With returns ctx carrying links beside those it has.
func With(ctx context.Context, links []string) context.Context {
	l := &Links{}
	if up := From(ctx); up != nil {
		l.hosts, l.values = slices.Clone(up.hosts), slices.Clone(up.values)
	}
	for _, link := range links {
		l.add(link)
	}
	return context.WithValue(ctx, key{}, l)
}

// From returns the links ctx carries, nil when it has none.
func From(ctx context.Context) *Links {
	l, _ := ctx.Value(key{}).(*Links)
	return l
}

func (l *Links) add(link string) {
	_, rest, ok := strings.Cut(link, "://")
	if !ok { // not a URL with a host: all of it is the value
		l.addValue(link)
		return
	}
	host, _, _ := strings.Cut(rest, "/")
	host, _, _ = strings.Cut(host, "?")
	host = host[strings.LastIndexByte(host, '@')+1:]
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	if host != "" {
		l.hosts = append(l.hosts, plain(host))
	}
	_, query, _ := strings.Cut(rest, "?")
	l.addValue(query)
	for _, pair := range strings.Split(query, "&") {
		_, value, _ := strings.Cut(pair, "=")
		l.addValue(value)
	}
}

// addValue takes the first 16 characters of a value: a shorter one would
// match words that have nothing to do with the link, and a longer one
// would miss a value whose end is cut off.
func (l *Links) addValue(value string) {
	if len(value) >= 16 {
		v := plain(value)
		l.values = append(l.values, v[:min(len(v), 16)])
	}
}

// mark stands where a link was.
const mark = "[link]"

// Cut returns s with mark in place of every word that holds a link, or a
// query value of one.
func (l *Links) Cut(s string) string {
	if l == nil {
		return s
	}
	var b strings.Builder
	for s != "" {
		word, gap := nextWord(s)
		if l.in(plain(s[:word])) {
			b.WriteString(mark)
		} else {
			b.WriteString(s[:word])
		}
		b.WriteString(s[word : word+gap])
		s = s[word+gap:]
	}
	return b.String()
}

// nextWord is the length of the word at the start of s, up to a byte no
// URL holds, and of what ends it: that byte, or its JSON escape.
func nextWord(s string) (word, gap int) {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c <= ' ' || c >= 0x80 || strings.IndexByte("\"<>`", c) >= 0 {
			return i, 1
		}
		if s[i] == '\\' {
			n := len(s[i:]) - len(strings.TrimLeft(s[i:], `\`))
			if i+n < len(s) && strings.IndexByte(`"nrt`, s[i+n]) >= 0 {
				return i, n + 1
			}
		}
	}
	return len(s), 0
}

func (l *Links) in(word string) bool {
	return slices.ContainsFunc(l.values, func(v string) bool { return strings.Contains(word, v) }) ||
		slices.ContainsFunc(l.hosts, func(h string) bool { return linksTo(word, h) })
}

// linksTo reports whether the word holds a link to host: the whole name,
// behind a scheme or a user, or before a path.
func linksTo(word, host string) bool {
	for {
		before, after, ok := strings.Cut(word, host)
		if !ok {
			return false
		}
		first := strings.TrimRight(before, nameBytes) == before
		last := strings.IndexAny(strings.TrimPrefix(after, "."), nameBytes) != 0
		if first && last && (strings.HasSuffix(before, "/") || strings.HasSuffix(before, "@") ||
			strings.HasPrefix(after, "/") || strings.HasPrefix(after, "?")) {
			return true
		}
		word = after
	}
}

// nameBytes are the bytes of a host's name.
const nameBytes = ".-0123456789abcdefghijklmnopqrstuvwxyz"

// plain is the word as links are looked for in it, however often it was
// escaped on the way: in lower case, JSON's and percent escapes decoded.
func plain(word string) string {
	return escapes.ReplaceAllStringFunc(strings.ToLower(word), func(e string) string {
		if e[0] == '\\' && !strings.Contains(e, "u00") {
			return ""
		}
		b, _ := strconv.ParseUint(e[len(e)-2:], 16, 8)
		return string([]byte{byte(b)})
	})
}

// escapes are JSON's \u00XX, its backslash before any other byte, and %XX;
// escaping again repeats the backslash, or the 25 that stands for %.
var escapes = regexp.MustCompile(`\\+u00[0-9a-f]{2}|\\+|%(?:25)*[0-9a-f]{2}`)

// Err returns err with a text that holds no link; errors.Is and errors.As
// see err itself.
func (l *Links) Err(err error) error {
	if l == nil || err == nil {
		return err
	}
	return &cutError{err: err, links: l}
}

type cutError struct {
	err   error
	links *Links
}

func (e *cutError) Error() string { return e.links.Cut(e.err.Error()) }
func (e *cutError) Unwrap() error { return e.err }

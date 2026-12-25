package journal

import (
	"bytes"
	"encoding/json"
	"slices"
	"unicode/utf16"
	"unicode/utf8"
)

// The one-pass reader of bytes that are already canonical, which is what a
// store reads back and what most writers hand in. It accepts only bytes in
// canonical form and says no to everything else, and its callers then take
// the general path (Canonicalize, encoding/json), which judges alone and
// words every error. So it decides nothing on its own: what it accepts, the
// general path accepts with the same result (FuzzCanonicalScan).

// scan reads b from i. b is valid UTF-8.
type scan struct {
	b []byte
	i int
}

// isCanonical reports whether raw is one JSON value in canonical form,
// nested depth levels inside its document. False means only "ask
// canonicalize".
func isCanonical(raw []byte, depth int) bool {
	if !utf8.Valid(raw) {
		return false
	}
	s := scan{b: raw}
	return s.value(depth) && s.i == len(raw)
}

// lit reads exactly t.
func (s *scan) lit(t string) bool {
	if len(s.b)-s.i < len(t) || string(s.b[s.i:s.i+len(t)]) != t {
		return false
	}
	s.i += len(t)
	return true
}

// peek is the next byte, 0 at the end.
func (s *scan) peek() byte {
	if s.i < len(s.b) {
		return s.b[s.i]
	}
	return 0
}

// str reads a string and returns the bytes between its quotes, and whether
// they hold an escape.
func (s *scan) str() (lit []byte, escaped, ok bool) {
	if !s.lit(`"`) {
		return nil, false, false
	}
	start := s.i
	for s.i < len(s.b) {
		switch c := s.b[s.i]; {
		case c == '"':
			s.i++
			return s.b[start : s.i-1], escaped, true
		case c == '\\':
			escaped = true
			if !s.escape() {
				return nil, false, false
			}
		case c < 0x20:
			return nil, false, false
		default:
			s.i++
		}
	}
	return nil, false, false
}

// escape reads one escape as appendString writes it.
func (s *scan) escape() bool {
	e := s.b[s.i:]
	if len(e) < 2 {
		return false
	}
	switch e[1] {
	case '"', '\\', 'b', 'f', 'n', 'r', 't':
		s.i += 2
		return true
	case 'u':
		if len(e) < 6 || e[2] != '0' || e[3] != '0' || (e[4] != '0' && e[4] != '1') {
			return false
		}
		c := (e[4] - '0') << 4
		switch h := e[5]; {
		case h >= '0' && h <= '9':
			c |= h - '0'
		case h >= 'a' && h <= 'f':
			c |= h - 'a' + 10
		default:
			return false
		}
		if shortEscapes[c] != 0 {
			return false // has a two-character escape
		}
		s.i += 6
		return true
	}
	return false
}

// digits reads a number without sign or leading zero that fits a uint64.
func (s *scan) digits() (v uint64, ok bool) {
	start := s.i
	for c := s.peek(); c >= '0' && c <= '9'; c = s.peek() {
		d := uint64(c - '0')
		if v > (1<<64-1-d)/10 {
			return 0, false
		}
		v = v*10 + d
		s.i++
	}
	n := s.i - start
	return v, n == 1 || n > 1 && s.b[start] != '0'
}

// unescape returns the string whose canonical literal, between its quotes,
// is lit: lit itself when it holds no escape.
func unescape(lit []byte) []byte {
	i := bytes.IndexByte(lit, '\\')
	if i < 0 {
		return lit
	}
	out := append(make([]byte, 0, len(lit)), lit[:i]...)
	for ; i < len(lit); i++ {
		if lit[i] != '\\' {
			out = append(out, lit[i])
			continue
		}
		i++
		if lit[i] == 'u' { // \u00xx, two lowercase hex digits
			c := (lit[i+3] - '0') << 4
			if h := lit[i+4]; h <= '9' {
				c |= h - '0'
			} else {
				c |= h - 'a' + 10
			}
			out = append(out, c)
			i += 4
			continue
		}
		out = append(out, byte(bytes.IndexByte(shortEscapes[:], lit[i])))
	}
	return out
}

// value reads one value.
func (s *scan) value(depth int) bool {
	if depth > maxDepth {
		return false
	}
	switch s.peek() {
	case '{':
		return s.object(func([]byte) bool { return s.value(depth + 1) })
	case '[':
		s.i++
		if s.lit(`]`) {
			return true
		}
		for s.value(depth + 1) {
			if !s.lit(`,`) {
				return s.lit(`]`)
			}
		}
		return false
	case '"':
		_, _, ok := s.str()
		return ok
	case 't':
		return s.lit(`true`)
	case 'f':
		return s.lit(`false`)
	case 'n':
		return s.lit(`null`)
	case '-':
		s.i++
		v, ok := s.digits()
		return ok && v != 0 && v <= 1<<63
	default:
		_, ok := s.digits()
		return ok
	}
}

// object reads an object whose keys rise strictly in byte order; member
// reads the value of each.
func (s *scan) object(member func(key []byte) bool) bool {
	if !s.lit(`{`) {
		return false
	}
	if s.lit(`}`) {
		return true
	}
	var last []byte
	for first := true; ; first = false {
		lit, escaped, ok := s.str()
		k := lit
		if ok && escaped {
			k = unescape(lit)
		}
		if !ok || !first && bytes.Compare(last, k) >= 0 || !s.lit(`:`) || !member(k) {
			return false
		}
		last = k
		if !s.lit(`,`) {
			return s.lit(`}`)
		}
	}
}

// The readers of a member the envelope and the header write. Each refuses
// the zero value, which they omit.

func (s *scan) text(dst *string) bool {
	b, _, ok := s.str()
	if !ok || len(b) == 0 {
		return false
	}
	*dst = string(unescape(b))
	return true
}

func (s *scan) hash(dst *string, tag string) bool {
	return s.text(dst) && checkHash("", *dst, tag) == nil
}

func (s *scan) uint(dst *uint64, limit uint64) bool {
	v, ok := s.digits()
	*dst = v
	return ok && v != 0 && v <= limit
}

// raw reads a value nested depth levels deep and returns a copy of it.
func (s *scan) raw(depth int) (json.RawMessage, bool) {
	start := s.i
	if !s.value(depth) {
		return nil, false
	}
	return bytes.Clone(s.b[start:s.i]), true
}

// ext reads the ext object of an envelope or a header.
func (s *scan) ext(dst *map[string]json.RawMessage) bool {
	m := map[string]json.RawMessage{}
	ok := s.object(func(k []byte) bool {
		v, ok := s.raw(2)
		m[string(k)] = v
		return ok
	})
	*dst = m
	return ok && len(m) > 0
}

// scanEnvelope is DecodeEnvelope for the bytes it is sure of.
func scanEnvelope(b []byte) (Record, bool) {
	if !utf8.Valid(b) {
		return Record{}, false
	}
	const (
		max16 = 1<<16 - 1
		max32 = 1<<32 - 1
		max64 = 1<<64 - 1
	)
	var r Record
	s := scan{b: b}
	ok := s.object(func(k []byte) bool {
		var n uint64
		var ok bool
		switch string(k) {
		case "actor":
			var a Actor
			ok = s.object(func(k []byte) bool {
				switch string(k) {
				case "id":
					return s.text(&a.ID)
				case "kind":
					return s.text(&a.Kind)
				}
				return false
			})
			r.Actor = &a
			return ok && a != Actor{}
		case "at":
			return s.at(&r)
		case "attempt":
			ok = s.uint(&n, max32)
			r.Attempt = uint32(n)
		case "commit":
			return s.hash(&r.Commit, TagM1)
		case "end":
			r.End = true
			return s.lit(`true`)
		case "epoch":
			return s.uint(&r.Epoch, max64)
		case "ext":
			return s.ext(&r.Ext)
		case "flags":
			ok = s.uint(&n, max32)
			r.Flags = uint32(n)
		case "head":
			if s.peek() != '{' {
				return false
			}
			r.Head, ok = s.raw(1)
			return ok && len(r.Head) > len(`{}`)
		case "id":
			return s.text(&r.ID)
		case "kind":
			return s.text(&r.Kind)
		case "phase":
			return s.text(&r.Phase)
		case "prev":
			return s.hash(&r.Prev, TagH1)
		case "rev":
			ok = s.uint(&n, max32)
			r.Rev = uint32(n)
		case "seq":
			return s.uint(&r.Seq, max64)
		case "step":
			return s.text(&r.Step)
		case "v":
			ok = s.uint(&n, max16)
			r.V = uint16(n)
		}
		return ok
	})
	return r, ok && s.i == len(b)
}

// at reads an envelope's time, in exactly the form formatTime writes.
func (s *scan) at(r *Record) bool {
	b, escaped, ok := s.str()
	if !ok || escaped || r.At.UnmarshalText(b) != nil || r.At.IsZero() {
		return false
	}
	var buf [len(timeLayout) + 8]byte
	return bytes.Equal(r.At.UTC().AppendFormat(buf[:0], timeLayout), b)
}

// scanHeader is DecodeHeader for the bytes it is sure of.
func scanHeader(b []byte) (Header, bool) {
	if !utf8.Valid(b) {
		return Header{}, false
	}
	var h Header
	s := scan{b: b}
	ok := s.object(func(k []byte) bool {
		switch string(k) {
		case "ext":
			return s.ext(&h.Ext)
		case "flags":
			h.Flags = map[string]string{}
			ok := s.object(func(k []byte) bool {
				v, _, ok := s.str()
				if ok {
					h.Flags[string(k)] = string(unescape(v))
				}
				return ok
			})
			return ok && len(h.Flags) > 0
		case "fork_of":
			var f ForkRef
			ok := s.object(func(k []byte) bool {
				switch string(k) {
				case "hash":
					return s.hash(&f.Hash, TagH1)
				case "id":
					return s.text(&f.ID)
				case "seq":
					return s.uint(&f.Seq, 1<<64-1)
				case "session":
					return s.text(&f.Session)
				}
				return false
			})
			h.ForkOf = &f
			return ok && f != ForkRef{}
		case "format":
			var n uint64
			ok := s.uint(&n, 1<<31-1)
			h.Format = int(n)
			return ok
		case "gen":
			return s.text(&h.Gen)
		case "id":
			return s.text(&h.ID)
		case "id_scheme":
			return s.text(&h.IDScheme)
		case "key_ref":
			return s.text(&h.KeyRef)
		case "lineage":
			var l Lineage
			ok := s.object(func(k []byte) bool {
				switch string(k) {
				case "parent_session":
					return s.text(&l.ParentSession)
				case "parent_step":
					return s.text(&l.ParentStep)
				case "root_session":
					return s.text(&l.RootSession)
				}
				return false
			})
			h.Lineage = &l
			return ok && l != Lineage{}
		case "namespace":
			return s.text(&h.Namespace)
		}
		return false
	})
	return h, ok && s.i == len(b)
}

// scanRewrite is rewrite for JSON that has a canonical form; what has none
// it leaves to rewrite, which says why.
func scanRewrite(raw []byte, depth int) ([]byte, bool) {
	if !utf8.Valid(raw) {
		return nil, false
	}
	s := scan{b: raw}
	out, ok := s.write(make([]byte, 0, len(raw)), depth)
	return out, ok && s.i == len(raw)
}

// space skips white space.
func (s *scan) space() {
	for c := s.peek(); c == ' ' || c == '\n' || c == '\t' || c == '\r'; c = s.peek() {
		s.i++
	}
}

// write reads one value with the white space around it and appends its
// canonical form to out.
func (s *scan) write(out []byte, depth int) ([]byte, bool) {
	if depth > maxDepth {
		return nil, false
	}
	s.space()
	ok := false
	switch s.peek() {
	case '{':
		out, ok = s.writeObject(out, depth)
	case '[':
		out, ok = s.writeArray(out, depth)
	case '"':
		out, ok = s.writeString(out)
	default:
		start := s.i
		if s.lit(`-0`) {
			out, ok = append(out, '0'), true
			break
		}
		ok = s.value(depth)
		out = append(out, s.b[start:s.i]...)
	}
	s.space()
	return out, ok
}

func (s *scan) writeArray(out []byte, depth int) ([]byte, bool) {
	s.i++
	out = append(out, '[')
	s.space()
	if s.lit(`]`) {
		return append(out, ']'), true
	}
	for {
		var ok bool
		if out, ok = s.write(out, depth+1); !ok {
			return nil, false
		}
		if !s.lit(`,`) {
			return append(out, ']'), s.lit(`]`)
		}
		out = append(out, ',')
	}
}

// writeObject writes the members in place, as canon.object does, and sorts
// them after when their keys did not rise.
func (s *scan) writeObject(out []byte, depth int) ([]byte, bool) {
	type member struct {
		key        []byte
		start, end int // in out, from the object's '{'.
	}
	at := len(out)
	s.i++
	out = append(out, '{')
	s.space()
	if s.lit(`}`) {
		return append(out, '}'), true
	}
	var few [12]member
	ms, sorted := few[:0], true
	for {
		s.space()
		if len(ms) > 0 {
			out = append(out, ',')
		}
		start, in := len(out), s.i
		var ok bool
		if out, ok = s.writeString(out); !ok {
			return nil, false
		}
		// The key's bytes, never in out: out is written over by the sort.
		k := s.b[in+1 : s.i-1]
		if bytes.IndexByte(k, '\\') >= 0 {
			k = unescape(bytes.Clone(out[start+1 : len(out)-1]))
		}
		s.space()
		if !s.lit(`:`) {
			return nil, false
		}
		if n := len(ms); n > 0 {
			sorted = sorted && bytes.Compare(ms[n-1].key, k) < 0
		}
		out = append(out, ':')
		if out, ok = s.write(out, depth+1); !ok {
			return nil, false
		}
		ms = append(ms, member{k, start - at, len(out) - at})
		if !s.lit(`,`) {
			break
		}
	}
	if !s.lit(`}`) {
		return nil, false
	}
	if sorted {
		return append(out, '}'), true
	}
	slices.SortFunc(ms, func(a, b member) int { return bytes.Compare(a.key, b.key) })
	written := bytes.Clone(out[at:])
	out = append(out[:at], '{')
	for i, m := range ms {
		if i > 0 {
			if bytes.Equal(m.key, ms[i-1].key) {
				return nil, false
			}
			out = append(out, ',')
		}
		out = append(out, written[m.start:m.end]...)
	}
	return append(out, '}'), true
}

// writeString reads a string and appends it with canonical escapes.
func (s *scan) writeString(out []byte) ([]byte, bool) {
	run := s.i // what is read and not yet written
	if !s.lit(`"`) {
		return nil, false
	}
	for s.i < len(s.b) {
		switch c := s.b[s.i]; {
		case c == '"':
			s.i++
			return append(out, s.b[run:s.i]...), true
		case c == '\\':
			if s.escape() {
				continue
			}
			out = append(out, s.b[run:s.i]...)
			r, ok := s.escapedRune()
			if !ok {
				return nil, false
			}
			if r >= 0x20 && r != '"' && r != '\\' {
				out = utf8.AppendRune(out, r)
			} else {
				var buf [8]byte
				lit := appendString(buf[:0], string(r))
				out = append(out, lit[1:len(lit)-1]...)
			}
			run = s.i
		case c < 0x20:
			return nil, false
		default:
			s.i++
		}
	}
	return nil, false
}

// escapedRune reads the escapes the canonical form writes otherwise: \/
// and \uXXXX, two of them for a surrogate pair. A lone surrogate is none.
func (s *scan) escapedRune() (rune, bool) {
	if s.lit(`\/`) {
		return '/', true
	}
	r, ok := s.hex4()
	if ok && utf16.IsSurrogate(r) {
		low, lowOK := s.hex4()
		r = utf16.DecodeRune(r, low)
		ok = lowOK && r != utf8.RuneError
	}
	return r, ok
}

// hex4 reads \uXXXX.
func (s *scan) hex4() (rune, bool) {
	if len(s.b)-s.i < 6 || !s.lit(`\u`) {
		return 0, false
	}
	var r rune
	for _, c := range s.b[s.i : s.i+4] {
		r <<= 4
		switch {
		case c >= '0' && c <= '9':
			r |= rune(c - '0')
		case c >= 'a' && c <= 'f':
			r |= rune(c - 'a' + 10)
		case c >= 'A' && c <= 'F':
			r |= rune(c - 'A' + 10)
		default:
			return 0, false
		}
	}
	s.i += 4
	return r, true
}

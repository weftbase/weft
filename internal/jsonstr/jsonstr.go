// Package jsonstr checks a Go value before encoding/json encodes it:
// encoding/json replaces invalid UTF-8 in a Go string, and in the bytes an
// encoding.TextMarshaler returns, with U+FFFD, and copies the bytes a
// json.Marshaler returns unchecked, so a value that must round-trip as the
// caller meant it is checked first. A json.Marshaler's bytes are also
// checked for a lone surrogate escape ("\ud800"), which a decoder reads
// as U+FFFD and journal.Canonicalize refuses.
package jsonstr

import (
	"encoding"
	"encoding/json"
	"reflect"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"
)

// Valid reports whether every string encoding/json would write for v is
// valid UTF-8 with no lone surrogate: the strings reachable from v (struct fields, map keys and
// values, elements, pointees) and the bytes each json.Marshaler and
// encoding.TextMarshaler on the way returns, called as encoding/json
// calls them. Byte slices are skipped: encoding/json writes them as
// base64. A marshaler that fails reads as valid; encoding/json reports
// its error.
func Valid(v any) bool { return valid(reflect.ValueOf(v)) }

var (
	jsonMarshaler = reflect.TypeFor[json.Marshaler]()
	textMarshaler = reflect.TypeFor[encoding.TextMarshaler]()
)

// marshaler returns the json.Marshaler or encoding.TextMarshaler
// encoding/json would call for v, in its order (the first before the
// second, a pointer receiver only on an addressable value), or nil.
func marshaler(v reflect.Value) any {
	for _, t := range []reflect.Type{jsonMarshaler, textMarshaler} {
		switch {
		case v.Type().Implements(t):
			if v.Kind() == reflect.Pointer && v.IsNil() {
				return nil
			}
			return v.Interface()
		case v.Kind() != reflect.Pointer && v.CanAddr() && reflect.PointerTo(v.Type()).Implements(t):
			return v.Addr().Interface()
		}
	}
	return nil
}

// validMarshaler reports whether m's output is valid UTF-8 and, for a
// json.Marshaler, holds no lone surrogate escape. A TextMarshaler's bytes
// are written as a Go string, so a backslash in them is no escape.
func validMarshaler(m any) bool {
	switch m := m.(type) {
	case json.Marshaler:
		b, err := m.MarshalJSON()
		return err != nil || utf8.Valid(b) && pairedSurrogates(b)
	case encoding.TextMarshaler:
		b, err := m.MarshalText()
		return err != nil || utf8.Valid(b)
	}
	return true
}

// pairedSurrogates reports whether every \u escape in the JSON text b
// that names a surrogate is a high one followed at once by a low one. A
// backslash occurs in JSON only inside a string, so b is scanned as is;
// text that is not JSON reads as paired, and encoding/json refuses it.
func pairedSurrogates(b []byte) bool {
	for i := 0; i < len(b); i++ {
		if b[i] != '\\' {
			continue
		}
		r, ok := escapedRune(b, i)
		i++ // skip the escaped byte, so `\\u` is no escape
		if !ok || !utf16.IsSurrogate(r) {
			continue
		}
		if r >= 0xDC00 { // a low surrogate with no high one before it
			return false
		}
		low, ok := escapedRune(b, i+5)
		if !ok || low < 0xDC00 || low > 0xDFFF {
			return false
		}
		i += 6 // the low escape's backslash, then its "u" below
	}
	return true
}

// escapedRune returns the rune the escape \uXXXX at b[i] names, or false
// if b[i:] does not start with one.
func escapedRune(b []byte, i int) (rune, bool) {
	if i < 0 || i+6 > len(b) || b[i] != '\\' || b[i+1] != 'u' {
		return 0, false
	}
	n, err := strconv.ParseUint(string(b[i+2:i+6]), 16, 16)
	return rune(n), err == nil
}

// valid is Valid over a reflected value.
func valid(v reflect.Value) bool {
	if !v.IsValid() {
		return true
	}
	if m := marshaler(v); m != nil {
		return validMarshaler(m)
	}
	switch v.Kind() {
	case reflect.String:
		return utf8.ValidString(v.String())
	case reflect.Pointer, reflect.Interface:
		return v.IsNil() || valid(v.Elem())
	case reflect.Struct:
		for i := range v.NumField() {
			if !valid(v.Field(i)) {
				return false
			}
		}
	case reflect.Slice, reflect.Array:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			return true
		}
		for i := range v.Len() {
			if !valid(v.Index(i)) {
				return false
			}
		}
	case reflect.Map:
		for it := v.MapRange(); it.Next(); {
			if !validKey(it.Key()) || !valid(it.Value()) {
				return false
			}
		}
	}
	return true
}

// validKey is valid for a map key, which encoding/json writes as the
// string itself, else as an encoding.TextMarshaler's output, else as an
// integer.
func validKey(k reflect.Value) bool {
	if k.Kind() == reflect.String {
		return utf8.ValidString(k.String())
	}
	if k.Type().Implements(textMarshaler) && (k.Kind() != reflect.Pointer || !k.IsNil()) {
		return validMarshaler(k.Interface().(encoding.TextMarshaler))
	}
	return true
}

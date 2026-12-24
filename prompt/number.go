package prompt

import (
	"encoding/json"
	"math"
	"reflect"
	"regexp"
	"strconv"
	"strings"
)

// number prints without an exponent.
type number float64

func (n number) String() string { return strconv.FormatFloat(float64(n), 'f', -1, 64) }

// maxWhole is the largest size up to which a float64 holds every whole
// number.
const maxWhole = 1 << 53

// Why a number is refused.
const (
	reasonWhole = "is a whole number over 2^53, too large to be kept exactly"
	reasonLarge = "is too large for a number"
)

// positive makes -0 a 0.
func positive(f float64) float64 {
	if f == 0 {
		return 0
	}
	return f
}

// jsonNumber is JSON's grammar for a number. It leaves out what readers
// disagree about: 010, 0x10, 1_000, +5, .5.
var jsonNumber = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$`)

// parseNumber reads a number written in a file. ok is false when s is not
// written as JSON writes a number; reason says why a number is refused. The
// limit of 2^53 is for digits alone: 1e21 is meant as the float64 it is.
func parseNumber(s string) (f float64, ok bool, reason string) {
	if !jsonNumber.MatchString(s) {
		return 0, false, ""
	}
	f, err := strconv.ParseFloat(s, 64)
	switch {
	case !strings.ContainsAny(s, ".eE") && (len(s) > 17 || !exact(s)):
		return 0, true, reasonWhole
	case err != nil:
		return 0, true, reasonLarge
	}
	return positive(f), true, ""
}

// exact reports whether the at most 17 digits s are within 2^53.
func exact(s string) bool {
	n, err := strconv.ParseInt(s, 10, 64)
	return err == nil && n >= -maxWhole && n <= maxWhole
}

// toNumber reads a Go value. ok is false when given is no number.
func toNumber(given any) (f float64, ok bool, reason string) {
	if n, isJSON := given.(json.Number); isJSON {
		if f, ok, reason = parseNumber(string(n)); !ok {
			reason = "is not written as a number"
		}
		return f, ok, reason
	}
	v := reflect.ValueOf(given)
	if !v.IsValid() || v.Type().PkgPath() != "" { // nil, or a type of the caller's
		return 0, false, ""
	}
	switch {
	case v.CanInt():
		if n := v.Int(); n < -maxWhole || n > maxWhole {
			return 0, true, reasonWhole
		}
		return float64(v.Int()), true, ""
	case v.CanUint():
		if v.Uint() > maxWhole {
			return 0, true, reasonWhole
		}
		return float64(v.Uint()), true, ""
	case v.CanFloat():
		f = v.Float()
		if v.Kind() == reflect.Float32 {
			// 0.1, and not the 0.10000000149011612 behind it: what
			// encoding/json writes for a float32.
			f, _ = strconv.ParseFloat(strconv.FormatFloat(f, 'g', -1, 32), 64)
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, true, "must be a finite number"
		}
		return positive(f), true, ""
	}
	return 0, false, ""
}

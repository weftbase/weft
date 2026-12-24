// Package platformhook holds the hook table through which package otel
// hands its platform hooks to package otel/platform — core/seam's
// pattern (core/internal/seamhook). Otel cannot import otel/platform
// (platform imports otel), and platform cannot build otel's options or
// read its unexported state, so otel fills Hooks when it initialises and
// platform reads it. A hook's signature names otel's types, which this
// package cannot import, so each field holds a func value whose exact
// type otel/platform asserts when it initialises: a hook otel
// registered with another type stops every program that imports
// otel/platform at start-up.
package platformhook

// Table lists the hooks otel registers. Every field is set by otel's
// initialisation.
type Table struct {
	// Tag is func(tag any, opts ...otel.Option) otel.Option.
	Tag any
	// TagOf is func(otel.Option) any.
	TagOf any
	// Tags is func(*otel.Pipeline) []any.
	Tags any
	// Installed is func() *otel.Pipeline.
	Installed any
	// RawBodies is func(on bool) otel.Option.
	RawBodies any
	// DevDetail is func() otel.Option.
	DevDetail any
	// RawBodiesOn is func(*otel.LoggerProvider) bool.
	RawBodiesOn any
	// DevDetailOn is func(*otel.LoggerProvider) bool.
	DevDetailOn any
}

// Hooks is the table otel fills when it initialises.
var Hooks Table

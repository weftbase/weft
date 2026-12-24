// Package platform holds the hooks of package otel that exist for a
// package wrapping otel — the Weftbase platform's wrapper, a local
// viewer, a development harness — rather than for a program that
// records its own runs: tagging the destinations a wrapper hands out,
// finding the installed pipeline, the development switches that record
// provider wire bodies and one span per middleware layer.
//
// It is not for application code: a program installs telemetry, and
// its redactor tells content kinds apart (otel.ContentLog,
// otel.ContentThread, core's), through package otel alone.
//
// The functions reach otel's unexported state through a hook table otel
// fills when it initialises (core/seam's pattern), so otel keeps none of
// them on its own surface. The methods that lived on otel's types are
// functions here taking the value: Tags(p), RawBodiesOn(lp),
// DevDetailOn(lp).
package platform

import (
	"github.com/weftbase/weft/otel"
	"github.com/weftbase/weft/otel/internal/platformhook"
)

// The implementations otel registered (platformhook.Hooks); a
// registration of another type panics here, when the package
// initialises.
var (
	tagHook         = platformhook.Hooks.Tag.(func(any, ...otel.Option) otel.Option)
	tagOfHook       = platformhook.Hooks.TagOf.(func(otel.Option) any)
	tagsHook        = platformhook.Hooks.Tags.(func(*otel.Pipeline) []any)
	installedHook   = platformhook.Hooks.Installed.(func() *otel.Pipeline)
	rawBodiesHook   = platformhook.Hooks.RawBodies.(func(bool) otel.Option)
	devDetailHook   = platformhook.Hooks.DevDetail.(func() otel.Option)
	rawBodiesOnHook = platformhook.Hooks.RawBodiesOn.(func(*otel.LoggerProvider) bool)
	devDetailOnHook = platformhook.Hooks.DevDetailOn.(func(*otel.LoggerProvider) bool)
)

// Tag wraps opts in one otel.Option that carries tag, for a package
// that wraps otel and hands out its own destinations (a store's sink, a
// viewer's endpoint): TagOf recognises the option among the ones it is
// handed, and Tags lists tag for every destination of opts the pipeline
// built — nested in otel.Options, otel.Fallback or otel.Environment
// included, never one Install skipped or a Fallback left unused. The
// tag is opaque to otel; a pointer the wrapper owns is the usual one.
func Tag(tag any, opts ...otel.Option) otel.Option { return tagHook(tag, opts...) }

// TagOf returns the tag of an option Tag built, else nil. It looks at
// o itself only, not inside an otel.Options set.
func TagOf(o otel.Option) any { return tagOfHook(o) }

// Tags returns the tags (Tag) of the destinations p built, in
// destination order, a destination's innermost tag first.
func Tags(p *otel.Pipeline) []any { return tagsHook(p) }

// Installed returns the pipeline otel.Install (or otel.Start without
// otel.NoGlobal) registered globally; nil before that and after its
// Shutdown. A package that wraps otel uses it to tell which pipeline is
// live.
func Installed() *otel.Pipeline { return installedHook() }

// RawBodies records each model call attempt's wire exchange — the
// provider request and response the first-party adapters sent and
// received, headers included minus the credential ones, each body
// capped at 256 KiB — as one weft.raw record per attempt (ADR 0028
// §12), for first-party destinations only (an otel.Sink, or one marked
// otel.FirstParty; never Datadog, Langfuse, or an OTLP or Exporters
// destination without FirstParty, whatever its content setting, and not
// a first-party destination under otel.NoContent). Off by default, and
// refused outside development: it takes effect only when the pipeline
// starts under the dev gate — WEFT_ENV is "dev" (read unless
// otel.NoEnv), or otel.DevMode attests it in code (under NoEnv, or with
// WEFT_ENV unset; an explicit WEFT_ENV other than dev wins, "otel:
// DevMode ignored: WEFT_ENV=<value>"). Otherwise Start logs one WARN
// line naming the cause ("otel: RawBodies ignored: WEFT_ENV is not
// dev", or under NoEnv without DevMode "otel: RawBodies ignored:
// otel.NoEnv reads no WEFT_ENV") and the pipeline behaves as if the
// option were absent: no destination asks for weft.raw, so the
// adapters buffer nothing (core.Reporter.WantsRaw is false). The gate
// is the pipeline's LoggerProvider marker (RawBodiesOn): pass
// Pipeline.LoggerProvider() to weft.LoggerProvider, or rely on
// Install's global registration — a stock SDK provider never records
// raw bodies. Under it a first-party batch destination's log batch is
// capped at 16 records and each export is split at 12 MiB, keeping
// every post under a 16 MiB ingest limit: a raw record is ≈ 650 KiB
// with two full ordinary bodies and at worst ≈ 3 MiB (bodies of control
// bytes, each six bytes in JSON; it is encoded without HTML escaping).
// A destination's ContentConfig.Redact sees each body as
// core.ContentRaw, except a body the adapter recorded with an encoding
// (a non-text body carried encoded): that one is not passed to the
// redactor and rides as recorded — the dev gate is its only guard.
func RawBodies(on bool) otel.Option { return rawBodiesHook(on) }

// DevDetail turns on the development detail level (ADR 0016's
// 2026-10-26 amendment): beside RawBodies, the record shows the whole
// middleware onion. Each model call and tool call gets one "layer
// <name>" span per WrapModel / WrapTools layer (weft.layer.name,
// weft.layer.kind, weft.layer.index; error.type where the layer
// returned an error), nested outer to inner under its chat or
// execute_tool span, a weft.repair event carries the original
// arguments mw.RepairJSON replaced (capped at 4 KiB), and a contained
// tool or middleware panic's stack rides its execute_tool span as a
// weft.panic event (16 KiB) — neither under content off. Off by
// default: a span per layer is 2–6 more spans per call for a signal
// most calls do not need. Like RawBodies it is for development only —
// it takes effect only when the pipeline starts under the dev gate
// (WEFT_ENV=dev read unless otel.NoEnv, or otel.DevMode); otherwise
// Start logs one WARN ("otel: DevDetail ignored: …") and the pipeline
// behaves as without it — and only first-party destinations with
// content on receive the detail: any other destination gets the run
// without its layer spans and without the original arguments. The gate
// is the pipeline's LoggerProvider marker (DevDetailOn), which the core
// asks: pass Pipeline.LoggerProvider() to weft.LoggerProvider, or rely
// on Install's global registration. With the option the agent knows the
// level at New and builds the layer boundaries into its one model
// chain. Through the global provider it cannot (the pipeline may
// register after New): the first run builds a second chain, so the
// WrapModel constructors run twice — a stateful middleware holds two
// states — and a caller streaming Agent.Model() itself (weft/thread's
// compaction summary) gets the plain chain, without layer spans.
func DevDetail() otel.Option { return devDetailHook() }

// RawBodiesOn reports whether the pipeline lp belongs to records
// provider wire bodies: RawBodies(true) and the dev gate at Start
// (WEFT_ENV=dev read without otel.NoEnv, or otel.DevMode unless an
// explicit WEFT_ENV overrules it). It reads the marker the core asks
// (core.Reporter.WantsRaw); the destinations still decide per chain
// (first-party ones only). False for nil.
func RawBodiesOn(lp *otel.LoggerProvider) bool { return rawBodiesOnHook(lp) }

// DevDetailOn reports whether the pipeline lp belongs to records the
// development detail level: DevDetail() and the dev gate at Start. It
// reads the marker the core asks before it starts a layer span or
// keeps a repair's original arguments; the destinations still decide
// (first-party ones with content on only). False for nil.
func DevDetailOn(lp *otel.LoggerProvider) bool { return devDetailOnHook(lp) }

#!/bin/sh
# check-layering.sh — the layering guard:
# weft emits; the platform (github.com/weftbase/weftbase: Studio,
# obsdb, the runtime link, the local exporter, the weftbase CLI)
# stores, shows and controls. The platform imports the framework,
# never the reverse. Fails when any package of this workspace — its
# tests included (go list -deps -test) — depends on a package of the
# platform module.
#
# It also guards core/seam, the engine seams of package core: only
# weft's own engine-side packages may import it (internal/..., thread
# and its non-example subpackages, mcp, otel, core/mw,
# the model adapters and their conformance suite — which read
# seam.ModelRequestsAllowed — and core's external tests), never an
# example, the facade or another user-facing layer;
# and core/seam itself imports nothing but core, core/internal/...,
# OpenTelemetry's trace API (seam.Caller's span, a type core's own API
# uses) and the standard library.
#
# It guards internal/evalhook, the hooks thread gives package eval: a
# Worker on which no tool of the user's runs. Only thread, eval and
# internal/... import it, tests included, so that no other layer can
# make such a Worker; eval itself may not import core/seam.
#
# It guards otel/platform, otel's hooks for a package wrapping otel
# (the Weftbase platform's wrapper, in its own module): no package of
# this workspace imports it outside its tests, and only the tests of
# otel, otel/platform and the model adapters (which record raw bodies
# through platform.RawBodies) do; otel/platform itself imports nothing
# but otel, otel/internal/..., core and the standard library.
#
# And it guards the orchestration read rule: the session layer and the
# engine (every package under thread/ and internal/engine/, so a new
# file is covered without an edit) read a session only through the
# Views (View, ViewAt, Follow, Remains) and the store's Stat, List,
# Inbox and header reads, never its records directly: no Read of a
# store, no Fold of records it read itself. Only the record layer the
# Views are built from is exempt, file by file in record_layer below;
# a code line of any other non-test file there that calls Read, Fold
# or FoldSession fails the guard.
#
# Run from the repository root:  scripts/check-layering.sh   (make layering)
set -eu

GO=${GO:-go}
platform='^github\.com/weftbase/weftbase(/|$| |\.test)'
weft='github.com/weftbase/weft'
seam="$weft/core/seam"
# The packages that may import core/seam, tests included.
seam_users="^$weft/(core|core/mw|core/seam|core/wefttest/conformance|internal(/.*)?|thread|thread/internal/.*|mcp|otel|anthropic|openai|google)\$"
evalhook="$weft/internal/evalhook"
# The packages that may import internal/evalhook, tests included.
evalhook_users="^$weft/(eval|internal(/.*)?|thread)\$"
otelplatform="$weft/otel/platform"
# The packages whose tests may import otel/platform.
platform_test_users="^$weft/(otel|otel/platform|anthropic|openai|google)\$"
# The directories the orchestration read rule covers, from the
# repository root, the record reads it forbids (on code lines; comments
# are not read; crypto/rand's Read is not a record read), and the
# record layer exempt from it: the Views themselves, the fold, a fork's
# copy of its origin's records, Follow's reader and the gated store.
orchestration_dirs='thread internal/engine'
record_reads='\.Read\(|(^|[^A-Za-z0-9_.])(Fold|FoldSession)\('
record_layer='internal/engine/views.go internal/engine/fold.go internal/engine/fork.go thread/watch.go thread/gated.go'

# Fail closed: a `go list` that fails must fail the guard, never read
# as "nothing depends on the platform". An assignment's status is
# checked by set -e; a command substitution in a for list, or the left
# side of a pipeline, is not.
dirs=$($GO list -m -f '{{.Dir}}')

fail=0
checked=0
for dir in $dirs; do
	pkgs=$(cd "$dir" && $GO list -f '{{.ImportPath}}' ./...)
	[ -n "$pkgs" ] || continue
	# One go list per module: every package's dependency closure,
	# tests included, as "<package> <dep> <dep> ...".
	deps=$(cd "$dir" && $GO list -deps -test -f '{{.ImportPath}}' ./...)
	# Every package's direct imports, then (after "|") its tests':
	# "<package> <import> ... | <test import> ...".
	imports=$(cd "$dir" && $GO list -f '{{.ImportPath}} {{join .Imports " "}} | {{join .TestImports " "}} {{join .XTestImports " "}}' ./...)
	# go list leaves out the files a build tag excludes (//go:build live):
	# their import lines are read here, one line per file in the same form.
	tagged=$(cd "$dir" && $GO list -f '{{$p := .}}{{range .IgnoredGoFiles}}{{$p.ImportPath}} {{$p.Dir}}/{{.}}{{"\n"}}{{end}}' ./...)
	tagged=$(printf '%s\n' "$tagged" | while read -r pkg file; do
		[ -n "$pkg" ] || continue
		names=$(awk '
			/^import[ \t]*\(/ { block = 1; next }
			block && /^\)/ { block = 0 }
			(block || /^import[ \t]/) && match($0, /"[^"]+"/) { printf " %s", substr($0, RSTART + 1, RLENGTH - 2) }' "$file")
		case "$file" in
		*_test.go) echo "$pkg |$names" ;;
		*) echo "$pkg$names |" ;;
		esac
	done)
	imports=$(printf '%s\n%s\n' "$imports" "$tagged")
	deps=$(printf '%s\n%s\n' "$deps" "$(printf '%s\n' "$tagged" | tr ' ' '\n')")
	users=$(printf '%s\n' "$imports" | awk -v seam="$seam" -v ok="$seam_users" '
		{ for (i = 2; i <= NF; i++) if ($i == seam && $1 !~ ok) { print $1; break } }')
	if [ -n "$users" ]; then
		fail=1
		echo "packages that may not import $seam import it:"
		echo "$users" | sed 's/^/    /'
	fi
	eusers=$(printf '%s\n' "$imports" | awk -v hook="$evalhook" -v ok="$evalhook_users" '
		{ for (i = 2; i <= NF; i++) if ($i == hook && $1 !~ ok) { print $1; break } }')
	if [ -n "$eusers" ]; then
		fail=1
		echo "packages that may not import $evalhook import it:"
		echo "$eusers" | sed 's/^/    /'
	fi
	stray=$(printf '%s\n' "$imports" | awk -v seam="$seam" -v weft="$weft" '
		$1 == seam { for (i = 2; i <= NF && $i != "|"; i++) {
			split($i, el, "/")
			if (el[1] !~ /\./) continue
			if ($i == weft "/core" || index($i, weft "/core/internal/") == 1 || $i == "go.opentelemetry.io/otel/trace") continue
			print $i
		} }')
	if [ -n "$stray" ]; then
		fail=1
		echo "$seam imports beyond core, OpenTelemetry's trace API and the standard library:"
		echo "$stray" | sed 's/^/    /'
	fi
	pusers=$(printf '%s\n' "$imports" | awk -v pf="$otelplatform" -v ok="$platform_test_users" '
		{ test = 0
		  for (i = 2; i <= NF; i++) {
			if ($i == "|") { test = 1; continue }
			if ($i == pf && $1 != pf && (!test || $1 !~ ok)) { print $1 (test ? " (tests)" : ""); break }
		} }')
	if [ -n "$pusers" ]; then
		fail=1
		echo "packages that may not import $otelplatform import it:"
		echo "$pusers" | sed 's/^/    /'
	fi
	pstray=$(printf '%s\n' "$imports" | awk -v pf="$otelplatform" -v weft="$weft" '
		$1 == pf { for (i = 2; i <= NF && $i != "|"; i++) {
			split($i, el, "/")
			if (el[1] !~ /\./) continue
			if ($i == weft "/otel" || $i == weft "/core" || index($i, weft "/otel/internal/") == 1) continue
			print $i
		} }')
	if [ -n "$pstray" ]; then
		fail=1
		echo "$otelplatform imports beyond otel, otel/internal/..., core and the standard library:"
		echo "$pstray" | sed 's/^/    /'
	fi
	checked=$((checked + $(printf '%s\n' "$pkgs" | wc -l)))
	bad=$(printf '%s\n' "$deps" | grep -E "$platform" | sed 's/ .*//' | sort -u || true)
	if [ -n "$bad" ]; then
		fail=1
		echo "module $dir depends on the platform:"
		echo "$bad" | sed 's/^/    /'
		# Name the packages of this workspace that pull it in.
		for p in $pkgs; do
			if (cd "$dir" && $GO list -deps -test -f '{{.ImportPath}}' "$p") | grep -Eq "$platform"; then
				echo "  via $p"
			fi
		done
	fi
done

for f in $record_layer; do
	if [ ! -f "$f" ]; then
		fail=1
		echo "record-layer file $f is missing: update scripts/check-layering.sh"
	fi
done
orchestration=$(find $orchestration_dirs -name '*.go' ! -name '*_test.go' | sort)
[ -n "$orchestration" ] || { echo "layering: no orchestration file found under $orchestration_dirs" >&2; exit 1; }
for f in $orchestration; do
	case " $record_layer " in *" $f "*) continue ;; esac
	reads=$(grep -nE "$record_reads" "$f" | grep -vE '^[0-9]+:[[:space:]]*//' | grep -vE 'rand\.Read\(' || true)
	if [ -n "$reads" ]; then
		fail=1
		echo "orchestration code reads records directly (read through the Views):"
		echo "$reads" | sed "s|^|    $f:|"
	fi
done

if [ "$checked" -eq 0 ]; then
	echo "layering: no package was checked (scripts/check-layering.sh)" >&2
	exit 1
fi

if [ "$fail" -ne 0 ]; then
	echo "layering: weft must not import github.com/weftbase/weftbase, only weft's engine-side packages import $seam, only thread and eval import $evalhook, only tests import $otelplatform, and orchestration code reads sessions only through the Views (scripts/check-layering.sh)" >&2
	exit 1
fi
echo "layering: ok ($checked packages, tests included, import nothing of github.com/weftbase/weftbase; $seam is imported only by weft's engine-side packages and imports only core, OpenTelemetry's trace API and the standard library; $evalhook is imported only by thread, eval and internal packages; $otelplatform is imported only by otel's, its own and the adapters' tests; orchestration code reads sessions only through the Views)"

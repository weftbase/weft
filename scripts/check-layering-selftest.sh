#!/bin/sh
# Exercises check-layering.sh's core/seam and internal/evalhook rules and
# its orchestration read rule, so the guard cannot rot green: a copy of
# the working tree reads green, each planted import of core/seam or of
# internal/evalhook from a package that may not use it, or of a non-core
# package from core/seam, fails the guard naming it, and so does a record
# read planted in orchestration code.
# Run by CI's layering job and `make layering-selftest`.
set -eu

cd "$(dirname "$0")/.."
GO=${GO:-go}
export GO
seam=github.com/weftbase/weft/core/seam

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

# The working tree's tracked and new files, so the guard and the tree
# under test are the change being reviewed, not HEAD.
mkdir "$tmp/tree"
git ls-files -z --cached --others --exclude-standard | xargs -0 tar -cf - | tar -xf - -C "$tmp/tree"

run_guard() {
  (cd "$tmp/tree" && sh ./scripts/check-layering.sh 2>&1)
}

# plant <file> <package clause> <import> <expected text>: the guard
# must fail on the planted file and name <expected text>; the file is
# removed afterwards.
plant() {
  printf '%s\n\nimport _ "%s"\n' "$2" "$3" > "$tmp/tree/$1"
  if out="$(run_guard)"; then
    echo "FAIL: $1 importing $3 read green:" >&2
    echo "$out" >&2
    exit 1
  fi
  echo "$out" | grep -qxF "$4" || {
    echo "FAIL: the guard failed without naming $4:" >&2
    echo "$out" >&2
    exit 1
  }
  rm -f "$tmp/tree/$1"
}

echo "selftest 1/8: the tree reads green"
out="$(run_guard)" || {
  echo "FAIL: the unchanged tree failed the guard:" >&2
  echo "$out" >&2
  exit 1
}
echo "$out" | tail -1

echo "selftest 2/8: the facade importing core/seam fails"
plant zz_selftest.go "package weft" "$seam" "    github.com/weftbase/weft"

echo "selftest 3/8: an example's test importing core/seam fails"
plant examples/getting-started/zz_selftest_test.go "package main" "$seam" "    github.com/weftbase/weft/examples/getting-started"

echo "selftest 4/8: core/seam importing beyond core, the trace API and the standard library fails"
plant core/seam/zz_selftest.go "package seam" "github.com/weftbase/weft/core/wefttest" "    github.com/weftbase/weft/core/wefttest"

echo "selftest 5/8: orchestration code reading a store's records fails"
f=internal/engine/delegation.go
cp "$tmp/tree/$f" "$tmp/orig"
printf '\nfunc zzSelftest(p Delegator) { _, _ = p.Store.Read(context.Background(), journal.SessionKey{}, 0, 0) }\n' >> "$tmp/tree/$f"
if out="$(run_guard)"; then
  echo "FAIL: a record read in $f read green:" >&2
  echo "$out" >&2
  exit 1
fi
echo "$out" | grep -q "^    $f:[0-9]*:func zzSelftest" || {
  echo "FAIL: the guard failed without naming the read in $f:" >&2
  echo "$out" >&2
  exit 1
}
cp "$tmp/orig" "$tmp/tree/$f"

echo "selftest 6/8: eval importing core/seam fails"
plant eval/zz_selftest.go "package eval" "$seam" "    github.com/weftbase/weft/eval"

echo "selftest 7/8: another layer importing internal/evalhook fails"
plant mw/zz_selftest.go "package mw" "github.com/weftbase/weft/internal/evalhook" "    github.com/weftbase/weft/mw"

echo "selftest 8/8: an import behind a build tag fails"
for hook in core/seam internal/evalhook; do
	plant mw/zz_selftest.go "$(printf '//go:build live\n\npackage mw')" "github.com/weftbase/weft/$hook" "    github.com/weftbase/weft/mw"
done

echo "layering selftest: the core/seam, internal/evalhook and orchestration read rules behave"

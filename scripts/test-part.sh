#!/usr/bin/env bash
# One part of the race suites, for CI's parallel jobs (make test-part).
#
#   scripts/test-part.sh ./thread 2/3   every third test of one package,
#                                       from the second on
#   scripts/test-part.sh rest           every other package of the workspace
#   scripts/test-part.sh list ./thread 2/3   the names a part runs
#
# The parts together are `make test` and `make views-verify`: a part's
# binary is built once and runs twice, the second time with
# WEFT_VIEWS_VERIFY=1. scripts/test-part-selftest.sh checks that the parts
# ci.yml names leave no test and no package out.
set -euo pipefail
GO=${GO:-go}
TIMEOUT=${TEST_TIMEOUT:-20m}
SPLIT='internal/engine|thread' # the packages ci.yml runs in parts

names() { # names <binary> <i/n>
  local i=${2%/*} n=${2#*/} all
  [[ $i =~ ^[0-9]+$ && $n =~ ^[0-9]+$ ]] && ((i >= 1 && i <= n)) || { echo "test-part: bad part $2" >&2; return 1; }
  all=$("$1" -test.list .)
  grep -E '^(Test|Fuzz|Example)' <<<"$all" | awk -v i="$i" -v n="$n" 'NR % n == i % n'
}

case ${1:?package, rest or list} in
rest)
  pkgs=$($GO list $($GO list -m | sed 's|$|/...|') | grep -vE "^github.com/weftbase/weft/($SPLIT)$")
  $GO test -race -timeout "$TIMEOUT" $pkgs
  sub=$(grep -E "^github.com/weftbase/weft/($SPLIT)/" <<<"$pkgs")
  WEFT_VIEWS_VERIFY=1 $GO test -race -count=1 -timeout "$TIMEOUT" $sub
  ;;
*)
  list=; if [ "$1" = list ]; then list=1; shift; fi
  bin=$(mktemp -d); trap 'rm -rf "$bin"' EXIT
  if [ -n "$list" ]; then $GO test -c -o "$bin/t" "$1"; else $GO test -race -c -o "$bin/t" "$1"; fi
  cd "$1"
  run=$(names "$bin/t" "$2")
  [ -n "$run" ] || { echo "test-part: $1 $2 has no test" >&2; exit 1; }
  if [ -n "$list" ]; then echo "$run"; exit; fi
  echo "$1 $2: $(wc -l <<<"$run") tests, twice"
  re="^($(paste -sd'|' <<<"$run"))\$"
  "$bin/t" -test.timeout "$TIMEOUT" -test.run "$re"
  WEFT_VIEWS_VERIFY=1 "$bin/t" -test.timeout "$TIMEOUT" -test.run "$re"
  ;;
esac

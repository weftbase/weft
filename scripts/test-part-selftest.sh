#!/usr/bin/env bash
# Checks that the parts .github/workflows/ci.yml runs are the whole suite:
# every package of the split has all its parts, and the parts of a package
# hold each of its tests exactly once.
set -euo pipefail
cd "$(dirname "$0")/.."
GO=${GO:-go}
parts=$(sed -nE 's/^ +part: \[(.*)\]$/\1/p' .github/workflows/ci.yml | tr ',' '\n' | sed -E 's/^ *"?//; s/"? *$//')
grep -qx rest <<<"$parts" || { echo "ci.yml does not run the part rest" >&2; exit 1; }
split=$(sed -nE "s/^SPLIT='([^']*)'.*/\1/p" scripts/test-part.sh | tr '|' '\n')
[ -n "$split" ] || { echo "test-part.sh names no package to split" >&2; exit 1; }
extra=$(grep -vx rest <<<"$parts" | awk '{print $1}' | sort -u | sed 's|^\./||' | comm -13 <(sort <<<"$split") -)
[ -z "$extra" ] || { echo "ci.yml splits a package that test-part.sh runs in rest: $extra" >&2; exit 1; }
for p in $split; do
  own=$(awk -v p="./$p" '$1 == p {print $2}' <<<"$parts")
  got=$(for i in $own; do scripts/test-part.sh list "./$p" "$i"; done | sort)
  want=$($GO test -list . "./$p" | grep -E '^(Test|Fuzz|Example)' | sort)
  if [ "$got" != "$want" ]; then
    echo "the parts of ./$p in ci.yml are not its whole suite:" >&2
    diff <(echo "$want") <(echo "$got") | head -20 >&2
    exit 1
  fi
  echo "./$p: $(wc -l <<<"$want") tests in parts $(paste -sd' ' <<<"$own")"
done

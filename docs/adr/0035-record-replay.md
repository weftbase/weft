# ADR 0035 — Record/replay: the five-digit sequence pad

- Status: decided (2026-09-26), amendment to ADR 0017

*(Editor's note: this file is an amendment to ADR 0017,
[`0017-testing-conventions.md`](0017-testing-conventions.md). It was
filed as a second `0017-record-replay.md` and renumbered to 0035 on
2026-11-13 so no two ADRs share a number; its content is unchanged.
The decision it amends is that file's "The file" section and its C5
register row.)*

## Amendment (2026-09-26 — the sequence pad widens to five digits)

The filename's sequence field pads to five digits: `<seq:05d>`. The
replayer loads fixtures in directory-listing (lexical) order and
groups them per key in that order, and a three-digit pad sorted
`1000-x.json` before `999-x.json` — so a 1000+-request recording
whose identical key recurred across the boundary replayed out of
order. Replay matches on the key inside the file, never the name, so
fixtures recorded under the old pad still replay unchanged; only
newly recorded names differ (the committed fixtures were renamed for
consistency, git-history preserves the old ones).

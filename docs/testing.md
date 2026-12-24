# Testing weft

Every kind of test weft has, in one place: what each one proves, the
command, when it runs, how long it takes, its knobs, and what to do when
it fails. The sources are the `Makefile`, `.github/workflows/ci.yml`,
`.github/workflows/soak.yml`, `scripts/` and the test helpers. When this
page and one of them disagree, the source wins; fix this page in the same
change.

Durations were measured on a 16-thread Linux workstation with a warm
build and module cache. Other work was running on the machine at the
time, so read them as approximate. A cold cache adds a few minutes to
the first Go run, and CI's shared runners are slower.

## At a glance

| Layer | Command | Every push (CI) | Nightly | Release gate | Minutes (approx.) |
|---|---|---|---|---|---|
| Format | `make fmt` | no (lint covers gofmt) | — | yes | < 1 |
| Vet | `make vet` | yes (`test` job) | — | yes | < 1 |
| Lint | `make lint` | yes (`lint` job) | — | yes | < 1 (cached) |
| Vet + lint + layering + the race suite | `make check` (`vet lint layering test views-verify`) | the same targets, as separate jobs | — | yes | ~10 (with `views-verify`) |
| Engine and thread suites, every Views read verified, `-race` | `make views-verify` | yes (`test` jobs, in parts) | — | yes | ~7 (measured on a loaded machine, 2026-12-14) |
| Unit + contract + examples, `-race` | `make test` | yes (`test` jobs, in parts, Go 1.26.x and stable) | — | yes | ~2.3 |
| Offline kill switch | `make offline` | yes (`offline` job) | — | yes | ~1 |
| Out-of-module journal store | `make extstore` | yes (`extstore` job) | — | yes | < 1 |
| Fuzz, core | `make fuzz` | yes (`fuzz` job) | — | yes | ~1.2 |
| API compatibility | `make apidiff-all` | yes (`apidiff` job, with `apidiff-selftest`) | — | yes | < 1 |
| Generated facades | `make generate` + `git status` | via `TestFacadesAreComplete` in `make test` | — | yes | < 1 |
| Loaded stress | `make stress` | no | — | yes (and before pushing concurrent code) | not timed |
| Race soak (thread, journal, engine) | `make soak` | no | yes (`soak.yml`, 03:17 UTC) | no | not timed (est. 25) |
| Go floor | `GOTOOLCHAIN=go1.26.0 make build vet` | partly (the matrix runs the newest 1.26.x) | — | yes | < 1 |
| Live adapter conformance | `make live` | **never** (needs keys, costs money) | — | by hand, at release time | depends on the provider |
| The arena | `make check-dev` in `../weft-arena` | no (separate repo) | — | by hand; not for format 8 yet (§9) | not timed |
| Journal suites, the journal exit gate | `go test -race -count=5 -cpu 1,2,4 -timeout 90m ./journal/... ./internal/engine/...` (one pass is in `make test`) | one pass, in `make test` | — | yes | not timed since the move (§10) |
| Fuzz, journal | `make fuzz-journal` | yes (`fuzz` job) | — | yes | ~2 |
| CI's parts are the whole suite | `make test-part-selftest` | yes (`test-parts` job) | — | yes | < 1 |

CI (`ci.yml`) runs on every push to `main` and on every pull request.
The platform's gates (its server, store and CLI) are weftbase's
(github.com/weftbase/weftbase, `docs/testing.md`). The soak (`soak.yml`) runs nightly and on manual
dispatch.

---

## Testing your agent

How to test an agent of your own that runs in sessions (synctest or the
`thread/threadtest` kit) is [testing-your-agent.md](testing-your-agent.md).

## 1. The Go suite: `make test`, `make vet`, `make lint`, `make fmt`

**What it proves.** All of weft's Go tests pass under the race
detector, in every module the workspace lists:

| Module (`go list -m`) | Directory | Holds |
|---|---|---|
| `github.com/weftbase/weft` | `.` | the facades, adapters, `mcp`, `mw`, `wefttest`, `thread`, `journal` (and its stores and suites), `internal/engine`, `otel`, `version` |
| `github.com/weftbase/weft/core` | `core` | the loop, `core/mw`, `core/seam`, `core/wefttest`, `core/wefttest/conformance` |
| `github.com/weftbase/weft/examples/otel` | `examples/otel` | the OTel example |

`build`, `vet` and `test` hand every module to **one** `go` invocation
(`PKGS`: each module's path with `/...`, which `go.work` resolves), so
the modules' packages build and run side by side and the slowest
package bounds the wall clock, not the sum of the modules. `lint`, `fmt`
and `tidy` are per-module tools and loop over the module directories
(`MODULES = go list -m -f '{{.Dir}}'`):

```sh
make check  # vet, lint, layering, test, views-verify: the local gate in one command
make test   # go test -race -timeout 20m <every module>/...   (TEST_TIMEOUT, CI's value)
make vet    # go vet <every module>/...
make lint   # golangci-lint run per module, using .golangci.yml at the root
make fmt    # go fmt ./... per module  (rewrites files; commit the result)
make build  # go build <every module>/...
```

`make lint` needs `golangci-lint` v2.14.0, the version `ci.yml` pins:
`go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.14.0`.
The target puts `$(go env GOPATH)/bin` at the end of `PATH`, so a
`golangci-lint` already on `PATH` takes precedence. An older release can
fail every import with "could not load export data" when the Go
toolchain is newer than the linter.

**When it runs.** On every push. CI's `test` jobs run `make vet build` and
the race suites under Go 1.26.x and stable, side by side in parts
(`make test-part PART="./thread 1/3"`): `internal/engine` and `thread` are
split by test name, and `PART=rest` is every other package. A part builds its
tests once and runs them with and without `WEFT_VIEWS_VERIFY=1`, so the parts
together are `make test` and `make views-verify`. The list of parts is in
`ci.yml`; `make test-part-selftest` fails when it leaves a test out. The `lint` job runs golangci-lint per module.

**Measured** (2026-11-13, `-race -count=1`, an idle machine): `make test`
138 s of wall clock. `make test` passes `-timeout 20m`, the value CI
passes (`TEST_TIMEOUT ?= 20m` in the Makefile; raise it per invocation
with `make test TEST_TIMEOUT=30m`). The slowest package is
`internal/engine` (~130 s): its segment-cap tests fill a session to
`journal.MaxSegmentRecords` (`TestBusyRollbackFullSegment` ~37 s,
`TestUnusableModelAnswer` ~23 s, `TestCancelFitsRecordedAnswer` ~21 s,
`TestChainFitsTheSegment` and `TestTurnStartNeedsRoom` ~13 s each).
Then `thread` (~56 s), `journal/sqlitestore` (~45 s, the kill suite
with its process rows), `core` (~34 s), `otel` (~13 s),
and `journal/memstore` (~10 s).

**A run and a session agree.** `TestRunAndSessionAgree`
(`thread/run_and_session_test.go`) runs one agent both ways, by
`Agent.Generate` and by a session, and compares what ran, what the model
read, the usage and the result. The engine applies the loop's rules itself,
so a change to a rule in `core/loop.go` or in the engine's plan needs a row
there. A row may list a difference with its reason; one not listed fails.

**Keeping it fast.** The time is in a few dozen tests, and they run in
parallel where that is safe:

- A matrix whose cells each build their own store and session (the
  kill suite's rows, the conformance rows) marks its subtests
  `t.Parallel()`, so the cells overlap instead of queueing.
- An independent slow top-level test (the full-segment tests, the
  conformance tables, the kill matrices) is `t.Parallel()` too.
- **Not** parallel, on purpose: a test that measures process-wide
  allocation (`runtime.MemStats`, `testing.AllocsPerRun` — another
  test's garbage would be counted), one that asserts an upper bound on
  elapsed time, and one that sets a package variable, an environment
  variable or a global (`slog.SetDefault`, the OTel globals).
- A property test over many inputs keeps one seeded generator (a
  failure names the same input every run) and spreads the checks over
  the processors (`TestClosedPrefixStringsGrowByPrefix`).

**Knobs.** These are standard `go test` flags. To narrow a run, go to
the module and pass them yourself:

```sh
go test -race -run '^TestToolEventOrderRule$' -count=1 -v ./core/
cd core && go test -race -run 'Contract|Order' ./...
go test -short ./thread/...   # skips TestPublicAPINamesNoInternalType (type-checks from source)
```

**What lives in it.**

- **`core/contract_test.go`** pins the promises of the loop. Each test
  names the rule it holds: AGENTS.md's rules 1–13 (for example
  `TestToolEventOrderRule` for rule 3,
  `TestMaxTokensWithToolCallsFailsThemWithoutExecuting` for rule 11, and
  `TestModelStreamContractViolations` for rule 7), the record contract,
  and every model-visible text. The convention comes from AGENTS.md:
  **add a test here for any promise you add or change.** A change to a
  model-visible string fails one of these tests by design (rule 5 needs
  an ADR).
- **Godoc examples are tests.** `go test` runs every `Example…` function
  that has an `// Output:` comment and compares what it prints, for
  example those in `core/example_test.go` and in each package's
  `example_test.go`. A public feature gets an example, and the
  example is how its documented behaviour stays true.
- **Golden files.** `wefttest.Golden(t, path, got)` compares bytes. Run
  `go test ./… -update` to rewrite the files, then review the diff and
  commit it. The record-contract fixtures have their own flag,
  described in §7.
- **`TestFacadesAreComplete`** (root, `facade_test.go`) fails when a
  generated facade is stale (§8).
- **`thread`'s rules T1–T5** (AGENTS.md) are pinned by `thread`'s own
  tests and by the journal suites (§10): the conformance rows, the kill
  suite and the fence tests.

**Reading a failure.** A failing test prints its name and file:line.
Re-run that one test with `-run '^Name$' -count=1 -v` in its package.
`-count=1` defeats the test cache. For a race report, both stacks are
in the output. For a flake that only appears under load, go to §5.

## 2. The offline gate: `make offline` and `WEFT_MODEL_REQUESTS=deny`

**What it proves.** Every suite in the workspace stays green while
model requests are denied, so no test quietly depends on reaching a
provider.

```sh
make offline   # WEFT_MODEL_REQUESTS=deny go test <every module>/...  (no -race), then make examples
make examples  # every main package under an examples/ directory runs to the end, offline, stdin closed
```

`make examples` covers `examples/*`, `mcp/examples/*` and
`thread/examples/*` (the `session` and `refund-plan` commands); the adapters' own `example/`
commands call the real APIs and are not in it.

**How the switch works.** `seam.ModelRequestsAllowed()` reads
`WEFT_MODEL_REQUESTS` on every call, so a suite can toggle it per test
with `t.Setenv` (`wefttest.NoLiveModels(t)` does exactly that). When it is `deny`, every first-party adapter refuses to
call its provider and yields `weft.ErrModelRequestsDenied`. The switch
guards only clients the adapters build themselves from credentials. A
client injected through an adapter's `Client(c)` option is a test double
by construction and stays reachable. That is why the adapters'
fixture-driven suites pass under deny. `wefttest` models ignore the
switch.

**When.** On every push (the `offline` job, Go stable).
**Measured:** 63 s (no `-race`), before `make examples` joined it.

Export `WEFT_MODEL_REQUESTS=deny` in any shell where you run tests that
must not spend money.

## 3. `wefttest`: scripted models, record/replay, conformance, `live`

These are tools for writing tests, not separate commands. They run inside
`make test`.

- **`wefttest.Script(wefttest.ToolCalls(…), wefttest.Say(…))`** is a
  deterministic model that plays a fixed dialogue, with no network and
  no key. Use it first: almost every test in the repo uses it.
  `wefttest.SteerAt(step, msgs...)` is its counterpart for steering: a
  run option that delivers the messages at that step's drain points and
  nowhere else. `wefttest.Truncated(text)` scripts a step cut off at the
  output-token limit; `wefttest.CheckMiddleware(t, m)` fails the test
  when model middleware `m` drops the inner model's `Info`.
- **`wefttest.NoLiveModels(t)`** keeps one test offline: it sets
  `WEFT_MODEL_REQUESTS=deny` for the test (`t.Setenv`), so an adapter
  built from credentials fails with `weft.ErrModelRequestsDenied`
  before any network I/O. It cannot be used with `t.Parallel`; a
  parallel suite sets the variable once for the process (§2).
- **`wefttest.Record(t, dir, inner)` and `wefttest.Replay(t, dir)`**
  (ADR 0017) record real provider answers once and replay them in every
  later run. Record writes pretty-printed JSON under `dir/<TestName>/`,
  one file per request, keyed by a hash of the canonical request. Replay
  answers from those files and fails loudly on a request it has no file
  for. The switch that turns recording on belongs to your suite, by
  convention `WEFT_RECORD=1`; `wefttest` never reads it. Record spends
  money and never checks `WEFT_MODEL_REQUESTS` (the inner model does).
  Re-recording is the review: read the fixture diff.
- **`wefttest/conformance`** (ADR 0013) is the executable contract every
  provider adapter passes. Each adapter (`openai/`, `anthropic/`,
  `google/`) runs `conformance.Run` offline against recorded wire
  fixtures in its `testdata/*.sse`, served by
  `conformance.FixtureServer`. A file can hold several responses
  separated by `=== response N ===`, and a request past the last
  response fails with a 500 that names the file. Proving that the
  adapters parse the wire is the fixtures' job, not replay's.
  The suite's `delivery_*` rows (design §2.10) feed the transcript
  shapes a `thread.NotifyWhenDone` delivery leaves to the model: the
  notice as a steer after a step's results, a steer misplaced before
  them (core's repair must still answer the calls first), a delivered
  turn start after a final answer, after a turn that ended on a tool
  result, after a turn cut off with a call unanswered, after a user
  message no answer followed, and the Async round trip (receipt,
  notice, `<subagent>_result` call and its answer). Each row checks what
  the adapter was given at the model seam, and, with `Caps.Wire`, the
  request it built: every call is answered at once by its results with
  nothing between, every result answers the call before it, no message
  or text block is empty, and the notice arrives verbatim as user
  content (not dropped, not in the system text, not the assistant's).
  An adapter passes them the way the first-party ones do: set
  `Caps.Wire`, and for a `delivery_*` name return a
  `conformance.WireModel` over a `RecordingFixtureServer` (one recorded
  text answer), with `Read`, the adapter's reader of its request body
  into the neutral `WireRequest` (roles `user`, `assistant`, `tool`;
  parts text, call, result), and `Golden`, a directory for the rows'
  request bodies (`<adapter>/testdata/delivery/<row>.json`, written by
  `go test ./<adapter>/ -update`). A third-party adapter runs the same
  suite: without `Caps.Wire` the rows still check the model seam.
  A live run checks the seam only; the provider accepting the request
  is the rest. The rule "nothing is sent past `MaxDeliveredTurns`" is a
  `thread` test (`TestDeliveryBoundSendsNothing`): no request exists
  for a row to check.
- **The `live` build tag.** `openai/live_test.go`,
  `anthropic/live_test.go` and `google/live_test.go` run the same
  conformance suite against the real API:

  ```sh
  OPENAI_API_KEY=… OPENAI_MODEL=gpt-4o-mini go test -tags live ./openai/
  make live   # every module, -tags live
  ```

  Each test skips when its key is missing. The live suite never runs in
  CI, because CI has no keys and the calls cost money. It is a manual
  step at release time. Never run it from an agent session.

## 4. Fuzz: `make fuzz`, `make fuzz-journal`

**What it proves.** The decoders and the repair paths never panic, and
they keep their invariants on arbitrary input.

| Target | Package | Exercises |
|---|---|---|
| `FuzzToolInvokeArgs` | `core` | a tool's argument decoding |
| `FuzzRepair` | `core` | `weft.Repair` on arbitrary transcripts |
| `FuzzUnmarshalEvent` | `core` | `weft.UnmarshalEvent` (unknown types are errors, never panics) |
| `FuzzMessageUnmarshal` | `core` | message and part JSON |
| `FuzzPartialJSON` | `core` | the streaming partial-JSON closer (partials only grow) |
| `FuzzRawRedaction` | `core` | credential stripping in raw bodies |
| `FuzzCanonicalize` | `journal` | weft canonical JSON |
| `FuzzCanonicalEnvelopeWriter` | `journal` | the canonical envelope encoder |
| `FuzzDecodeEnvelope` | `journal` | record envelopes |
| `FuzzDecodeHeader`, `FuzzDecodeStoredHeader` | `journal` | session headers, offered and stored |
| `FuzzTimeUnmarshal` | `journal` | head timestamps |
| `FuzzParseHash` | `journal` | tagged hashes |
| `FuzzDecodeExportLine` | `journal` | the canonical export form's lines |
| `FuzzDecideSigned` | `internal/engine` | signed decisions |
| `FuzzGrantMatches` | `internal/engine` | grant predicates |
| `FuzzPrompt` | `prompt` | reading and rendering a prompt file |
| `FuzzCase` | `eval` | reading a case file, and its hash after reordering |

```sh
make fuzz                  # the core targets, FUZZTIME (default 10s) each
make fuzz-journal          # every target under ./journal/..., ./internal/engine/..., ./thread, ./prompt and ./eval
FUZZTIME=1m make fuzz      # longer
cd core && go test -run '^$' -fuzz '^FuzzRepair$' -fuzztime 5m .   # one target
```

Go fuzzes one target per invocation, so the targets list themselves
with `go test -list 'Fuzz.*'` and run one at a time. The seed corpora
(`f.Add` plus `testdata/fuzz/<Target>/`) also run as plain tests under
`-race` in `make test`.

**When.** On every push (the `fuzz` job, stable Go, without `-race`).
**Measured:** `make fuzz` 70 s, `make fuzz-journal` 122 s (ten
targets, 2026-11-13), at the default 10 s per target.

**A crasher.** The fuzzer writes the failing input to
`<package>/testdata/fuzz/<Target>/<hash>`, for example
`core/testdata/fuzz/FuzzRepair/…`. CI uploads `core/testdata/fuzz`,
`journal/**/testdata/fuzz` and `internal/engine/**/testdata/fuzz` as the
`fuzz-crashers` artifact. To reproduce it, run
`go test -run '^FuzzRepair/<hash>$' ./core/`. Fix the bug, then
**commit the file as a regression seed**. It runs in every later
`make test`. The committed corpora today are under
`core/testdata/fuzz/` (`FuzzRepair`, `FuzzPartialJSON`) and
`internal/engine/testdata/fuzz/` (`FuzzDecideSigned`). The
`FuzzRepair` seed was added this way.

## 5. Loaded stress: `make stress`

**What it proves.** Concurrent code holds up when the scheduler is
hostile. CI's runners are slow and shared, so timing windows that never
open on a quiet workstation open there once in a few hundred runs.
`make stress` imitates that environment. It starts two CPU-burning
`while :; do :; done` loops, sets `GOMAXPROCS=2`, and runs the
race-detected suites at `-cpu 1,2` (each test once with each value),
`STRESS_COUNT` times, under `-timeout 90m`. A trap stops the burn loops
when it exits.

```sh
make stress                                            # STRESS_PKGS default, STRESS_COUNT=10
make stress STRESS_PKGS=./thread STRESS_COUNT=100      # one package, harder
make stress STRESS_PKGS='./journal/sqlitestore ./internal/engine' STRESS_COUNT=50
```

`STRESS_PKGS` defaults to `./thread/... ./journal/... ./internal/engine/...`
(the platform's packages are stressed in weftbase). The target has no
`-run` variable. To stress a single test, repeat its recipe by hand:

```sh
sh -c '(while :; do :; done) & a=$!; (while :; do :; done) & b=$!; trap "kill $a $b" EXIT; \
  GOMAXPROCS=2 go test -race -count=200 -cpu 1,2 -run "^TestGrantLifetime$" ./thread'
```

**When.** It is not in CI. Run it **before pushing anything
concurrent** (for example `STRESS_PKGS=<your packages>
STRESS_COUNT=50`) and as a release gate. The default run executes
every package ten times inside the 90-minute `-timeout`, which applies
to each package's whole run. It was not timed end to end since the
journal packages joined it.

## 6. The nightly race soak: `make soak`

**What it proves.** The kill matrix, the lease and inbox races and the
child sessions' scheduling tests (`MaxSubagents`) are where a single pass can
miss a flake. The soak runs `thread`, the journal (its stores, the conformance
and kill suites) and the engine ten times over under the race detector.

```sh
make soak
# = go test -race -count=10 -timeout 90m ./thread/... ./journal/... ./internal/engine/...
```

**When.** Nightly. `.github/workflows/soak.yml` runs `make soak` on
cron `17 3 * * *` (03:17 UTC) and on `workflow_dispatch`, with a
120-minute job limit. It is too slow to run on every push. Locally,
expect it to take roughly 25 minutes: one `-race` pass of those
packages takes about 2.2 minutes here, bounded by `internal/engine`
(§1). This was not timed end to end. To reproduce a soak failure, run
the named test with `-count=50` and then under `make stress` (§5).

## 7. Record-contract fixtures

`docs/record-contract.md` describes what the pipeline emits and what
a store reads. The page stays here (weft emits the records); the tests
that pin it live with the store, in weftbase (github.com/weftbase/weftbase):

- `TestRecordContractDocNames` (weftbase `obsdb/contract_test.go`,
  reading this page and weft's `core`, `otel` and `thread` sources
  through `go list -m`) fails when the page names a `weft.*` or
  `gen_ai.*` key that no emitter or reader uses, or when the store's
  model uses a key the page does not name.
- `TestContract` checks every case in weftbase's
  `obsdb/testdata/contract/<case>/`: a real OTLP/JSON export of weft's
  pipeline and `expect.json`, the run rows a conforming store derives
  from it. Regenerate them there with
  `go test ./obsdb -run 'TestContract$' -update-contract`, against the
  weft checkout the workspace resolves.

A change to the records here is a change to that page in the same
commit, and a fixture regeneration in weftbase.

## 8. API stability and generated code

```sh
make apidiff-all     # every go.work module vs its own last tag (CI)
make apidiff-core    # core vs the newest core/v* tag — enforced
make apidiff         # the root vs the newest v* tag — reported, never fatal
make apidiff-selftest  # the gate's own failure modes: a broken tree must fail it
APIDIFF_STRICT=1 make apidiff-all   # release check: every module builds from published tags
```

`make tools` installs the pinned `apidiff`. Policies live in
`scripts/apidiff.sh`. `core` is **enforced**: an incompatible change
fails unless its exact apidiff line is listed in `core/.apidiff-allow`.
Only a deliberate, source-compatible widening may be listed there, and
only before 1.0. The file is reset at each tag, and renames always fail.
The root module is **reported**: its pre-freeze layers may break, but a
break makes the next tag a minor bump with a breaking CHANGELOG entry.
`examples/*` are skipped. A module added to `go.work` without a policy
fails the gate. CI runs the self-test first, then `scripts/apidiff.sh ""
all`. **Measured:** `make apidiff-all` took 12 s, with apidiff already
installed. Its last line reads `apidiff: every workspace module passed
its gate`.

**Facades.** The root package, `mw`, `wefttest` and
`wefttest/conformance` are generated from `core`
(`internal/cmd/genfacade`, ADR 0027). After changing core's exported
API, run `make generate` (`go generate ./...`) and commit the
result. `TestFacadesAreComplete` fails in `make test` while a facade is
stale. Before a release, `make generate && git status --short` must
print nothing. **Measured:** under a second.

**The Go floor.** `go.work` and `go.mod` say `go 1.26.0`. CI's matrix
runs the newest 1.26.x and stable, but not 1.26.0 itself, so the
release checks the floor by hand:

```sh
GOTOOLCHAIN=go1.26.0 make build vet   # downloads go1.26.0 once into the module cache
GOTOOLCHAIN=go1.26.0 make test        # the stricter form
```

**Measured:** `GOTOOLCHAIN=go1.26.0 make build vet` took 12 s, with
the go1.26.0 toolchain already in the module cache.
Also run `make tidy` and then `git status --short`; no `go.mod` or
`go.sum` should change.

## 9. The arena (`../weft-arena`)

weft's own tests prove each promise in isolation. The arena is a
separate repository and harness that checks the framework the way a
user meets it. It has catalogued scenarios over every module, mapped to
tracked features. `weft-arena coverage` fails on a
feature that no scenario covers. The scenarios run offline (scripted
`wefttest` models, deterministic) or live through provider profiles.
They can be driven from a CLI, a browser UI, or MCP. It pins the published weft tags
(`make check`, `GOWORK=off`). `make check-dev` runs the same gate
against a sibling `../weft` checkout through `go.work`.

```sh
cd ../weft-arena
make check-dev                                   # vet, go test, every offline scenario, coverage vs ../weft
go run ./cmd/weft-arena run --suite approvals18 --offline
```

For profiles, the live suite and the UI, see the arena's own README.
Live runs call real providers; keep them out of weft's gates.

The arena is not yet ported to format 8 (0.27); until it is, it is not a
gate of this release.

## 10. The journal suites: `journal` and `internal/engine`

The format-8 journal (`journal`, public), its two stores
(`journal/memstore`, `journal/sqlitestore`), the store suites
(`journal/journaltest`), the engine that advances a session
(`internal/engine`, with its test doubles in `internal/engine/enginetest`)
and the measurements (`internal/measure`) are packages of the
root module, so `make test` runs them with everything else. Their suites:

| Suite | Where | Proves |
|---|---|---|
| Store conformance | `journaltest.Suite`, called from `journal/memstore/conformance_test.go` and `journal/sqlitestore/conformance_test.go` | every numbered conformance row (1–20 but 16) and every typed error of `journal.Store`, through the interface alone, on a store clock the suite moves (no wall clock, no sleeps) |
| Engine | `internal/engine/*_test.go` | fold, plan, the executor, the lease timer, recovery by class, approvals, cancel, adopt, the cache (`Views`) and its change wait (`Views.Follow`: the signal of each write kind, none for a change of the lease alone, reads coalesced per notify generation, the shared Stat poll and its backoff, no leak, a race stress); on a `ManualClock` (the cache's timers on `fakeTimers`, fired by the test), every wait bounded by `testWait` (10 s) so a hang fails |
| Kill suite | `journaltest.Kill` (`journal/journaltest/kill*.go`), called as `TestKill` from the same two files | row 16 and the invariants I1–I9: every scenario path killed at every boundary (row `KillMatrix`), twice (`DoubleKill`), with zombies, failed appends, model calls longer than the TTL and two pollers of `Wakes().Due`, on memory and SQLite |
| Process rows | `TestKill/ProcessKill`, `TestKill/ProcessZombie` (`journal/journaltest/kill_process.go`), with `Kill.Shared` set | the same on SQLite with a real second process killed with SIGKILL |
| Out-of-module store | `make extstore` (`internal/testdata/extstore`) | a store outside the module implements `journal.Store` through the public API alone and passes `Suite` and `Kill`, process rows included (§11) |
| Fuzz | `make fuzz-journal` | the canonical encoders and the decoders of envelopes, headers, export lines, hashes and times; the engine's signed decisions and grant predicates |

**Views verify mode.** With `WEFT_VIEWS_VERIFY=1` set when an `engine.Views` is built, every read through it also reads the session from seq 0, folds it, and panics when the view it served differs. `make views-verify` runs the engine and thread suites that way, and `make check` and CI's `test` jobs run it.

**The re-exec child.** A process row runs the test binary itself as
the second process (`-test.run=^$`): the package's `TestMain` calls
`Kill.Child` first, which sees `WEFT_JOURNALTEST_CHILD` set (the
child's instructions, as JSON) and runs one wake instead of the tests.
Parent and child talk over two pipes (fd 3 and 4): the child reports
every model and tool call before it runs, stops at the named boundary
and waits to be killed or resumed. Never set the variable yourself. A
child that goes silent fails the test after `testWait` (1 min).

**Heavy rows run once per invocation.** The process rows call
`runHeavyOnce`: under `-count=N` or several `-cpu` values, the later
passes skip them (`heavy row: runs once per go test invocation`), so
a 15-pass gate runs them once without making them optional. Every
other row, the two-poller row included, runs on every pass.

**Run counts.** `Kill.Run` logs the runs it checked per row
(`runs: KillMatrix A …`) and the total once its subtests end (visible
with `-v`), per store and per pass.

```sh
go test -race -count=1 ./journal/... ./internal/engine/...     # every journal package
go test -race -count=1 -run 'TestKill/KillMatrix' ./journal/sqlitestore
go test -race -count=10 ./internal/engine                      # flake check
make fuzz-journal FUZZTIME=10s                                 # every journal fuzz target
make extstore                                                  # the out-of-module store
# the measurements, on a real disk (not tmpfs; JOURNAL_MEASURE_DIR)
JOURNAL_MEASURE=1 go test -count=1 -v ./internal/measure/...
# the journal exit gate: 15 passes, the kill suite included
go test -race -count=5 -cpu 1,2,4 -timeout 90m ./journal/... ./internal/engine/...
```

**Where the time is.** The kill suite is no longer a package of its
own: `journaltest` holds no tests, and `journal/memstore` and
`journal/sqlitestore` run `Suite` and `Kill` in their own packages, so
the exit gate's kill-suite time now sits in those two packages. **Measured**
(`-race`, one pass, 2026-11-13): `internal/engine` ~130 s (its
full-segment tests, §1), `journal/sqlitestore` ~45 s (with the process
rows), `journal/memstore` ~10 s, `journal` ~3 s. The exit gate (15 passes; the
process rows once) was not timed since the move: expect it to be
bounded by `internal/engine`'s 15 passes.

**A failure.** A kill-suite failure prints the path, the boundary
and the violated invariant, then the boundary trace of every wake
(`w1 claim.before#1 …`); re-run its row with `-run` and `-count=1`. A
fuzz crasher lands in the package's `testdata/fuzz/<Target>/` (for
example `internal/engine/testdata/fuzz/`);
commit it as a regression seed, as for the other fuzz targets (§4).

## 11. A third-party store: `journaltest.Suite` and `Kill`

A store written outside weft implements `journal.Store` (and
`journal.Wakes` if it keeps a wake index) with the `journal` package's
types alone, applies the shared rules in `journal/storerules.go`
(`CheckClaim`, `CheckOffer`, `PrepareBatch`, `JudgeRepeat`, `SealBatch`,
`CheckConsume`, `NextWake`, `LeaseToken`, `LeaseState.Fence`, …), and
proves itself with `journal/journaltest`. `journal/memstore` is the
shortest complete store to read beside them; `internal/testdata/extstore`
is a module outside weft that does exactly this (`make extstore`).

The store's tests give both suites a factory. It returns an `Opener`
for a fresh, empty backing store on the store clock the suite injects:
every time rule of the store must read that clock, never the wall
clock. Every handle the `Opener` returns sees the same data, as a second
connection would.

```go
package mystore_test

func newBacking(t *testing.T, now func() time.Time) journaltest.Opener {
    dsn := freshDatabase(t)                       // your own fixture
    return func(t *testing.T) journal.Store {
        store, err := mystore.Open(dsn, now)      // the store clock is now
        if err != nil { t.Fatal(err) }
        t.Cleanup(func() { store.Close() })
        return store
    }
}

// The process rows need a backing store a second OS process opens by
// name, and the re-exec hook as the first call of TestMain.
var kill = journaltest.Kill{
    New: newBacking,
    Shared: &journaltest.Shared{
        New:  func(t *testing.T) string { return freshDatabase(t) },
        Open: func(dsn string, now func() time.Time) (journal.Store, error) { return mystore.Open(dsn, now) },
    },
}

func TestMain(m *testing.M) {
    kill.Child() // in the re-executed child: runs one wake and exits; elsewhere returns at once
    os.Exit(m.Run())
}

func TestConformance(t *testing.T) { t.Parallel(); journaltest.Suite{New: newBacking}.Run(t) }
func TestKill(t *testing.T)        { t.Parallel(); kill.Run(t) }
```

- `Suite.Run` checks every numbered conformance row but row 16 and every typed error `journal.Store` names, through the
  interface alone. "A repeated offer returns the first row" means the
  row as stored, `Target`, `Attempt`, `From`, `At` and `ConsumedBy`
  included (row 6): weft tells a retry from a reused key by them, so a
  store that returns the repeat's fields, or drops them, fails.
- `Kill.Run` is row 16: weft's engine runs scripted sessions on the
  store and is killed at every boundary, twice, or paused past its
  lease, and the invariants I1–I9 are checked after every run. A store
  whose `Wakes()` returns nil fails it. Leave `Shared` nil to skip the
  process rows (a store no second process can open, like memstore);
  without the `TestMain` hook the process rows cannot start their child.
- `journaltest.CheckSessionCaps(t, store, fill)` checks the two session
  caps the suite leaves out (`MaxSegmentRecords`, `MaxConsumedOffers`):
  `fill` seeds a session's counts behind the interface, since reaching
  them through it takes 50,000 calls.
- Run the suites under `-race`, and several times under `-cpu 1,2,4`
  before calling the store done (the exit gate's shape above).

---

## Before you push

- [ ] `make fmt vet lint test` all exit 0.
- [ ] `export WEFT_MODEL_REQUESTS=deny` in that shell. No test you added
      may need the network: `make offline`, or at least the packages you
      touched under deny.
- [ ] You changed core's exported API: `make generate`, commit it, and
      `make apidiff-core` passes (or the line is justified in
      `core/.apidiff-allow`).
- [ ] You touched concurrent code: `make stress STRESS_PKGS=<your
      packages> STRESS_COUNT=50`.
- [ ] You touched a journal decoder (`journal`, `internal/engine`'s
      signing or grants), or added a message part or event type:
      `make fuzz` / `make fuzz-journal` with a short `FUZZTIME`.
- [ ] You touched `journal`, a store or `internal/engine`: `make extstore`
      too (the public API is all a third-party store has).
- [ ] The doc that describes the behaviour is updated in the same
      change (AGENTS.md's docs list).

## Before a release

The release recipe bumps the version, tags `core/vX.Y.Z` and then
`vX.Y.Z` and pins the examples. Run these
first, from a clean tree, each exiting 0:

- [ ] `make fmt vet lint test`
- [ ] `make offline` and `make extstore`
- [ ] `make apidiff-all` (core enforced; read the root's report: an
      incompatible line means a minor bump and a breaking CHANGELOG
      entry). After the tags exist, `APIDIFF_STRICT=1 make apidiff-all`.
- [ ] `make generate && git status --short`: no diff.
- [ ] `make tidy && git status --short`: no diff.
- [ ] `GOTOOLCHAIN=go1.26.0 make build vet`: the floor.
- [ ] `make stress`, at the default packages and count.
- [ ] The journal exit gate: `go test -race -count=5 -cpu 1,2,4 -timeout 90m ./journal/... ./internal/engine/...` (§10).
- [ ] `make fuzz` and `make fuzz-journal`.
- [ ] By hand, with keys, outside agent sessions: `make live`.

## When you add a feature

| You add… | Add this test |
|---|---|
| A promise of the loop (an ordering, an error shape, a budget, a model-visible text) | a test in `core/contract_test.go` naming the rule; an ADR if model-visible behaviour changes (rule 5) |
| A public function, option or type | a godoc `Example…` with `// Output:` |
| A message part or event type | a JSON round-trip test, a seed for `FuzzMessageUnmarshal` / `FuzzUnmarshalEvent` (`f.Add` or `core/testdata/fuzz/<Target>/`), and `make generate` |
| A record attribute or record kind | the row in `docs/record-contract.md` (`TestRecordContractDocNames` fails otherwise), and, in weftbase, a case or a regenerated fixture under `obsdb/testdata/contract/` (`-update-contract`) on both backends |
| An adapter behaviour | a recorded `.sse` fixture and a conformance case (ADR 0013) |
| A journal record kind, head field or decoder | a seed for the journal fuzz targets (`f.Add`, or a file under the package's `testdata/fuzz/<Target>/`), a canonical fixture under `journal/testdata/canonical/`, the format reference ([journal-format.md](journal-format.md)) and, when stored bytes change, an ADR 0034 amendment and a CHANGELOG format entry |
| Concurrent code | a race test, and a `make stress` run on its package |
| A provider-facing path | a `WEFT_MODEL_REQUESTS=deny` case: the adapter yields `ErrModelRequestsDenied` |

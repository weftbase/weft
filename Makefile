GO ?= go

# The workspace joins the framework module (the root: facade, adapters,
# thread, otel, mcp, mw, wefttest), the core module (the loop alone;
# its only dependency is the OTel API) and the example modules (ADR
# 0027), so build/test/vet/lint loop over the modules `go list -m`
# reports from go.work. The platform (Studio, obsdb, the runtime link,
# the weftbase CLI) is github.com/weftbase/weftbase, its own
# repository; make layering keeps this one from importing it.
MODULES = $(shell $(GO) list -m -f '{{.Dir}}')

# Every package of every workspace module, as patterns one go command
# takes (go.work resolves them from any directory): build, vet and the
# test targets run the modules in ONE invocation, so their packages
# build and run side by side instead of a module at a time — the
# slowest package bounds the wall clock, not the sum of the modules.
# The module-at-a-time loop stays where the tool is per module (lint,
# tidy, fmt).
PKGS = $(addsuffix /...,$(shell $(GO) list -m))

.PHONY: check build test test-part test-part-selftest views-verify vet fmt lint layering layering-selftest tidy generate live tools apidiff apidiff-core apidiff-all apidiff-selftest offline examples extstore fuzz fuzz-journal soak stress

# The local gate in one command: what to run before claiming done
# (AGENTS.md, "Working in this repo"). The cheap gates first.
check: vet lint layering test views-verify

build:
	$(GO) build $(PKGS)

# The per-package timeout `make test` passes: the one CI's test job
# passes (.github/workflows/ci.yml); internal/engine is the slowest
# package under -race (~2 min: its tests that fill a session to
# journal.MaxSegmentRecords). Override per invocation:
#   make test TEST_TIMEOUT=30m
TEST_TIMEOUT ?= 20m

test:
	$(GO) test -race -timeout $(TEST_TIMEOUT) $(PKGS)

# The engine and thread suites again with every engine.Views read
# checked against a fold of the session read from seq 0
# (WEFT_VIEWS_VERIFY=1, docs/testing.md). CI runs it in parts (test-part).
views-verify:
	WEFT_VIEWS_VERIFY=1 $(GO) test -race -count=1 -timeout $(TEST_TIMEOUT) ./internal/engine/... ./thread/...

# One part of test and views-verify together, as CI's parallel jobs run
# them: PART="./thread 1/3", or PART=rest for every other package.
test-part:
	GO=$(GO) TEST_TIMEOUT=$(TEST_TIMEOUT) scripts/test-part.sh $(PART)

# The parts ci.yml names are the whole suite. CI runs it.
test-part-selftest:
	GO=$(GO) scripts/test-part-selftest.sh

vet:
	$(GO) vet $(PKGS)

fmt:
	for m in $(MODULES); do (cd $$m && $(GO) fmt ./...) || exit 1; done

# Needs: go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.14.0
# (the version ci.yml's lint job pins; a release built with a Go older
# than the toolchain's export data fails every import — v2.13.2 under
# Go 1.27.2). PATH gains GOPATH/bin, last, so the target works from a
# bare shell (as apidiff does) and a golangci-lint already on PATH wins.
lint:
	for m in $(MODULES); do (cd $$m && PATH="$$PATH:$$(go env GOPATH)/bin" golangci-lint run) || exit 1; done

# The layering guard (scripts/check-layering.sh): no package of this
# workspace — its tests included — imports the platform
# (github.com/weftbase/weftbase). The platform imports the framework,
# never the reverse. It also keeps core/seam (the engine seams) to
# weft's engine-side packages, and core/seam's own imports to core and
# the standard library, and the orchestration code (child listing and
# delegation) reading sessions only through the Views. CI runs it.
layering:
	GO=$(GO) scripts/check-layering.sh

# Exercises the layering guard's core/seam and orchestration read rules:
# planted imports and a planted record read must fail it. CI runs it.
layering-selftest:
	GO=$(GO) scripts/check-layering-selftest.sh

tidy:
	for m in $(MODULES); do (cd $$m && $(GO) mod tidy) || exit 1; done

# The facades (the root package, mw, wefttest, wefttest/conformance)
# are generated from core (internal/cmd/genfacade, ADR 0027); run this
# after changing core's exported API. TestFacadesAreComplete fails
# when a committed facade is stale.
generate:
	$(GO) generate ./...

# Pinned tooling — the exact versions CI installs, so a local gate and
# the remote gate can never disagree. go install is idempotent; a warm module
# cache makes this a no-op.
tools:
	$(GO) install golang.org/x/exp/cmd/apidiff@v0.0.0-20260908205506-85c1c2202aba

# The apidiff gate: the framework module vs the last v*
# tag (reported: the pre-freeze layers live in it). The tools target
# installs the pinned apidiff so the gate runs on a machine without a
# pre-existing binary; PATH gains GOPATH/bin for it.
apidiff: tools
	PATH="$$(go env GOPATH)/bin:$$PATH" scripts/apidiff.sh

# The core module vs the last core/v* tag (enforced). Deliberate
# pre-1.0 widenings are listed in core/.apidiff-allow.
apidiff-core: tools
	PATH="$$(go env GOPATH)/bin:$$PATH" scripts/apidiff.sh "" core

# Every module go.work lists, each vs its own last tag and under its
# own policy (scripts/apidiff.sh's header: core is enforced, the root
# is reported, examples skip). A module added to go.work without a
# policy fails here. CI runs this.
#   APIDIFF_STRICT=1 make apidiff-all   # release check: every module
#                                       # builds from published tags
apidiff-all: tools
	PATH="$$(go env GOPATH)/bin:$$PATH" scripts/apidiff.sh "" all

# Exercises the gates' own failure modes — a broken tree must fail
# them, never read green.
apidiff-selftest: tools
	PATH="$$(go env GOPATH)/bin:$$PATH" scripts/apidiff-selftest.sh

# The offline gate (ADR 0013's kill-switch clause): every suite in the
# workspace stays green under WEFT_MODEL_REQUESTS=deny. Adapter suites
# drive their fixtures through injected SDK clients — test doubles by
# construction — so deny still means "no self-built client egress".
offline:
	WEFT_MODEL_REQUESTS=deny $(GO) test $(PKGS)
	$(MAKE) examples

# The runnable examples: every main package under an examples/
# directory of the workspace runs to completion under
# WEFT_MODEL_REQUESTS=deny, stdin closed (scripted models, no key).
# The adapters' example/ commands call the real APIs and are not here.
EXAMPLES = $(shell $(GO) list -f '{{if eq .Name "main"}}{{.ImportPath}}{{end}}' $(PKGS) | grep /examples/)

examples:
	for e in $(EXAMPLES); do WEFT_MODEL_REQUESTS=deny $(GO) run $$e </dev/null >/dev/null || exit 1; done

# The out-of-module store: a module outside weft (internal/testdata/
# extstore, joined to this checkout by replace) implements journal.Store
# through the public API alone and passes journaltest's Suite and Kill,
# process rows included. GOWORK=off: the workspace does not list it.
extstore:
	cd internal/testdata/extstore && GOWORK=off $(GO) test -race -count=1 ./...

# Fuzz every Fuzz* target of the core module, one invocation each (Go
# fuzzes one target at a time), FUZZTIME apiece. A crasher is written
# to core/testdata/fuzz/<Target>/ — commit it as a regression seed.
FUZZTIME ?= 10s
fuzz:
	for f in $$(cd core && $(GO) test -list 'Fuzz.*' . | grep '^Fuzz'); do \
	  (cd core && $(GO) test -run '^$$' -fuzz "^$$f\$$" -fuzztime $(FUZZTIME) .) || exit 1; \
	done

# The journal's decoders of stored and offered bytes join the fuzz gate:
# the canonical encoder, envelopes, headers, head timestamps and the
# export line decoder, and the engine's signed decisions and grant
# predicates, in every package under journal and internal/engine,
# thread's session keys, prompt's files, and eval's cases — one
# invocation each, crashers committed to the package's testdata/fuzz/.
fuzz-journal:
	for p in $$($(GO) list ./journal/... ./internal/engine/... ./thread ./prompt ./eval); do \
	  for f in $$($(GO) test -list 'Fuzz.*' $$p | grep '^Fuzz'); do \
	    $(GO) test -run '^$$' -fuzz "^$$f\$$" -fuzztime $(FUZZTIME) $$p || exit 1; \
	  done; \
	done

# The race soak CI runs nightly (.github/workflows/soak.yml): thread
# on the journal engine and the journal itself (engine, stores,
# conformance and kill suites) ten times under the race detector.
soak:
	$(GO) test -race -count=10 -timeout 90m ./thread/... ./journal/... ./internal/engine/...

# The loaded stress (the pre-push gate for anything concurrent): CI's
# runner is slow and shared, so timing windows that never open on a
# quiet workstation open there once in a few hundred runs. Two busy
# loops beside the race-detected suites, GOMAXPROCS=2 and -cpu 1,2
# approximate it. STRESS_PKGS, STRESS_COUNT and STRESS_TIMEOUT are
# overridable:
#   make stress STRESS_PKGS=./thread STRESS_COUNT=100
# The timeout is per test binary. internal/engine is the slowest: its
# tests near journal.MaxSegmentRecords read the 50,000-record segment on
# every wake, and one count at -cpu 1,2 takes about 16 min on a 16-core
# workstation, so ten take about 160; the timeout leaves half again for
# a busier machine.
STRESS_PKGS ?= ./thread/... ./journal/... ./internal/engine/...
STRESS_COUNT ?= 10
STRESS_TIMEOUT ?= 240m
stress:
	@sh -c '(while :; do :; done) & h1=$$!; (while :; do :; done) & h2=$$!; \
	  trap "kill $$h1 $$h2 2>/dev/null" EXIT INT TERM; \
	  GOMAXPROCS=2 $(GO) test -race -count=$(STRESS_COUNT) -cpu 1,2 -timeout $(STRESS_TIMEOUT) $(STRESS_PKGS)'

# Live adapter tests behind the `live` build tag; never in CI (no keys).
live:
	$(GO) test -tags live $(PKGS)


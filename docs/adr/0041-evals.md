# ADR 0041 — Evals: case files, played on the real worker with the tools held back

- Status: decided (2026-12-24).
- Depends on: ADR 0021 (approvals), ADR 0034 (the journal), ADR 0039
  (definition and worker), ADR 0040 (prompt versions).

## Context

A scripted model proves that the code around the model works. It cannot say
whether a prompt makes a real model do the right thing. That needs live model
calls, several of them, and an agent whose tools do not pay anybody. Recorded
answers do not help: the replay key leaves the system prompt out (ADR 0017),
so a changed prompt gets the old answers and stays green.

## Decision

1. **Evals are a package of weft, `eval`.** "No tool runs" can only be
   promised by the code that starts tools. An outside package would have to
   wrap each tool, and would miss approvals, subagents, `Reconcile`, a tool a
   `ToolSource` adds later, and a call that is run again. The hook is
   internal, so an app cannot switch its tools off by accident. No other
   service is needed: it runs in `go test`.
2. **A trial is a real session on the real worker.** Same loop, same
   approvals, same subagents, same prompt values; a private store in memory.
   Only the answer to a call comes from somewhere else: from the case file, or
   a Go fake. It takes the place of the tool with all its middleware, so
   middleware that writes to a database does not run either. The start and
   the end of the call and its span stay.
3. **No answer ends the trial.** It is broken, not failed. An error made up by
   the test would be something the agent reacts to. And a real tool cannot be
   allowed, not even by a setting: a fake can call the same Go function.
4. **The marks are in the session header.** They say which run, suite, case
   and trial it is, for subagents and forks too. A normal worker refuses such a
   session, so a trial that is imported somewhere can never run its tools.
   Reader level 4 keeps an older weft away from it.
5. **A case is a JSON file, and the format is closed.** JSON is in Go's
   standard library, can be written by a form, and has one meaning: YAML
   turns `no`, `1e3` and a date into other types, which is wrong for expected
   arguments. An unknown field is refused, because a misspelt check that is
   ignored is a test that is always green. A new field needs no new version
   number: an older weft refuses it by name.
6. **Broken is not failed.** `fail` is about the agent, `incomplete` about the
   test. A forbidden call is `fail`, also when the trial broke after it.
7. **weft gates nothing.** Limits (`PassRate`, `MinCases`, `must`) are the
   team's, and none is set by default. The Go test is red or green, and the
   team's CI decides what follows.
8. **No model judges an answer, for now.** A judge costs a second model, needs
   a prompt and cases of its own, and nobody knows how often it is wrong until
   people compared it with their own reading. Checks look at calls and state
   first. A Go check can call a model today. A judge can be added later
   without a change of old files.
9. **Playing needs two yeses.** `WEFT_EVAL=live`, and a token cap. A plain
   `go test` only reads the files.

## Consequences

- An eval says nothing about the tools, nor about a crash in the middle of
  one. Those stay with normal tests.
- A session of a trial, exported, can be read by any weft from 0.29, and
  continued by none.
- The case file and the result file are stored formats. Refusing more than
  today would break saved files, so what is refused is part of format 1.
- `eval` reaches the worker through `internal/evalhook`, which `make layering`
  keeps out of every other package an app can import.

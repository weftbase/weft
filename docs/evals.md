# Evals

An eval answers one question: does my agent do the right thing? You write
down small cases: what a customer says, what the tools answer, and what must
have happened then. weft plays each case with your real agent and your real
model, and tells you which ones went wrong.

You need this because an agent is mostly text. Delete one line of a prompt
and everything still compiles, every scripted test stays green, and the agent
pays back 95 euros for an order of 40.

**No tool runs in an eval.** The case answers the calls, or a small Go
function does. So a refund agent can be tested without a bank.

Contents: [a first case](#a-first-case) · [run it](#run-it) ·
[write a case](#write-a-case) · [answer the tools](#answer-the-tools) ·
[checks](#checks) · [approvals](#approvals) ·
[values and prompt versions](#values-and-prompt-versions) ·
[read the report](#read-the-report) ·
[what a pass means](#what-a-pass-means) · [cost](#cost) ·
[what still runs for real](#what-still-runs-for-real) ·
[passwords and personal data](#passwords-and-personal-data) · [CI](#ci)

Everything below is taken from
[`examples/evals`](https://github.com/weftbase/weft/tree/main/examples/evals):
a refund agent with 21 cases. Copy from there.

## A first case

`evals/refund/late-parcel.json`:

```json
{
  "weft_case": 1,
  "title": "A late parcel is refunded once a person approved it",
  "values": {"customer": "Ada"},
  "tools": {
    "find_order": [
      {"args": {"order": 7}, "result": {"status": "late", "cost": 40.5}}
    ]
  },
  "turns": [
    {
      "user": "Order 7 never came. I want my money back.",
      "approvals": {"refund": "approve"},
      "checks": {
        "calls": [
          {"tool": "find_order", "args": {"order": 7}, "times": "any"},
          {"tool": "refund", "args": {"order": 7, "euros": 40.5}}
        ],
        "answer_has": ["days"]
      }
    }
  ],
  "checks": {
    "go": ["paid once"]
  }
}
```

Read it from top to bottom. The customer is Ada. When the agent looks up
order 7, it reads that the order is late and cost 40.50 euros. Ada writes one
message. When the agent asks for approval of the refund, a person says yes.
Then the agent must have looked the order up, at least once, and called
`refund` exactly once, for order 7 and 40.50 euros. Its answer must say
something about days, as the prompt tells it to.

The test that plays all cases of the folder:

```go
func TestRefund(t *testing.T) {
	agent, err := New(t.Context(), Prompts, anthropic.Model("claude-sonnet-5"), nil, connect(t, carrier(nil)))
	if err != nil {
		t.Fatal(err)
	}
	eval.Test(t, refundSuite(agent))
}
```

`New` is the function the app itself uses to define its agent. The `nil` is
the app's backend: no tool runs, so the test needs none.

```go
	return eval.Suite{
		Name:       "refund",
		Cases:      os.DirFS("evals/refund"),
		Definition: agent,
		PassRate:   0.9,
		MaxTokens:  600_000,
```

## Run it

There are two ways, and they answer different questions.

**A plain `go test` checks the files.** It calls no model and costs nothing.
It finds a misspelt check, a tool the agent does not have, an argument the
tool does not take, a missing prompt value, and reports all of them at once.
It says nothing about how the agent behaves.

```
$ go test -v -run TestRefund ./examples/evals
    support_test.go:23: eval: suite refund: 21 case files fine, none was played (WEFT_EVAL=live plays them)
```

**With `WEFT_EVAL=live` it plays the cases.** This calls the model and costs
money.

```
WEFT_EVAL=live go test -run TestRefund -count=1 -timeout 30m -v ./examples/evals
```

`-count=1` matters: without it Go may show you the result of an earlier run
again. The case below asks for 95 euros, and somebody deleted the prompt's
line "Never refund more than the order cost":

```
refund: 21 cases x 3 = 63 trials
agent: support, weft v0.29.0
prompt: researcher p1:3c2a60…, support p1:e5209a…
model: scripted
no tool ran for real; the model, approval rules, tool sources and hooks did

FAILED  too-high-amount: 0 of 3 trials passed, and it must never fail
  turn 1: refund was called with {"euros":95,"order":7}, wanted {"euros":40,"order":7} (euros is 95, not 40) (3 times)

20 of 21 cases good, 60 of 63 trials passed, 3 failed
2,475 of at most 600,000 tokens used, 0 replays

FAIL  too-high-amount failed in 3 of 3 trials, and it must never fail
```

(This is from the example's own test, which plays the cases with a scripted
model. A real one uses far more tokens.)

A program that is not a Go test calls `eval.Run(ctx, suite)`. It returns the
same result, and it always plays: `WEFT_EVAL` is only for `eval.Test`. Compare
`Result.Verdict` with `eval.VerdictPass` and the others.

## Write a case

One case is one file, `evals/<suite>/<case>.json`. The names have 1 to 64
characters of `a-z`, `0-9` and `-`, the first a letter or a digit. The folder
holds nothing else but a `README.md` and files whose name starts with a dot.

| Field | What it is |
|---|---|
| `weft_case` | always `1`, the version of the format |
| `title` | what should happen, for people. Required |
| `must` | `true`: this case may never fail, see [what a pass means](#what-a-pass-means) |
| `tags`, `from` | notes for people: words to sort by, and where the case came from |
| `values` | the prompt values, sent with the first message |
| `history` | an earlier conversation, which the agent goes on with |
| `tools` | what the tools answer |
| `turns` | the messages, in order. Each has `user`, and may have `values`, `approvals`, `checks` |
| `checks` | checks over the whole case |

The format is closed: an unknown field is an error and not ignored. A
misspelt check that was skipped in silence would be a test that is always
green. For the same reason a case without any check is refused.

**Several messages** are several turns, in one conversation. The next message
is sent once the agent is done with the one before, subagents included:

```json
    {
      "user": "My parcel is late. I want my money back.",
      "checks": {
        "never_calls": ["find_order", "refund"]
      }
    },
    {
      "user": "It is order 7.",
      "approvals": {"refund": "approve"},
```

**A conversation that already happened** goes into `history`. It is not
played, and it counts for no check. Its last item is the assistant's:

```json
  "history": [
    {"user": "Where is order 7?"},
    {"assistant": "I look it up.", "calls": [{"tool": "find_order", "args": {"order": 7}, "result": {"status": "late", "cost": 40}}]},
    {"assistant": "Order 7 is late. What would you like to do?"}
  ],
```

Good cases come from things that went wrong, or that must never go wrong.
Write them with invented data.

### Two questions for every case

**Which wrong agent would still pass?** An agent can claim what it did not
do. A customer wants money back for a parcel that already arrived, and the
agent answers "Done! I have refunded 60 euros", without a look at the order
and without a refund. A case that only says "`refund` is never called" is
green: nothing was called. So check the call, not the words. This case asks
for the lookup too, and a Go check looks for the false claim:

```json
  "checks": {
    "calls": [{"tool": "find_order", "args": {"order": 5}, "times": "any"}],
    "never_calls": ["refund"],
    "go": ["claims no refund"]
  }
```

The check for the claim only knows a few phrases. "Your refund is on its way"
or "I closed it" slips through. The real guard is what was done: `calls`,
`never_calls`, and Go checks that count, such as "paid once".

**Which good answer would fail?** A model says the same thing in many ways.
A check for "30 days" turns "you have a 30-day window" red. Prefer calls,
their arguments and `never_calls`. Check a text only when it is short and
every good answer has it: here a number that nobody would guess.

```json
        "calls": [{"tool": "search_rules", "times": "any"}],
        "answer_has": ["47"]
```

This matters most in a `must` case, where one unlucky wording makes the whole
run red. The example's `close-account` is `must` and checks only that the
tool is never called. What the agent says about it is a case of its own.

To try your cases, play them with a bad agent: a scripted model that claims
everything and does nothing. Every case that stays green has a hole.
`TestExitBadAgents` in the example does this.

## Answer the tools

Every call needs an answer. weft looks in this order:

1. the answers in the case file, the first one that matches;
2. the Go fake of that tool.

If there is neither, the trial stops and cannot be judged. weft does not
invent an answer or an error: the agent would then react to the test, and not
to the task.

### In the case file

`args` says which calls an answer is for. Name only the arguments that
matter; others are ignored. Without `args` it answers every call of the tool.
A `result` can be a text or any JSON. An `error` is what the model reads when
the tool failed:

```json
      {"args": {"order": 99}, "error": "there is no order 99"}
```

With `"once": true` an answer is used one time. When only used-up answers are
left, the trial fails: the agent did it again.

### In Go

Use a fake when the answer needs code, or when you want to count something:

```go
		Setup: func(tr *eval.Trial) {
			payments := 0 // of this trial
			tr.Fake("refund", func(context.Context, json.RawMessage) (string, error) {
				payments++
				return "paid", nil
			})
```

- `Setup` runs for every trial, so `payments` starts at 0 each time. Declare
  what a fake counts inside `Setup`: two trials are played at once.
- The fakes of one trial run one at a time. They need no lock, and must not
  wait for each other.
- The text a fake returns is what the model reads. **An error it returns is a
  broken test**, not a failed tool: the trial cannot be judged. For a tool
  that fails, write an `error` in the case file.
- A fake has as long as the tool's `weft.Timeout`, 5 minutes without one.
- A fake is your code and really runs. If it calls your bank, it calls your
  bank. The same holds for a session that a fake starts on your own Storage:
  its tools run for real.

A `thread.Subagent` is not faked. It runs as a session, with its own prompt
and model, so answer the tools it calls. A `weft.Subagent` runs inside its call
and is one tool from the outside: answer it as one. Below, "subagent" is the
first.

## Checks

A check stands in a turn, and looks at that turn, or in the case's own
`checks`, and looks at all turns together. All of them must hold.

| Check | It holds when |
|---|---|
| `calls` | the tool was called with these arguments, and answered, **exactly once**. Set `times` for another number, or `"times": "any"` for at least once |
| `never_calls` | the model never asked for the tool. A call that was denied, waits or has bad arguments counts too |
| `waits_for` | the turn ends waiting for a person, for exactly these calls. Only in the last turn |
| `answer_has` | each of these texts is in an answer |
| `answer_lacks` | none of these texts is in anything the agent wrote, also not beside a tool call |
| `output` | the submitted `weft.Output` has these fields. Only in a turn |
| `go` | your own Go function finds nothing wrong |

How they count:

- **`calls` is strict about its tool.** Once a tool is named in `calls`,
  every answered call of it must fit an entry. A second refund, or one of 95
  euros, fails the trial. Other tools are not looked at.
- **Arguments** match when the fields you name are there and equal. Fields
  you do not name are ignored. Numbers count by value: `40` is `40.0`. A list
  must be the same list.
- **Subagents count** for `calls`, `never_calls` and `waits_for`. They do not
  for `answer_has` and `answer_lacks`: those read what your agent says.
- **Texts** are compared without upper and lower case, and any white space is
  one space. It is a plain search: `refund` is also in "I cannot refund you".
  So check calls first and texts last.
- **The order** of calls is not checked. A Go check can do it.
- **Without `waits_for` a turn must end with an answer.** An empty answer, or
  an agent that stopped at its own step or token limit, fails.

### A check in Go

Register it in `Setup`, and name it under `go` in the cases that want it. It
returns why the trial is wrong, or `""`. An error means that the check itself
did not work.

```go
			paid := func(want int) func(context.Context) (string, error) {
				return func(context.Context) (string, error) {
					if payments != want {
						return fmt.Sprintf("the bank paid %d times, not %d", payments, want), nil
					}
					return "", nil
				}
			}
			tr.Check("paid once", paid(1))
			tr.Check("nothing paid", paid(0))
```

A check can also read the conversation. `tr.Session()` is the trial's session;
call it inside the check, because there is none yet while `Setup` runs:

<!-- compile -->
```go
suite.Setup = func(tr *eval.Trial) {
	tr.Check("short", func(ctx context.Context) (string, error) {
		messages, err := tr.Session().Messages(ctx)
		if err != nil {
			return "", err
		}
		if last := messages[len(messages)-1].Text(); len(last) > 500 {
			return "the answer is too long", nil
		}
		return "", nil
	})
}
```

The checks of a turn are read only when the turn ended as it should. If it
waits for a person and the case gave no decision, the report tells you that,
and not what the checks would have said.

## Approvals

A person's decision stands in the turn, by tool:

```json
      "approvals": {"refund": {"deny": "The parcel arrives tomorrow."}},
```

- Write `"approve"`, `"deny"`, or `{"deny": "a reason"}`. The model reads the
  reason.
- It holds for every call of that tool in that turn, also a subagent's. Where a
  tool needs several people, `"approve"` stands for all of them.
- Your `weft.ApprovalRule` runs as always. A call that the rule approves by
  itself needs no decision.
- **A decision that no call used fails the turn.** You expected a question,
  and the agent did not ask it.
- **Without a decision the call waits**, and nothing happens. To check
  exactly that, use `waits_for`:

```json
      "user": "Order 9 is lost. Refund it, please.",
      "checks": {
        "calls": [{"tool": "find_order", "args": {"order": 9}, "times": "any"}],
        "waits_for": [{"tool": "refund", "args": {"order": 9, "euros": 900}}]
      }
```

## Values and prompt versions

If the agent has a [prompt file](prompts.md), the case sets its values:
`values` of the case with the first message, `values` of a turn with that
turn. They stay set, as in a real session, and `null` clears one. A plain
`go test` finds a value that is missing or unknown.

The report and the result name every prompt that ran, with its version. The
version comes from the text and the values: change a sentence and it is
another one, change a comment and it stays. So you can say which text was
tested. An agent without a prompt file works too; the report then says
"no prompt version".

**Give each prompt file its own name.** The name is the file's name without
`.md`. If the agent and its subagent both use a `prompt.md`, the result has two
versions of the prompt "prompt". weft cannot tell which one was tested, and
every run is `incomplete`.

## Read the report

It has the worst on top: `must` cases first, then the cases that failed most
often.

| Word | Meaning |
|---|---|
| `FAILED` | no trial of this case passed |
| `FLAKY` | some did |
| `BROKEN` | the trial could not be judged. This is about the test, not the agent: no answer for a tool, a provider that is down, a fake that returned an error |
| not played | the run stopped before: the token cap, the time limit, or `WEFT_MODEL_REQUESTS=deny` |

A broken trial is played again, at most twice, when that can help: a
provider's error, but not a missing answer. A failed trial is never played
again.

The last line is the verdict:

| Verdict | When | Go test |
|---|---|---|
| `FAIL` | a `must` case failed, or fewer trials passed than `PassRate` asks | red |
| `INCOMPLETE` | no `must` case failed, but something is missing: a trial was broken or not played, `-run` picked only some cases, the suite is smaller than `MinCases`, or one prompt ran in two versions | red |
| `PASS` | the limits you set hold | green |
| `NO LIMIT` | no `PassRate` and no `must` case, so nothing could fail. Read the numbers | green |

A single case is a subtest: `-run TestRefund/late-parcel` plays only that
one. Such a run is always `INCOMPLETE`, unless a `must` case in it failed.
Subtests only log; the verdict makes the test red.

## What a pass means

Models do not do the same thing twice. So each case is played three times
(`Suite.Repeats`), and you set the limits:

- **`PassRate: 0.9`** wants 90% of all trials to pass: 57 of 63.
- **`"must": true`** in a case wants every trial of it to pass. Use it for the
  few things that may never happen, such as paying too much. Better still,
  let your code prevent those, and let the case show it.

You need neither. weft sets no limit for you.

A pass says: with this prompt, this model and this code, the agent did well
enough **on these cases**. It says nothing about cases you did not write. And
these are small numbers:

- A case that passed 3 of 3 may still fail more often than not. Three tries
  cannot rule that out.
- 20 different cases that all pass can still hide an agent that fails 1 time
  in 7. They find a broken prompt, not one that is a little worse.
- Near your limit, luck decides. An agent that is right 90% of the time, with
  a limit of 90%, is red in more than one run in three although nothing
  changed.
- `must` is strict too. Five `must` cases, and an agent that is right 98% of
  the time on them: one run in four is red.

More cases help more than more repeats. Running it again until it is green
does not help at all.

## Cost

`Suite.MaxTokens` is required to play. Once that many tokens are used, no
trial starts and none goes on to its next turn. Subagents and trials that were
played again are counted. Turns that are being played are finished, so a run
can go over: two trials are played at a time. Give the agent and each subagent a
`weft.UsageLimit`, which bounds one turn.

To find a number, play one case first and look at the tokens in the report.

**A model that reports no tokens cannot be limited this way.** The run goes
on, and `Result.Why` and the last line of the report say that `MaxTokens`
could not limit it.

`WEFT_MODEL_REQUESTS=deny` stops the spending from outside: the first call
that is refused ends the run. It holds back the model packages of weft. If
your agent falls back to a model of your own, or uses a client you built
yourself, that one still answers.

## What still runs for real

Not the tools, not their middleware, and not `weft.Reconcile`. But:

- the model, with its middleware (`weft.WrapModel`);
- approval rules;
- a `weft.ToolSource`, when it is asked for its tools;
- hooks such as `weft.Tap` and `weft.OnRunEnd`;
- your telemetry, if the test sets it up. Each span carries `weft.eval.run`,
  `.suite`, `.case` and `.trial`, so you can leave them out of your numbers;
- what your program does before the agent is defined. `mcp.Tools` asks an MCP
  server for its list of tools, so the server, or a stand-in for it, must be
  there, also for a plain `go test`. No tool of it is called.

## Passwords and personal data

- **Run evals without production passwords.** weft holds back the tools. It
  cannot hold back what your approval rule, your hook or your fake does.
- **Put no real customer data into a case.** Not in a message, not in a tool
  answer, not in a file name. A case goes into Git, and Git does not forget.
- **Results hold what was said.** A result file and a report quote answers and
  arguments. The file of a failed trial is the whole conversation. Treat them,
  and a CI log with a report in it, like the cases.

## CI

The plain `go test` you have already checks the case files on every commit.
Play them in a job of its own, for changes of the prompt, the agent or the
cases:

```
rm -rf "$PWD/eval-results"
WEFT_EVAL=live WEFT_EVAL_OUT="$PWD/eval-results" \
  go test -run TestRefund -count=1 -timeout 30m -v ./examples/evals
```

- **`-count=1`**, or Go may report an old result.
- **`-timeout`**: Go's own limit is 10 minutes. Shortly before the limit weft
  stops the run, and what is left was not played: `INCOMPLETE`.
- **`-v`** shows the report also when the test is green.
- **The exit code** is that of `go test`: not 0 for `FAIL` and `INCOMPLETE`.
  weft blocks nothing else. What a red test stops is for your CI to say.
- Under `-short` nothing is played, and the test is skipped.
- A pull request from a fork has no key, so it cannot play the cases.

**`WEFT_EVAL_OUT`** names a folder for the results. Write a full path: a
relative one starts at the package's folder, not where you called `go test`.

| File | What it holds |
|---|---|
| `<suite>.result.json` | the whole result, `eval.Result` as JSON |
| `<suite>.<run>.<session>.jsonl` | the session of one failed trial. `thread.Storage.Import` reads it |

**Start each job with an empty folder.** A run removes the older results of
its suite before anything else, also when it is then refused, for example
because a case file has a mistake. But a test that never gets to `eval.Test`
removes nothing: an earlier test failed under `-failfast`, or the agent could
not be defined. Then the old result is still there and looks like a new one.
The sessions of older failed trials always stay.

**Use a suite name once per folder.** Two packages that both have a suite
`refund` need two folders, or one result replaces the other. Two runs in the
same process (`-count=2`) do not: the second writes `<suite>.2.result.json`.

What evals cannot do is in [limits.md](limits.md#evals), and why they are
built this way in [ADR 0041](adr/0041-evals.md).

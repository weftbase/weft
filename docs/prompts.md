# Prompt files

Keep an agent's instructions in a Markdown file, with named values that
each message can set.

- You change the text without touching code.
- A run keeps the text it started with until it ends, also when you
  deploy a new file in the middle.
- You can see afterwards which version of the text a run used.

Package `prompt` reads and renders the file. Package `thread` uses it for
sessions. Without a session you render the text yourself
([below](#without-a-session)).

Contents: [a complete example](#a-complete-example) ·
[the file](#the-file) · [the text](#the-text) ·
[values in a session](#values-in-a-session) ·
[subagents and `Delegate`](#subagents-and-delegate) ·
[deploys](#a-deploy-while-a-run-is-open) ·
[which version ran](#which-version-ran) ·
[without a session](#without-a-session) · [testing](#test-a-prompt) ·
[errors](#errors) · [personal data](#personal-data) · [limits](#limits) ·
[moving an existing agent](#move-an-existing-agent-to-a-prompt-file)

## A complete example

`prompts/support.md`:

```markdown
---
values:
  customer: string
  tone:
    type: string
    default: friendly
    description: how the agent speaks
  vip:
    type: boolean
    default: false
---
You help {{.customer}}. Be {{.tone}} and short.
{{- if .vip}}
This customer may ask for a refund without a manager.
{{- end}}
```

`main.go`, beside the `prompts` directory. It runs offline on a scripted
model; put a provider's model in its place and nothing else changes.

<!-- compile -->
```go
package main

import (
	"context"
	"embed"
	"fmt"
	"log"

	"github.com/weftbase/weft"
	"github.com/weftbase/weft/prompt"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/wefttest"
)

//go:embed prompts
var prompts embed.FS

// newSupport builds the definition the program serves.
func newSupport(model weft.Model) (*thread.Definition, error) {
	p, err := prompt.Load(prompts, "prompts/support.md")
	if err != nil {
		return nil, err // names the file, the line and the reason
	}
	return thread.Define("support", weft.New(model), thread.Instructions(p))
}

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	support, err := newSupport(wefttest.Script(wefttest.Say("It ships today.")))
	if err != nil {
		return err
	}
	st := thread.Memory()
	defer st.Close()
	worker, err := thread.NewWorker(st, support)
	if err != nil {
		return err
	}
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	go worker.Run(ctx)

	s := st.Session(thread.SessionKey{ID: "chat-42"})
	if _, err := s.Start(ctx, support); err != nil {
		return err
	}
	turn, err := s.Send(ctx, weft.User("Where is my order?"),
		thread.Values(map[string]any{"customer": "Acme", "vip": true}))
	if err != nil {
		return err
	}
	res, err := turn.Wait(ctx)
	if err != nil {
		return err
	}
	fmt.Println(res.Run.Text())
	fmt.Println(res.PromptName, res.Values)
	return nil
}
```

It prints:

```
It ships today.
support map[customer:Acme tone:friendly vip:true]
```

The model was sent these instructions:

```
You help Acme. Be friendly and short.
This customer may ask for a refund without a manager.
```

An agent has its instructions from `weft.Instructions` or from a prompt,
not both: `Define` refuses the second.

`go run ./thread/examples/session` in this repository uses a prompt file
over a restart, on SQLite.

## The file

A prompt file is UTF-8 and ends in `.md`. The rest of its base name is the
prompt's name: `support`. The name follows the rule for an agent's name (1
to 64 letters, digits, `.`, `_`, `:` and `-`, the first a letter or a
digit).

The header stands between two `---` lines, the first of them on line 1. It
is YAML and has one key, `values`. A file without a header is only text
and takes no values. Write notes as YAML comments.

Declare a value as `name: type`, or with these keys:

| Key | |
|---|---|
| `type` | `string`, `number` or `boolean` |
| `default` | used when the value is not set |
| `description` | a note for the people who fill it in |

**A value without a default is required.** For an optional text, write
`default: ""`.

A value's name starts with an ASCII letter or `_` and goes on with
letters, digits and `_`.

A default must have its type as YAML reads it. `default: no` for a string
is refused, because YAML reads `no` as a boolean: write `default: "no"`.

The header holds no model, tool or setting. Those stay in Go code.

`prompt.Load` checks the whole file, so load your prompts when the program
starts:

| In the header | `Load` says |
|---|---|
| `model: gpt-5` | `prompts/support.md:2: "model" is not allowed: a prompt file holds only text and values; set it in Go code` |
| `title: Support` | `…:2: unknown key "title": the only header key is "values"` |
| `tone: {type: string, default: no}` | `…:3: the default of value "tone" must be a string, and YAML reads something else here: put it in quotes` |
| `orders: list` | `…:3: value "orders" has the unknown type "list": use string, number or boolean` |

## The text

The text is Go's `text/template`, held to a short list:

| Write | For |
|---|---|
| `{{.customer}}` | a value |
| `{{if .vip}} … {{else if …}} … {{else}} … {{end}}` | a condition; `false`, `0` and `""` count as no |
| `{{if eq .tone "dry" "brief"}}` | equal to one of these |
| `{{if ne .tone "dry"}}` | not equal |
| `{{if and .vip (not .trial)}}`, `or` | combined conditions |
| `{{/* a note */}}` | a comment; the model does not get it |
| `{{-` and `-}}` | drop the white space on that side |
| `{{"{{"}}` | a literal `{{` |

Everything else is refused when the file is read, with the line:

| In the text | `Load` says |
|---|---|
| `{{customer}}` | `write {{.customer}}, with a dot` |
| `{{.custmer}}` | `value "custmer" is not declared in the header` |
| `{{range .customer}}…{{end}}` | `"range" is not allowed: a prompt allows only {{.name}}, {{if}} with eq, ne, and, or and not, and comments` |
| `{{if gt .age 3}}…{{end}}` | `"gt" is not allowed: …` |
| `{{if eq .age "3"}}…{{end}}`, `age` a number | `values of different types cannot be compared: "eq" needs operands of one type` |
| `{{if .vip}}` with no end | `an {{end}} is missing: every {{if}} needs one, and {{if}} is the only block a prompt allows` |

A value goes in exactly as it is. A customer named `{{.vip}}` stays those
eight characters: a value is never read as template code. The model still
reads it as part of its instructions, so be careful with text that a
stranger wrote.

Numbers are printed without an exponent: `1250000`, `9.5`.

There are no loops and no lists. What the agent has to look up, such as
the open orders, belongs in a tool.

## Values in a session

`thread.Values` sets values with a message. They count from the run that
message starts, and **stay set** for the runs after it. Send only what
changes:

<!-- compile -->
```go
// The first message brings what is required.
turn, err := s.Send(ctx, weft.User("Where is my order?"),
	thread.Values(map[string]any{"customer": "Acme"}))

// customer is still Acme.
turn, err = s.Send(ctx, weft.User("Shorter, please"),
	thread.Values(map[string]any{"tone": "brief"}))

// nil clears a value: tone is friendly again, its default.
turn, err = s.Send(ctx, weft.User("Thanks"),
	thread.Values(map[string]any{"tone": nil}))
```

In Go, a `string` value is a string, a `boolean` a bool, and a `number`
any integer or float type or a `json.Number`. Nothing is converted. A type
of your own (`type Plan string`) is refused: pass `string(plan)`.

| When | The values |
|---|---|
| A message waits behind an open run | count when its own run starts |
| `BusySteer` puts it into the open run | count from the next run; the open run keeps its text |
| `BusyInterrupt` | count for the run it starts; those of the canceled run stay set |
| `BusyRollback`, `Branch` | those set at the point you go back to count again |
| A queued message is canceled | its values never count |
| `Fork`, `Export` and `Import` | the copy has them |
| `Turn.Steer` | takes none |

**What `Send` checks.** `Send` always refuses a value of another kind (a
list, a struct) and values that are too large. When a `Worker` built on
the same `Storage` serves the definition, `Send` also refuses a name the
prompt does not declare, a wrong type and, before the session's first run,
a missing required value. A refused `Send` stores nothing. A repeat of an
accepted `Send` (`IdempotencyKey`) is never refused for its values.

A process that only sends (`thread.ExternalWorkers()`) has no prompt to
check against. There the start of the run finds the mistake:

- A required value is missing or has the wrong type: the run ends failed
  with `ErrPrompt` and the model is not called. The good values of its
  message stay set, so the next message needs to bring only the missing
  one.
- A name the prompt does not declare: it is not used, and one log line
  gives the name. So an app may send a new value before every worker has
  the prompt that declares it.
- A steered value of the wrong type: it is not used, with a log line. An
  earlier value that fits stays.

**A program without a prompt**, such as one that went back to
`weft.Instructions`, has no use for values. `Send` refuses them where a
`Worker` serves that definition. Values that another process stored are not
used, and one log line for each run names the new ones. They stay set for a
program with a prompt.

## Subagents and `Delegate`

A subagent whose definition has a prompt gets the values that prompt
declares, by name, from the run that calls it.

<!-- compile -->
```go
lead, err := prompt.Parse("lead", []byte(`---
values:
  customer: string
---
You lead the support of {{.customer}}.`))
if err != nil {
	return
}
research, err := prompt.Parse("research", []byte(`---
values:
  customer: string
---
You look up orders of {{.customer}}.`))
if err != nil {
	return
}
subagent, err := thread.Define("researcher", researcher, thread.Instructions(research))
if err != nil {
	return
}
def, err := thread.Define("lead", agent, thread.Instructions(lead),
	thread.Subagent("research", "Look something up.", subagent, thread.ToolPolicy(weft.NoApproval())))
```

- The subagent gets what is set for the calling run and the defaults that
  run's text used.
- A name the run has no value for is not set in the subagent. Neither is a
  value whose type the subagent's prompt does not accept. The subagent's own
  default then counts. No older value is used in its place.
- If the subagent requires that value, the call fails.
- The model neither sees the values as arguments nor fills them.
- They are fixed when the call is recorded. What is sent or deployed later
  does not change them for that call.
- `Define` refuses a subagent that requires a value its parent's prompt does
  not declare, or that declares one with another type.

`Session.Delegate` copies the values the same way, from the session's
newest run, with the same rule for types. Two differences: a run without a
prompt gives a subagent no values, while `Delegate` copies what the session's
messages set; and a run that failed with `ErrPrompt` used no defaults, so
only set values are copied from it. When the child's prompt requires
a value that is not set, `Delegate` returns `ErrPrompt` and creates
nothing. A session that never ran has no values: send it a message with
them first. You cannot pass other values to `Delegate`.

## A deploy while a run is open

A run can be open for days, waiting for an approval. Meanwhile you change
the file and deploy.

| Run | Text |
|---|---|
| Open, started from the prompt file | the text it started with, on any worker, until it ends |
| Started after the deploy | the new file, with the values that are set |
| Open, started under `weft.Instructions` | made from the prompt once, when the new program goes on with it, and then kept |

`ExampleInstructions_deploy` in package `thread` shows it with an
approval.

Only the text is kept. The model, the tools and the options are those of
the program that goes on with the run.

**Give a new value a default.** The sessions you already have do not have
it. If it is required, their next run fails with `ErrPrompt` until a
message brings it.

If the new version declares a value with another type, a set value of the
old type counts as not set. The value an earlier message set with the right
type is used in its place, else the default. With no such earlier value it
is kept, and so is a value that is no longer declared: when you go back to
the older file, it counts again.
This holds for an open run that goes on with its first prompt too, also for
a value its own message set. Without a default such a value is missing, and
the run ends failed with the calls that wait for an approval, as it does
when its own message's values take the set over its size limit
([moving an agent](#move-an-existing-agent-to-a-prompt-file)).

## Which version ran

`p.Version()` is an id of what the file says: `p1:` and a SHA-256 in hex.
The text, the names, the types and the defaults count. The file's name,
descriptions, comments, the order of the values and blank lines around the
text do not. You never number a version by hand.

<!-- compile -->
```go
res, err := turn.Wait(ctx)
if err != nil {
	return
}
name, version := res.PromptName, res.PromptVersion // "support", "p1:9f…"
values := res.Values                               // what was set, and the defaults used

for e, err := range s.Entries(ctx) {
	if err != nil {
		return
	}
	if e.PromptVersion != "" {
		// the record that stored a run's text, or the end of a run
		// whose text could not be made
	}
}
```

A run that failed with `ErrPrompt` names the prompt and the version too,
and one log line gives the session, the turn, the prompt, the version and
the reason. For an open run that moved from `weft.Instructions` to a
prompt, `Result` names the prompt it went on with, and the entry of phase
`adopt` shows where.

weft stores the version, not your file. To find the text of an old
version, keep the files in Git.

## Without a session

Render the text and pass it to the run:

<!-- compile -->
```go
p, err := prompt.Load(prompts, "prompts/support.md")
if err != nil {
	return
}
text, err := p.Render(map[string]any{"customer": "Acme"})
if err != nil {
	return // names every value that is missing or wrong
}
res, err := agent.Generate(ctx, weft.Instructions(text),
	weft.Metadata(map[string]string{"prompt_version": p.Version()}),
	weft.Prompt("Where is my order?"))
```

Here weft sees only a text. Nothing stays set, so give `Render` all values
each time. The run's trace does not name the prompt, which is why the
example puts the version into the metadata. The trace also holds a plain
SHA-256 of the text (`weft.instructions.hash`), also with content off:
someone who can read the trace can test guesses for a value. In a session
it does not.

## Test a prompt

Both kinds are normal Go tests, with no network. `support_test.go` for the
example above:

<!-- compile -->
```go
package main

import (
	"testing"

	"github.com/weftbase/weft"
	"github.com/weftbase/weft/prompt"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/wefttest"
)

// The text alone.
func TestSupportText(t *testing.T) {
	p, err := prompt.Load(prompts, "prompts/support.md")
	if err != nil {
		t.Fatal(err)
	}
	got, err := p.Render(map[string]any{"customer": "Acme"})
	if err != nil {
		t.Fatal(err)
	}
	if want := "You help Acme. Be friendly and short."; got != want {
		t.Errorf("text = %q, want %q", got, want)
	}
	if _, err := p.Render(nil); err == nil {
		t.Error("customer is not required any more")
	}
}

// What the model is sent in a session.
func TestSupportSession(t *testing.T) {
	ctx := t.Context()
	model := wefttest.Script(wefttest.Say("It ships today."))
	support, err := newSupport(model)
	if err != nil {
		t.Fatal(err)
	}
	st := thread.Memory()
	defer st.Close()
	worker, err := thread.NewWorker(st, support)
	if err != nil {
		t.Fatal(err)
	}
	s := st.Session(thread.SessionKey{ID: "t1"})
	if _, err := s.Start(ctx, support); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(ctx, weft.User("Where is my order?"),
		thread.Values(map[string]any{"customer": "Acme", "tone": "brief"}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := worker.Wake(ctx, s.Key()); err != nil { // runs the turn here
		t.Fatal(err)
	}
	if _, err := turn.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if got, want := model.LastRequest().System, "You help Acme. Be brief and short."; got != want {
		t.Errorf("instructions = %q, want %q", got, want)
	}
}
```

The first test finds a mistake in the file and in the conditions. The
second finds a definition that does not use the prompt. For approvals and
time, see [testing-your-agent.md](testing-your-agent.md).

## Errors

An error names the values and never what they hold.

| From | Error | Do |
|---|---|---|
| `prompt.Load`, `Parse` | file (or the name given to `Parse`), line and reason; `fs.ErrNotExist` for a missing file | fix the file; stop the program at its start |
| `Render` | every value that is missing, not declared or of the wrong type | pass the right values |
| `Define` | `ErrBadInput`: a nil prompt, `weft.Instructions` too, a subagent that needs a value | fix the code |
| `Send` | `ErrPrompt` and `ErrBadInput`: nothing is stored | send again with the right values |
| `Turn.Wait` | `ErrPrompt`, state `TurnFailed`: the text could not be made; the model was not called | send a new message with the missing value. The same `IdempotencyKey` gives you the failed turn again: use a new one |
| `Delegate` | `ErrPrompt` and `ErrBadInput`: nothing is created | set the values in the session first |

<!-- compile -->
```go
turn, err := s.Send(ctx, weft.User("Where is my order?"),
	thread.Values(map[string]any{"tone": "brief"}))
if errors.Is(err, thread.ErrPrompt) {
	return // refused: value "customer" is missing. Nothing is stored
}
if err != nil {
	return
}
if _, err = turn.Wait(ctx); errors.Is(err, thread.ErrPrompt) {
	// the run failed; "tone" stays set, so send "customer" alone
	turn, err = s.Send(ctx, weft.User("Where is my order?"),
		thread.Values(map[string]any{"customer": "Acme"}))
}
```

When a subagent's run fails this way, the parent's run goes on: its model
reads that the subagent failed.

## Personal data

Treat every value as personal data. **Never put a secret into a value.**

| Place | What it holds |
|---|---|
| The session's records | the values, the defaults used and the rendered text, in the payloads |
| `Result.Values` | the values, for your code. The JSON of a `Result` leaves them out |
| `Entry` | the prompt's name and version, no value |
| The model provider | the text |
| A trace of a session | always: `weft.prompt.name` and `weft.prompt.version_id`. The text only at a destination with content on. No hash of the text |
| Errors and logs of weft | the names of values |

**A provider's error may quote the text.** Such an error reaches your
code, the logs and the traces, also with content off.

`Session.Erase` removes the values and the text from the session and its
child sessions. The prompt's name and version stay. It does not reach
forks, exported files, traces, logs, the model provider, or your Git
history, where the defaults are. Under `InsecureDerivedKeys` a guess of an
erased value can still be checked, as the name says
([thread-operations.md §11](thread-operations.md#11-erasure-and-deletion)).

## Limits

- A file is at most 256 KiB, and so is the rendered text.
- The values set for a run are at most 64 KiB as JSON, and so are those of
  one message.
- The text is stored again with every run, so a long one makes the store
  larger and a wake after a restart slower
  ([limits L18d](limits.md#l18d-a-prompts-text-is-stored-with-every-run)).
- The text and the message share one record of 2 MiB. If they do not fit,
  the run ends failed with `ErrPrompt`.
- A value's name has at most 64 characters.
- A whole number, written in digits or given as a Go integer, is at most
  2^53. NaN and infinity are refused.
- No lists or objects as values, no loops, and no file that includes
  another.
- No model, tool or setting in the file.
- A run's text cannot be changed while it is open.

## Move an existing agent to a prompt file

**First update every worker, and every process that opens the store, to
weft 0.29. Then deploy the first prompt.** Two things go wrong otherwise:

- An older weft cannot open a session once a run in it used a prompt:
  every read, send and wake returns `ErrSessionTooNew`. It would send its
  own instructions in the place of the stored text.
- An older worker that takes the message first does not know its values.
  The run gets the old instructions, and nothing reports it.

For the same reason you cannot go back to an older weft for those
sessions. You can go back to `weft.Instructions` on weft 0.29: open runs
keep their text, new runs get the string, and values are not used
([above](#values-in-a-session)).

Then move the string:

1. Put the text into `prompts/support.md`. With no header it is the same
   text as before. Empty lines before it and white space after it are
   dropped, and a `{{` in it must be written `{{"{{"}}`.
2. Remove `weft.Instructions` from the agent and add
   `thread.Instructions(p)` to `Define` (below).
3. Declare values. **Start with a default for each one.** Your sessions
   have no values yet, and a run that is open during the deploy gets its
   text from the prompt too. A missing required value ends such a run
   failed, together with the calls in it that wait for an approval.
4. Send the values with `thread.Values`. Once every session has a value,
   you can take its default away.

<!-- compile -->
```go
// before
def, err := thread.Define("support", weft.New(model,
	weft.Instructions("You are a support agent.")))

// after
p, err := prompt.Load(prompts, "prompts/support.md")
if err != nil {
	return
}
def, err = thread.Define("support", weft.New(model), thread.Instructions(p))
```

An agent with `PrepareStep` stays refused in sessions
([limits L26](limits.md#l26-agents-with-preparestep-are-refused-model-middleware-is-not-checked)).
If you wanted it to change the instructions, use values.

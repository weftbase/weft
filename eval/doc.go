// Package eval tests an agent of weft/thread with cases: small JSON files
// that say what a person writes, what the tools answer, and what must
// have happened then.
//
//	func TestRefund(t *testing.T) {
//		eval.Test(t, eval.Suite{
//			Name:       "refund",
//			Cases:      os.DirFS("evals/refund"),
//			Definition: support.Definition(model),
//			MaxTokens:  600_000,
//		})
//	}
//
// A plain go test only reads the files, at no cost: it finds a misspelt
// check, a tool the agent does not have, an argument the tool does not
// take, a value the prompt does not declare. It says nothing about how the
// agent behaves. That takes the model, which costs money:
//
//	WEFT_EVAL=live go test -run TestRefund -count=1 -timeout 30m -v
//
// plays each case three times and judges the agent by what it did. No tool
// of the agent runs: the case files answer the calls, and Go functions
// (Trial.Fake). The model does run, and so do approval rules, a ToolSource,
// hooks and middleware of the model. Without -count=1, go test may show the
// result of an earlier run again.
//
// # The switches
//
// Test plays only when the environment variable WEFT_EVAL is "live". Run,
// for programs, always plays. WEFT_MODEL_REQUESTS=deny is the harder switch,
// for both: the model packages of weft then refuse every call, and the run
// ends at the first refusal. They hold back no other model: when an agent
// falls back to one of your own (mw.Fallback), that one is called.
//
// WEFT_EVAL_OUT names a folder for the results. Each run writes
// <suite>.result.json there, whole or not at all, and the session of each
// failed trial as <suite>.<run>.<session>.jsonl, which thread.Storage.Import
// reads. The older results of the suite are removed when a run starts, also
// one that is then refused. A second run in the same process (-count=2)
// writes <suite>.2.result.json. The file knows a suite by its name only:
// two suites of one name, in two packages say, need two folders, or the
// last one to end is the one you read. go test runs in the folder of the
// package, so a relative name is one there. A result and a session quote
// the cases and the agent: treat them, and a log that shows the report,
// like the cases.
//
// # Case files
//
// The cases of a suite are the files evals/<suite>/<case>.json. The names
// have 1 to 64 characters of a-z, 0-9 and -, the first a letter or a
// digit. The folder holds nothing else but a README.md and files whose
// name starts with a dot.
//
//	{
//	  "weft_case": 1,
//	  "title": "A late parcel is refunded after approval",
//	  "tools": {"find_order": [{"args": {"id": 7}, "result": {"status": "late", "amount": 40.50}}]},
//	  "turns": [{
//	    "user": "Order 7 never came. Refund it, please.",
//	    "approvals": {"refund": "approve"},
//	    "checks": {"calls": [{"tool": "refund", "args": {"order": 7, "amount": 40.50}}]}
//	  }]
//	}
//
// Write invented data into a case, never a customer's: a file in Git
// cannot be erased.
package eval

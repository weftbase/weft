// Package engine advances one session of the format-8 journal. Fold turns
// a session's records into a State; Plan, a pure function of that State,
// the wake's own knowledge (Exec), the inbox and the store's clock,
// returns the next actions; the Worker executes them against a
// journal.Store. Inbox is weft's API to a session's inbox: Send, SendAs,
// Steer, Cancel, Drop, Decide, DecideSigned, Grant, Revoke and
// Answer stamp the sender the host verified, as do the
// session-record calls Branch, Label, SetInfo, Custom, CustomMessage and
// Pin (tree.go: the leaf, the path, the transcript along it); a message
// that meets an open turn gets its busy policy (busy.go). A call goes
// through the decision chain before it runs or parks: session deny
// grants for any tool; then the tool's approval rule; for a call it
// leaves to a person, session allow grants (grants.go). A call to a Child
// tool runs as a child session of its own (child.go); Delegator starts
// child sessions by code and reads a parent's children (delegation.go). A compaction record
// (compact.go) changes what the model is shown, never the records: the
// trigger before a model step, the overflow re-run, Compact,
// ApplyCompaction and Uncompact. Transcript is what the model is shown,
// as recorded or as the latest compaction makes it; Audit is the
// approval trail, read from
// the records. It is internal: weft/thread drives it.
//
// Errors: a caller sees an engine error only through thread, which
// prefixes it ("thread: …"), so an engine error names no package: an
// engine sentinel comes first, wrapped with %w ("%w: detail", ErrX); an
// error with no engine sentinel starts with what failed ("fork of %q").
// A cause, a journal error included, is wrapped with %w at the end, so
// errors.Is matches both. journal.Errorf is for journal errors only.
package engine

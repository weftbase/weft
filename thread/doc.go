// Package thread runs durable agent sessions on weft's format-8 step
// journal: a Session is a conversation whose every model step, tool
// call, approval and session record is a record in a Storage (Memory, or
// SQLite on disk), advanced by the journal engine one wake at a time.
//
// # Definitions, sessions and the Worker
//
// A Definition (Define) names an agent and its options; it holds no
// store and does no I/O. A Session is a reference to one conversation
// by key: Storage.Session makes one with no I/O, and it caches nothing,
// so any number of references to the same key, in any process, are
// interchangeable. Session.Start creates the session from a definition,
// atomically, or attaches to it when it exists under the same
// definition; every other verb of a session never started fails with
// ErrNotFound.
//
// Send, an approval's answer and every other write offers a row to the session's
// inbox and returns; the work itself happens in a wake: claim the
// session's lease, read and fold its records, run what they call for
// (model steps, tool calls, approvals, the busy policy, compaction),
// release with the next wake time. A wake after a crash recovers by each
// call's frozen replay class: there is no separate recovery call.
//
// A Worker (NewWorker) is the only thing that wakes sessions: it serves
// the sessions whose header names one of its definitions. Worker.Run
// runs every session it serves as work arrives and as wake times come
// (an approval deadline, a lease left by a dead writer); Worker.Due
// lists the sessions whose wake time has come, and Worker.Wake advances
// one in the calling goroutine, for a queue consumer or a function
// invocation. Any worker may wake any session at any moment, and a
// Worker keeps no session state between wakes. Building a Worker
// starts nothing; only Run starts goroutines.
//
// A write a wake applies (Send, an approval's answer, Turn.Steer, …)
// through a
// Storage no Worker was built on fails with ErrNoWorker, before it
// writes anything, since nothing in the process would run it. A front
// end whose sessions run in Workers elsewhere (a queue consumer, another
// service, a function invocation) builds its Storage with
// ExternalWorkers, and then starts sessions, sends and reads with no
// Worker and no goroutine. A process that only calls Wake builds a
// Worker, so it needs no ExternalWorkers.
//
// # Iterators
//
// The package's iterators (Turn.Events, Session.Watch, Storage.Sessions)
// keep one rule: an iterator ends without an error only at its natural
// end or when the caller breaks out of the loop; every other end, ctx's
// included, yields exactly one last element whose error is not nil. A
// break is the end: an iterator never yields after the loop body
// returned false, also when the body ended the iterator's ctx before it
// broke. Each is re-rangeable: ranging the same value again starts a new
// read with the same options.
//
// # Delegation
//
// The words, one meaning each: a subagent is an agent you give to
// another agent, as a tool of its model ([Subagent]); a child session is
// one run of it, with its own history. A delegation is a child session
// that code starts ([Session.Delegate]). [Session.Children] lists both.
//
// There are two ways to give a subagent. weft.Subagent ([core.Subagent])
// runs it inside the call and keeps no session: a crash loses its
// progress, and it cannot wait for a person. Subagent of this package
// runs it as a child session: it survives a crash and can wait for a
// person's approval. In this package "subagent" alone means the second.
// The error results of both start with a SUBAGENT_* code.
//
// A definition's subagents (Subagent) are tools its model calls, each call
// running as a child session of the calling session; Session.Delegate
// starts one from code. Children live in the parent's storage, linked by
// lineage, one level deep (ErrSubagentDepth); MaxSubagents bounds how many
// of a session's run at once. Session.Children lists a parent's
// children with their state, turn and approvals; a child is a session
// like any other: its turn's handle steers, cancels and waits for it,
// and its approvals are answered in the child, through their handles
// (Storage.ToolApproval); OnApproval tells them with the parent named in
// ToolApproval.Parent. An Async subagent's ModelControls give the
// parent's model tools to check, read, steer and cancel its own
// children by the id its receipt names; none decides an approval, and a
// decision or grant a session offers is kept as evidence, never
// applied. Every read of a parent's children goes through
// the views the Storage reads sessions through, never the store's
// records.
//
// # Format
//
// Sessions are format 8, the step journal of package
// github.com/weftbase/weft/journal (ADR 0034; docs/journal-format.md is
// the byte reference). A session written by weft 0.25 or earlier
// (format 7 and below) is refused with a *FormatError: finish its open
// work on weft 0.25; it is not migrated.
package thread

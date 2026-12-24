package thread

import "github.com/weftbase/weft/journal"

// Record kinds: the values of Entry.Kind. Both sets are open: a session
// written by a newer weft may hold a kind this build does not name, and
// a reader passes it over. The values are the journal format's own
// (docs/journal-format.md), so an exported session reads the same.
const (
	// KindTurn is a turn's own record: its start, its end, a queued
	// message (PhaseQueued) and an adopt across a deploy (PhaseAdopt).
	KindTurn = journal.KindTurn
	// KindModel is a model call: its intent and its answer (PhaseResult).
	KindModel = journal.KindModel
	// KindTool is a tool call: its intent, its progress and its result.
	KindTool = journal.KindTool
	// KindChild is a call that runs a child session: its intent and
	// its result.
	KindChild = journal.KindChild
	// KindWait is a tool call waiting for an approval.
	KindWait = journal.KindWait
	// KindDecision is a decision on a waiting call.
	KindDecision = journal.KindDecision
	// KindInbox is a message or command the session read with nothing
	// to apply it to (PhaseNote); also, right after a grant of the same
	// row, the Worker's note that the grant, which was applied, could
	// decide no call under the tools of that wake (GrantState.Inert);
	// or, right after a person's decision the Worker kept as evidence, why
	// it was not applied, a fixed code (the reason AuditEntry.Refused and
	// WaitApplied read).
	KindInbox = journal.KindInbox
	// KindCancel is a turn's cancel.
	KindCancel = journal.KindCancel
	// KindSteer is a message steered into an open turn.
	KindSteer = journal.KindSteer
	// KindErasure is the session's erasure: its last record.
	KindErasure = journal.KindErasure
	// KindGrant is a grant; its entry ID is the grant's id.
	KindGrant = journal.KindGrant
	// KindGrantRevoked ends a grant.
	KindGrantRevoked = journal.KindGrantRevoked
	// KindLeaf moves the session's leaf (Branch).
	KindLeaf = journal.KindLeaf
	// KindBranchSummary is the summary of a branch left (Branch with
	// SummarizeAbandoned).
	KindBranchSummary = journal.KindBranchSummary
	// KindLabel names a record (Label).
	KindLabel = journal.KindLabel
	// KindInfo sets the session's title and metadata (SetInfo).
	KindInfo = journal.KindInfo
	// KindCustom is an application record (AddRecord).
	KindCustom = journal.KindCustom
	// KindCustomMessage is an application message the model is shown
	// (AddMessage).
	KindCustomMessage = journal.KindCustomMessage
	// KindPin keeps a record in the model's context (Pin).
	KindPin = journal.KindPin
	// KindCompaction is a compaction.
	KindCompaction = journal.KindCompaction
	// KindStarted marks tool calls whose handlers are about to start.
	KindStarted = journal.KindStarted
	// KindReserve carries the session's bookkeeping for the store and
	// changes nothing the session shows.
	KindReserve = journal.KindReserve
)

// Record phases: the values of Entry.Phase; "" for a record of one
// phase.
const (
	// PhaseIntent is a model or tool call about to be made.
	PhaseIntent = journal.PhaseIntent
	// PhaseResult is a call's answer.
	PhaseResult = journal.PhaseResult
	// PhaseNote is an inbox record's.
	PhaseNote = journal.PhaseNote
	// PhaseStart is a turn's start.
	PhaseStart = journal.PhaseStart
	// PhaseQueued is a message accepted while a turn was open: a turn
	// that starts later.
	PhaseQueued = journal.PhaseQueued
	// PhaseEnd is a turn's end.
	PhaseEnd = journal.PhaseEnd
	// PhaseAdopt is an open turn going on under a changed agent.
	PhaseAdopt = journal.PhaseAdopt
	// PhaseApproved is an approval recorded before its call's intent.
	PhaseApproved = journal.PhaseApproved
)

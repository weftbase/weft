# Architecture decision records

Each file records one decision: its context, what was decided, and its
consequences. A decision that changed later carries a status line or a
note at its top pointing to the ADR that replaced it; its text below
that note is history. Older ADRs cite planning notes kept outside this
repository (planning lists, review reports, phase plans); those notes
are not needed to read the decision, and the code, its godoc and the
docs in `docs/` describe weft as it is.

| ADR | Title | Status |
|---|---|---|
| [0001](0001-message-model.md) | The message model | decided |
| [0002](0002-error-model.md) | The error model | decided |
| [0003](0003-tool-contract.md) | The tool contract | decided |
| [0004](0004-event-ordering.md) | Event ordering for concurrent tools | decided |
| [0005](0005-naming-license-release.md) | Module path, option vocabulary, license | decided |
| [0006](0006-seams.md) | The two middleware seams | decided |
| [0007](0007-approval-boundary.md) | The approval boundary | decided; amended (2026-09-22 through 2026-12-20, 0.27: one boundary, before the slot) |
| [0008](0008-structured-output.md) | Structured output | decided |
| [0010](0010-record-format.md) | Run records: events plus result, versioned, append-safe | decided |
| [0011](0011-thread-sessions.md) | `weft/thread`: sessions as an append-only entry tree | superseded by 0034; API replaced by 0039 |
| [0012](0012-manifest-format.md) | The manifest format (`weft.json`) | decided |
| [0013](0013-adapter-contract.md) | Adapter contract and conformance | decided |
| [0014](0014-subagents-as-tools.md) | Subagents as tools | decided |
| [0015](0015-mcp-interop.md) | MCP interop | decided |
| [0016](0016-observability.md) | Observability: the loop's own reporting | decided; superseded in part by 0034 |
| [0017](0017-testing-conventions.md) | Testing conventions: replay, wefttest growth, the fuzz gate | decided; amended by 0035, superseded in part by 0034 |
| [0019](0019-steering-hook.md) | Steering: one pull hook in the loop, policy above it | decided; superseded in part by 0034, amended by 0036 |
| [0020](0020-thread-compaction.md) | Compaction: summarize the old, keep everything, configure every layer | decided; superseded in part by 0034 |
| [0021](0021-thread-approvals.md) | Approvals in sessions: durable, signed, granted, audited | decided; superseded in part by 0034; amended by 0039 |
| [0022](0022-thread-pool.md) | `thread/pool`: bounded child runs, receipts, nested approvals | decided; superseded in part by 0034, amended by 0036; package removed in 0.27; replaced by helpers and delegations (0039) |
| [0023](0023-thread-sandbox.md) | `thread/sandbox`: a file firewall every file tool goes through | abandoned, never decided |
| [0024](0024-observability-data.md) | Observability data: OTel out, one identity chain | decided; full text moved to weftbase |
| [0026](0026-thread-storage-backends.md) | Thread storage backends: Postgres, the writer rule, listing, the write hook | superseded by 0034 |
| [0027](0027-framework-module-and-core.md) | One framework module, and `core` for the loop alone | accepted |
| [0028](0028-the-request-record.md) | The request record | decided; superseded in part by 0034 |
| [0029](0029-replay-input.md) | The replay input is what the model saw | decided |
| [0030](0030-a-dynamic-park-source.md) | A dynamic park source | decided; superseded in part by 0034 |
| [0031](0031-the-dispatch-seam.md) | The dispatch seam: idempotency keys and the dispatch gate | decided; superseded in part by 0034; core's key option, gate and hook removed in 0.27 |
| [0032](0032-thread-recovery.md) | Thread recovery: cut-off turns and calls of unknown outcome | superseded by 0034 |
| [0033](0033-one-unknown-sentence.md) | One unknown sentence, and the fence value for tool authors | decided |
| [0034](0034-journal-format-8.md) | Journal format 8: the durable step journal | decided; amended by 0037 and 0039 |
| [0035](0035-record-replay.md) | Record/replay: the five-digit sequence pad | decided, amendment to 0017 |
| [0036](0036-turn-handles.md) | Turn handles: one wait, one state, a steer and a cancel per turn | decided; amends 0019 and 0022; amended by 0037 |
| [0037](0037-message-turn-id.md) | A steered or refused message's record names its turn | decided; amends 0034 and 0036 |
| [0038](0038-model-controls.md) | Model controls over a helper's tasks; a model never decides an approval | decided |
| [0039](0039-thread-definition-and-worker.md) | Thread definition and worker: one door to sessions, one runner | decided; amends 0011, 0021, 0022 and 0034 |
| [0040](0040-a-run-stores-its-prompt.md) | A run stores its prompt: text and values at its start | decided; amends 0034 |
| [0041](0041-evals.md) | Evals: case files, played on the real worker with the tools held back | decided |

Numbers 0009 and 0025 were never filed in this repository, and 0018
(the platform's UI stack) belongs to weftbase and is not kept here.

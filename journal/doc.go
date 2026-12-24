// Package journal holds weft's format-8 step journal (ADR 0034; the
// bytes are in docs/journal-format.md): the record envelope and heads, the published
// caps, canonical encoding, tagged hashes, id and key minting, the Store
// interface, the canonical export form and the typed errors. The record
// and header types are the stored-bytes contract.
//
// Most programs reach a store through weft/thread (thread.Memory,
// thread.SQLite) and never import this package. It is for two readers: a
// store implementer and a reader of exports.
//
// A third-party store implements Store, and Wakes if it keeps a wake
// index, with this package's types alone. The rules every store applies
// the same way are functions here (storerules.go): CheckClaim, CheckTTL,
// CheckOffer, PrepareBatch, JudgeRepeat, SealBatch, CheckConsume,
// NextWake, WakeTime, CheckImport, CheckErasure, CheckErasureID,
// ErasedPayload, ErasureEpoch, LeaseToken, LeaseState.Fence, ListEntryOf,
// ContextErr and Errorf. memstore is the shortest complete store to read
// beside them. A store proves itself with journaltest: Suite (the
// conformance rows) and Kill (the engine's kill-at-every-boundary suite).
//
// The format is not frozen yet: until the format freeze a
// weft release may change these types, and the CHANGELOG says so.
package journal

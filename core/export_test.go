package core

// Test-only views of unexported helpers for the core_test package.

// SensitiveHeader and SensitiveValue are the raw record's credential
// rules (raw.go), for FuzzRawRedaction's byte check.
var (
	SensitiveHeader = sensitiveHeader
	SensitiveValue  = sensitiveValue
)

// SourceRel is the manifest's machine-independent source path.
var SourceRel = sourceRel

// DefaultIdempotencyKeyForTest is the run-scoped key a call of the run's
// step carries.
func DefaultIdempotencyKeyForTest(runID string, step int, callID string) string {
	return defaultIdempotencyKey(Call{RunID: runID, Step: step, CallID: callID})
}

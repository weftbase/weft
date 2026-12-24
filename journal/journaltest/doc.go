// Package journaltest proves a journal.Store implementation
// (docs/journal-format.md §13). A store package calls both suites from its tests, each with a
// factory for fresh, empty backing stores on a store clock the suite
// injects:
//
//   - Suite.Run checks every numbered conformance row and every typed
//     error the Store interface names, through the interface alone: no
//     wall clock, no sleeps. Among them, a repeated offer returns the
//     first row as stored (Target, Attempt, From, At and ConsumedBy
//     included), which weft relies on to tell a retry from a reused key. CheckSessionCaps checks the two session caps
//     a store reaches only by writing millions of rows.
//   - Kill.Run is conformance row 16, for a store that offers Wakes():
//     weft's engine runs scripted sessions on the store and is killed at
//     every boundary, killed twice, or paused past its lease as a zombie
//     while another worker takes over, and the invariants I1–I9 are
//     checked after every run. With Kill.Shared set, a real second
//     process (the test binary re-executed, synchronised through pipes)
//     is killed with SIGKILL at named boundaries or goes on as a zombie
//     after a newer claim; its TestMain calls Kill.Child first.
//
// memstore and sqlitestore run both (their conformance_test.go): the
// shortest complete example.
package journaltest

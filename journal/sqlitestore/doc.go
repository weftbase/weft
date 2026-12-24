// Package sqlitestore is the SQLite journal store. It
// implements journal.Store and journal.Wakes on one database file.
//
// The database runs in WAL mode with synchronous=FULL, so a write is
// acknowledged only once it is durable. Every write is one BEGIN IMMEDIATE
// transaction: the write lock is taken before any read, the store clock
// is read once after it, and the session row, which carries the counters
// (head seq, inbox seq, unconsumed inbox rows), is updated last. Several
// Store values, in one process or several, may open the same file; a
// writer that finds the file locked asks again every one or two
// milliseconds, up to the busy timeout, instead of failing, and a Store
// that writes without a pause leaves the others a short gap every 100 ms.
// Open sets (kinds, phases, statuses, inbox kinds) are plain
// TEXT columns with no CHECK constraint.
package sqlitestore

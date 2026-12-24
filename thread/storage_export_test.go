package thread

import "github.com/weftbase/weft/journal"

// JournalOf returns the journal store st is over, for tests that read
// or write the store behind the engine.
func JournalOf(st *Storage) journal.Store { return st.js }

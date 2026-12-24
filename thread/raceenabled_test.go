//go:build race

package thread_test

// raceEnabled reports whether this build carries the race detector: the
// budget suite checks its wall-clock bound only without it.
var raceEnabled = true

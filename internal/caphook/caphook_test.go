package caphook

import "testing"

const testCap uint8 = 200 // no journal.Cap: its limit is this test's alone

// Lower sets the limit for the rest of the test and restores none after
// it.
func TestLower(t *testing.T) {
	if _, ok := Limit(testCap); ok {
		t.Fatal("a limit is set before Lower")
	}
	t.Run("lowered", func(t *testing.T) {
		Lower(t, testCap, 7)
		if n, ok := Limit(testCap); !ok || n != 7 {
			t.Fatalf("Limit = %d, %v; want 7", n, ok)
		}
	})
	if n, ok := Limit(testCap); ok {
		t.Fatalf("Limit after the test = %d, want none", n)
	}
}

// Lower panics in a parallel test, and on a limit that is not positive.
func TestLowerRefuses(t *testing.T) {
	panics := func(t *testing.T, what string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatalf("%s did not panic", what)
			}
		}()
		fn()
	}
	t.Run("parallel", func(t *testing.T) {
		t.Parallel()
		panics(t, "Lower in a parallel test", func() { Lower(t, testCap, 7) })
	})
	t.Run("zero", func(t *testing.T) {
		panics(t, "Lower to 0", func() { Lower(t, testCap, 0) })
	})
}

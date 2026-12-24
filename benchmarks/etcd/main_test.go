package main

import "testing"

func TestComparisonRestrictions(t *testing.T) {
	if _, _, err := open([]string{"a", "b", "c"}, "stale"); err == nil {
		t.Fatal("accepted stale reads")
	}
	if _, _, err := open([]string{"a"}, "linearizable"); err == nil {
		t.Fatal("accepted single member")
	}
}

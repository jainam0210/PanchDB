package main

import "testing"

func TestComparisonRestrictions(t *testing.T) {
	dirs := []string{"a", "b", "c"}
	if _, err := open(dirs, "stale", dirs); err == nil {
		t.Fatal("accepted stale reads")
	}
	if _, err := open([]string{"a"}, "linearizable", dirs); err == nil {
		t.Fatal("accepted single member")
	}
	if _, err := open(dirs, "linearizable", dirs[:2]); err == nil {
		t.Fatal("accepted a member without a data directory")
	}
	if _, err := open(dirs, "linearizable", dirs); err == nil {
		t.Fatal("accepted directories that no member uses")
	}
}

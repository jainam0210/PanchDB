package main

import (
	"os"
	"strings"
	"testing"
)

func says(id, leader, term uint64) member { return member{pinned, id, leader, term} }

func TestFindLeader(t *testing.T) {
	good := map[string]member{"a": says(1, 2, 7), "b": says(2, 2, 7), "c": says(3, 2, 7)}
	if e, err := findLeader(good); err != nil || e != "b" {
		t.Fatal(e, err)
	}
	other := says(3, 2, 7)
	other.version = "3.6.6"
	for name, bad := range map[string]member{
		"another version": other, "another leader": says(3, 3, 7), "another term": says(3, 2, 8),
	} {
		if e, err := findLeader(map[string]member{"a": good["a"], "b": good["b"], "c": bad}); err == nil {
			t.Errorf("%s: accepted %s", name, e)
		}
	}
	if e, err := findLeader(map[string]member{"a": says(1, 0, 7), "b": says(2, 0, 7)}); err == nil {
		t.Errorf("accepted %s without a leader", e)
	}
}

func TestStillLeads(t *testing.T) {
	if err := stillLeads(says(2, 2, 7), says(2, 2, 7)); err != nil {
		t.Fatal(err)
	}
	for _, now := range []member{says(2, 3, 8), says(2, 2, 9), says(2, 0, 7)} {
		if stillLeads(says(2, 2, 7), now) == nil {
			t.Errorf("accepted leader %d in term %d", now.leader, now.term)
		}
	}
}

func TestPinnedVersionIsTheClientVersion(t *testing.T) {
	mod, err := os.ReadFile("go.mod")
	if err != nil || !strings.Contains(string(mod), "go.etcd.io/etcd/client/v3 v"+pinned+"\n") {
		t.Fatalf("go.mod does not have version %s: %v", pinned, err)
	}
}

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

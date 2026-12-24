package main

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestManifest(t *testing.T) {
	f, err := os.Open("manifest.tsv")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	list, err := catalogue(f)
	if err != nil || len(list) != 16 {
		t.Fatal(err)
	}
	files, err := filepath.Glob("../sim/*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	names := make(map[string]bool)
	for _, file := range files {
		tree, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range tree.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil {
				names[fn.Name.Name] = true
			}
		}
	}
	for _, m := range list {
		test, _, _ := strings.Cut(m.Detector, "/")
		if !names[test] || test == "TestSeeds" {
			t.Errorf("mutation %s needs a specific scenario or sweep, got %s", m.ID, m.Detector)
		}
	}
	if _, err = catalogue(strings.NewReader("id\trule\tcoverage\texpected detector\n")); err == nil {
		t.Fatal("empty manifest")
	}
}
func TestPatchInCopy(t *testing.T) {
	root := t.TempDir()
	put := func(name, body string) string {
		f := filepath.Join(root, name)
		if err := os.WriteFile(f, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		return f
	}
	for _, name := range []string{"internal", "cmd", "tests", "pkg", "proto", "docs", "tests/sim"} {
		if err := os.Mkdir(filepath.Join(root, name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"go.sum", "SPEC.md", "AGENTS.md", "CLAUDE.md"} {
		put(name, "")
	}
	put("go.mod", "module example.org/fixture\n\ngo 1.27.5\n")
	put("tests/sim/run_test.go", "package sim\nimport \"testing\"\nfunc TestSeeds(t *testing.T){if !safe {t.Fatal(\"unsafe\")}}\n")
	original := "package sim\nconst safe = true\n"
	source := put("tests/sim/run.go", original)
	if err := trial(root, "", ""); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ old, new, want string }{
		{"true", "false", ""},
		{"true", "!false", "survived"},
		{"true", "missing", "build failure"},
		{"false", "true", "apply"},
	} {
		patch := put("sample.patch", "--- a/tests/sim/run.go\n+++ b/tests/sim/run.go\n@@ -2 +2 @@\n-const safe = "+tc.old+"\n+const safe = "+tc.new+"\n")
		err := trial(root, patch, "TestSeeds")
		if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Fatalf("want %q got %v", tc.want, err)
		}
		data, err := os.ReadFile(source)
		if err != nil || string(data) != original {
			t.Fatal("original changed")
		}
	}
}
func TestInconclusive(t *testing.T) {
	for _, event := range []string{
		`{"Package":"fixture/tests/sim","Action":"skip","Test":"TestSeeds"}`,
		`{"Output":"panic: test timed out after 5m"}`,
		`{"Action":"fail","Package":"fixture"}`,
	} {
		if _, err := result([]byte(event), errors.New("exit 1")); err == nil {
			t.Fatal("credited inconclusive result")
		}
	}
}

func TestRejectUnrelatedFailure(t *testing.T) {
	failures := []string{"example.org/fixture/tests/sim/TestSeeds", "example.org/fixture/tests/sim/TestDuplicateVoteExtra", "example.org/fixture/tests/other/TestDuplicateVote"}
	if detected(failures, "TestDuplicateVote") {
		t.Fatal("unrelated failure credited")
	}
	if !detected(append(failures, "example.org/fixture/tests/sim/TestDuplicateVote"), "TestDuplicateVote") {
		t.Fatal("expected detector missed")
	}
}

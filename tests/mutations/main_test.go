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
	if err != nil || len(list) != len(required) {
		t.Fatal(err)
	}
	names := make(map[string]bool) // package/test
	for _, m := range list {
		files, err := filepath.Glob("../../" + m.Package + "/*_test.go")
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range files {
			tree, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.SkipObjectResolution)
			if err != nil {
				t.Fatal(err)
			}
			for _, decl := range tree.Decls {
				if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil {
					names[m.Package+"/"+fn.Name.Name] = true
				}
			}
		}
	}
	for _, m := range list {
		test, _, _ := strings.Cut(m.Detector, "/")
		if !names[m.Package+"/"+test] || test == "TestSeeds" {
			t.Errorf("mutation %s needs a specific scenario or sweep, got %s in %s", m.ID, m.Detector, m.Package)
		}
	}
	if _, err = catalogue(strings.NewReader("id\trule\tcoverage\tpackage\texpected detector\n")); err == nil {
		t.Fatal("empty manifest")
	}
}

// A package that the copy lacks breaks the clean suite, so that no mutant is
// tried at all.
func TestCopyIsComplete(t *testing.T) {
	root, dir := "../..", t.TempDir()
	// The commit of the copy must not reach a repository named here.
	other := filepath.Join(t.TempDir(), "other")
	t.Setenv("GIT_DIR", other)
	if err := copyModule(root, dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(other); err == nil {
		t.Fatal("the copy used the repository in GIT_DIR")
	}
	if _, err := os.Stat(filepath.Join(dir, ".git", "HEAD")); err != nil {
		t.Fatal(err)
	}
	packages := func(dir string) string {
		out, err := command(dir, "go", "list", "./...").CombinedOutput()
		if err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		return string(out)
	}
	if want, got := packages(root), packages(dir); got != want {
		t.Errorf("the copy has the packages\n%swant\n%s", got, want)
	}
	// deployments tests the files of Compose, which are at the top.
	if out, err := command(dir, "go", "test", "./cmd/panchbench", "./deployments").CombinedOutput(); err != nil {
		t.Errorf("%v\n%s", err, out)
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
	for _, name := range []string{"internal", "cmd", "tests", "pkg", "proto", "docs", "deployments", "scripts", "benchmarks", "benchmarks/load", "benchmarks/panch", "tests/sim", "internal/x"} {
		if err := os.Mkdir(filepath.Join(root, name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"go.sum", "SPEC.md", "AGENTS.md", "CLAUDE.md", "compose.yaml", "compose-5.yaml"} {
		put(name, "")
	}
	put("go.mod", "module example.org/fixture\n\ngo 1.27.5\n")
	put("tests/sim/run_test.go", `package sim
import "testing"
func TestRule(t *testing.T) { t.Run("sub", func(t *testing.T) { if !safe { t.Fatal("unsafe") } }) }
func TestFaults(t *testing.T) { if !safe { t.Fatal("seed=7 nodes=3 profile=storm: rule broken") } }
func TestOther(t *testing.T) { if !safe { panic("hides the tests after it") } }
`)
	// The same names in another package must not be mistaken for the detector.
	put("internal/x/x_test.go", "package x\nimport \"testing\"\nfunc TestRule(t *testing.T) { t.Run(\"sub\", func(*testing.T) {}) }\n")
	rule := mutation{Package: simulator, Detector: "TestRule/sub"}
	original := "package sim\nconst safe = true\n"
	source := put("tests/sim/run.go", original)
	if err := baseline(root, []mutation{rule, {Package: "internal/x", Detector: "TestRule/sub"}}); err != nil {
		t.Fatal(err)
	}
	if err := baseline(root, []mutation{{Package: simulator, Detector: "TestGone"}}); err == nil {
		t.Fatal("missing detector went unnoticed")
	}
	for _, tc := range []struct{ old, new, detector, want string }{
		{"true", "false", "TestRule/sub", ""},
		{"true", "!false", "TestRule/sub", "survived"},
		{"true", "false", "TestRule/gone", "did not run"},
		{"true", "missing", "TestRule/sub", "build failure"},
		{"false", "true", "TestRule/sub", "apply"},
	} {
		patch := put("sample.patch", "--- a/tests/sim/run.go\n+++ b/tests/sim/run.go\n@@ -2 +2 @@\n-const safe = "+tc.old+"\n+const safe = "+tc.new+"\n")
		random, err := trial(root, patch, mutation{Package: simulator, Detector: tc.detector}, 10)
		if tc.want == "" && (err != nil || random != "seed 7 (storm): rule broken") || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Fatalf("want %q got %q, %v", tc.want, random, err)
		}
		if tc.want == "" {
			if _, err := trial(root, patch, mutation{Package: "internal/x", Detector: "TestRule/sub"}, 10); err == nil || !strings.Contains(err.Error(), "survived") {
				t.Fatalf("a detector in another package gave %v", err)
			}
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
		if _, err := parse([]byte(event), errors.New("exit 1")); err == nil {
			t.Fatal("credited inconclusive result")
		}
	}
}

func TestRejectUnrelatedFailure(t *testing.T) {
	failures := []string{"example.org/fixture/tests/sim/TestSeeds", "example.org/fixture/tests/sim/TestDuplicateVoteExtra", "example.org/fixture/tests/other/TestDuplicateVote"}
	if contains(failures, simulator, "TestDuplicateVote") {
		t.Fatal("unrelated failure credited")
	}
	if !contains(append(failures, "example.org/fixture/tests/sim/TestDuplicateVote"), simulator, "TestDuplicateVote") {
		t.Fatal("expected detector missed")
	}
}

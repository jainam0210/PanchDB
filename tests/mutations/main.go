// Command mutations checks a fixed suite against one isolated copy per patch.
package main

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

type mutation struct{ ID, Rule, Coverage, Detector string }

func catalogue(r io.Reader) ([]mutation, error) {
	rd := csv.NewReader(r)
	rd.Comma = '\t'
	rd.FieldsPerRecord = 4
	rows, err := rd.ReadAll()
	if err != nil {
		return nil, err
	}
	if len(rows) != 17 || strings.Join(rows[0], "\t") != "id\trule\tcoverage\texpected detector" {
		return nil, errors.New("expected header and 16 mutations")
	}
	var list []mutation
	for i, row := range rows[1:] {
		if row[0] != fmt.Sprintf("%02d", i+1) || row[1] == "" || (row[2] != "directed" && row[2] != "crash sweep") || !strings.HasPrefix(row[3], "Test") {
			return nil, fmt.Errorf("invalid mutation row %d", i+1)
		}
		list = append(list, mutation{row[0], row[1], row[2], row[3]})
	}
	return list, nil
}

// Copy only the Go module inputs. In particular the copy cannot point back
// into the worktree's Git directory, a data directory or a local cache.
func copyModule(root, dir string) error {
	for _, name := range []string{"go.mod", "go.sum", "SPEC.md", "AGENTS.md", "CLAUDE.md"} {
		b, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			return err
		}
		if err = os.WriteFile(filepath.Join(dir, name), b, 0600); err != nil {
			return err
		}
	}
	for _, name := range []string{"internal", "cmd", "tests", "pkg", "proto", "docs"} {
		if err := os.CopyFS(filepath.Join(dir, name), os.DirFS(filepath.Join(root, name))); err != nil {
			return err
		}
	}
	return nil
}
func command(dir, name string, args ...string) *exec.Cmd {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Env = append(cmd.Environ(), "GOWORK=off", "SEED=")
	return cmd
}
func apply(dir, file string) error {
	out, err := command(dir, "patch", "--batch", "--forward", "--fuzz=0", "-p1", "-i", file).CombinedOutput()
	if err != nil {
		return fmt.Errorf("apply %s: %w\n%s", file, err, out)
	}
	return nil
}

type testEvent struct{ Action, Package, Test, Output string }

// Require a failing named test. Build errors, timeouts, skipped simulations
// and infrastructure failures provide no evidence that a mutant was caught.
func result(data []byte, exit error) ([]string, error) {
	d := json.NewDecoder(bytes.NewReader(data))
	var failed []string
	var skipped bool
	var ran bool
	for {
		var e testEvent
		err := d.Decode(&e)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("test stream: %w", err)
		}
		if strings.Contains(e.Output, "test timed out after") || e.Action == "build-fail" {
			return nil, errors.New("timeout or build failure")
		}
		if strings.HasSuffix(e.Package, "/tests/sim") {
			if e.Action == "skip" && e.Test != "" {
				skipped = true
			}
			if e.Action == "pass" && e.Test == "TestSeeds" {
				ran = true
			}
		}
		if e.Action == "fail" && e.Test != "" {
			failed = append(failed, e.Package+"/"+e.Test)
		}
	}
	if skipped {
		return nil, errors.New("simulation skipped")
	}
	if exit != nil && len(failed) == 0 {
		return nil, fmt.Errorf("suite failed without a named detector: %w", exit)
	}
	if exit == nil && !ran {
		return nil, errors.New("seed suite did not run")
	}
	return failed, nil
}
func suite(dir string) ([]string, error) {
	cmd := command(dir, "go", "test", "-json", "-count=1", "-timeout=5m", "./...")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	data, exit := cmd.Output()
	failed, err := result(data, exit)
	if err != nil {
		return nil, fmt.Errorf("%w\n%s\n%s", err, stderr.Bytes(), data)
	}
	return failed, nil
}
func detected(failed []string, expected string) bool {
	for _, test := range failed {
		if strings.HasSuffix(test, "/tests/sim/"+expected) {
			return true
		}
	}
	return false
}

func trial(root, patch, expected string) error {
	dir, err := os.MkdirTemp("/tmp", "panchdb-mutation-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	if err = copyModule(root, dir); err != nil {
		return err
	}
	if patch != "" {
		if err = apply(dir, patch); err != nil {
			return err
		}
	}
	failed, err := suite(dir)
	if err != nil {
		return err
	}
	if patch == "" {
		if len(failed) > 0 {
			return fmt.Errorf("baseline failed: %v", failed)
		}
		return nil
	}
	if len(failed) == 0 {
		return errors.New("mutant survived")
	}
	if !detected(failed, expected) {
		return fmt.Errorf("expected %s to fail, observed %v", expected, failed)
	}
	fmt.Printf("caught by %s\n", strings.Join(failed, ", "))
	return nil
}
func run(root string) error {
	dir := filepath.Join(root, "tests", "mutations")
	f, err := os.Open(filepath.Join(dir, "manifest.tsv"))
	if err != nil {
		return err
	}
	defer f.Close()
	list, err := catalogue(f)
	if err != nil {
		return err
	}
	var missing []string
	for _, m := range list {
		if _, err = os.Stat(filepath.Join(dir, m.ID+".patch")); err != nil {
			missing = append(missing, m.ID)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing patches for %s", strings.Join(missing, ", "))
	}
	if err = trial(root, "", ""); err != nil {
		return fmt.Errorf("clean suite: %w", err)
	}
	var failures []error
	for _, m := range list {
		fmt.Printf("%s %s (expected %s)\n", m.ID, m.Rule, m.Detector)
		if err = trial(root, filepath.Join(dir, m.ID+".patch"), m.Detector); err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", m.ID, err))
		}
	}
	return errors.Join(failures...)
}
func main() {
	root, err := os.Getwd()
	if err == nil {
		err = run(root)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

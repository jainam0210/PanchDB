// Command mutations checks that the suite notices when one rule is broken. Each
// patch gets its own copy of the module. There the named detector runs alone and
// must fail, so that a panic in some other test cannot stand in for it. Then the
// random fault schedule runs alone, to report which seed finds the fault. That
// part is information: a miss there does not fail the run.
package main

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

type mutation struct{ ID, Rule, Coverage, Package, Detector string }

// SPEC section 14 lists 1 to 16. The owner added the variants of 14, and 17.
// 16a, 18, 19, 20, 22 and 27 to 30 break the code around the core, which the
// simulator does not run. 20 to 30 come from the two reviews.
var required = []string{"01", "02", "03", "04", "05", "06", "07", "08", "09", "10", "11", "12", "13", "14", "14a", "14b", "15", "16", "16a", "17", "18", "19", "20", "21", "22", "23", "24", "25", "26", "27", "28", "29", "30"}

func catalogue(r io.Reader) ([]mutation, error) {
	rd := csv.NewReader(r)
	rd.Comma = '\t'
	rd.FieldsPerRecord = 5
	rows, err := rd.ReadAll()
	if err != nil {
		return nil, err
	}
	if len(rows) != len(required)+1 || strings.Join(rows[0], "\t") != "id\trule\tcoverage\tpackage\texpected detector" {
		return nil, fmt.Errorf("expected header and %d mutations", len(required))
	}
	var list []mutation
	for i, row := range rows[1:] {
		if row[0] != required[i] || row[1] == "" || (row[2] != "directed" && row[2] != "crash sweep") || row[3] == "" || !strings.HasPrefix(row[4], "Test") {
			return nil, fmt.Errorf("invalid mutation row %d", i+1)
		}
		list = append(list, mutation{row[0], row[1], row[2], row[3], row[4]})
	}
	return list, nil
}

// Copy only the Go module inputs, so not benchmarks/results. In particular the copy cannot point back
// into the worktree's Git directory, a data directory or a local cache.
func copyModule(root, dir string) error {
	for _, name := range []string{"go.mod", "go.sum", "SPEC.md", "AGENTS.md", "CLAUDE.md", "compose.yaml", "compose-5.yaml"} {
		b, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			return err
		}
		if err = os.WriteFile(filepath.Join(dir, name), b, 0600); err != nil {
			return err
		}
	}
	for _, name := range []string{"internal", "cmd", "tests", "pkg", "proto", "docs", "deployments", "scripts", "benchmarks/load", "benchmarks/panch"} {
		if err := os.CopyFS(filepath.Join(dir, name), os.DirFS(filepath.Join(root, name))); err != nil {
			return err
		}
	}
	// panchbench names the commit in every result, so the copy needs one.
	for _, args := range [][]string{{"init", "--quiet"}, {"-c", "user.name=mutations", "-c", "user.email=mutations@example.org", "commit", "--quiet", "--allow-empty", "--message=copy"}} {
		if out, err := command(dir, "git", args...).CombinedOutput(); err != nil {
			return fmt.Errorf("git %s: %w\n%s", args[0], err, out)
		}
	}
	return nil
}

// command runs in a copy. A variable such as GIT_DIR, which Git sets for its
// hooks, would lead it back to the worktree's repository, and the settings of
// the user could sign the commit or run hooks.
func command(dir, name string, args ...string) *exec.Cmd {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	env := slices.DeleteFunc(cmd.Environ(), func(v string) bool { return strings.HasPrefix(v, "GIT_") })
	cmd.Env = append(env, "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1", "GOWORK=off", "SEED=", "SIM_SEEDS=", "SIM_BUDGET=")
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

// report is what one run of the tests showed.
type report struct {
	failed, passed []string // package/test
	output         string   // of the tests, without the JSON around it
}

// parse reads the test stream. Build errors, timeouts, skipped simulations and
// infrastructure failures are errors: they show nothing about a mutant.
func parse(data []byte, exit error) (report, error) {
	d := json.NewDecoder(bytes.NewReader(data))
	var r report
	var output strings.Builder
	for {
		var e testEvent
		err := d.Decode(&e)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return r, fmt.Errorf("test stream: %w", err)
		}
		output.WriteString(e.Output)
		if strings.Contains(e.Output, "test timed out after") || e.Action == "build-fail" {
			return r, errors.New("timeout or build failure")
		}
		if e.Test == "" {
			continue
		}
		switch e.Action {
		case "skip":
			if strings.HasSuffix(e.Package, "/tests/sim") {
				return r, errors.New("simulation skipped")
			}
		case "fail":
			r.failed = append(r.failed, e.Package+"/"+e.Test)
		case "pass":
			r.passed = append(r.passed, e.Package+"/"+e.Test)
		}
	}
	r.output = output.String()
	if exit != nil && len(r.failed) == 0 {
		return r, fmt.Errorf("suite failed without a named detector: %w", exit)
	}
	return r, nil
}

func goTest(dir string, env []string, args ...string) (report, error) {
	cmd := command(dir, "go", append([]string{"test", "-json", "-count=1", "-timeout=20m"}, args...)...)
	cmd.Env = append(cmd.Env, env...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	data, exit := cmd.Output()
	r, err := parse(data, exit)
	if err != nil {
		return r, fmt.Errorf("%w\n%s\n%s", err, stderr.Bytes(), data)
	}
	return r, nil
}

const simulator = "tests/sim"

func contains(tests []string, pkg, name string) bool {
	return slices.ContainsFunc(tests, func(test string) bool { return strings.HasSuffix(test, "/"+pkg+"/"+name) })
}

// only is a -run pattern for one test or subtest.
func only(name string) string {
	return "^" + strings.ReplaceAll(name, "/", "$/^") + "$"
}

// prepare makes a copy of the module with a patch, or without any.
func prepare(root, patch string) (dir string, err error) {
	if dir, err = os.MkdirTemp("", "panchdb-mutation-"); err != nil {
		return "", err
	}
	if err = copyModule(root, dir); err == nil && patch != "" {
		err = apply(dir, patch)
	}
	if err != nil {
		return "", errors.Join(err, os.RemoveAll(dir))
	}
	return dir, nil
}

// baseline requires the whole suite to pass without a patch, each detector too.
func baseline(root string, list []mutation) error {
	dir, err := prepare(root, "")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	r, err := goTest(dir, nil, "./...")
	if err != nil {
		return err
	}
	if len(r.failed) > 0 {
		return fmt.Errorf("baseline failed: %v", r.failed)
	}
	for _, m := range list {
		if !contains(r.passed, m.Package, m.Detector) {
			return fmt.Errorf("%s did not run in %s", m.Detector, m.Package)
		}
	}
	return nil
}

// detect runs only the named detector. It must run, and it must fail itself.
func detect(dir, pkg, name string) error {
	r, err := goTest(dir, nil, "-run", only(name), "./"+pkg)
	switch {
	case err != nil:
		return err
	case contains(r.failed, pkg, name):
		return nil
	case contains(r.passed, pkg, name):
		return fmt.Errorf("mutant survived %s", name)
	default:
		return fmt.Errorf("%s did not run", name)
	}
}

var seedFailure = regexp.MustCompile(`seed=(\d+) nodes=\d+ profile=(\w+): (.*)`)

// search runs the random fault schedule alone and says which seed failed first.
func search(dir string, seeds int) (string, error) {
	r, err := goTest(dir, []string{fmt.Sprintf("SIM_SEEDS=1-%d", seeds)}, "-run", only("TestFaults"), "./tests/sim")
	if err != nil {
		return "", err
	}
	if contains(r.passed, simulator, "TestFaults") {
		return fmt.Sprintf("not caught in seeds 1 to %d", seeds), nil
	}
	m := seedFailure.FindStringSubmatch(r.output)
	if m == nil {
		return "", errors.New("random schedule failed without naming a seed")
	}
	if strings.Contains(m[3], "inconclusive") {
		return "", fmt.Errorf("inconclusive at seed %s", m[1])
	}
	return fmt.Sprintf("seed %s (%s): %s", m[1], m[2], m[3]), nil
}

// simulated finds a change to a package that the simulator runs as it is.
var simulated = regexp.MustCompile(`(?m)^\+\+\+ b/internal/(raft|kv|wal|snapshot)/`)

func trial(root, patch string, m mutation, seeds int) (string, error) {
	dir, err := prepare(root, patch)
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(dir)
	change, err := os.ReadFile(patch)
	if err != nil {
		return "", err
	}
	err = detect(dir, m.Package, m.Detector)
	random := "not searched"
	if m.Package != simulator && !simulated.Match(change) {
		random = "not searched, the simulator does not run this code"
	} else if seeds > 0 {
		var inconclusive error
		random, inconclusive = search(dir, seeds)
		err = errors.Join(err, inconclusive)
	}
	return random, err
}

func run(root string, seeds int, out io.Writer) error {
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
	if err = baseline(root, list); err != nil {
		return fmt.Errorf("clean suite: %w", err)
	}
	fmt.Fprintln(out, "clean suite passed")
	var failures []error
	for _, m := range list {
		random, err := trial(root, filepath.Join(dir, m.ID+".patch"), m, seeds)
		if err != nil {
			fmt.Fprintf(out, "%-3s FAILED  %s\n    by %s; random seeds alone: %s\n", m.ID, m.Rule, m.Detector, random)
			failures = append(failures, fmt.Errorf("%s: %w", m.ID, err))
			continue
		}
		fmt.Fprintf(out, "%-3s caught  %s\n    by %s; random seeds alone: %s\n", m.ID, m.Rule, m.Detector, random)
	}
	if len(failures) == 0 {
		fmt.Fprintf(out, "all %d mutants caught by their named detectors\n", len(list))
	}
	return errors.Join(failures...)
}

func main() {
	seeds := flag.Int("seeds", 1000, "random seeds to try per mutant, 0 for none")
	flag.Parse()
	root, err := os.Getwd()
	if err == nil {
		err = run(root, *seeds, os.Stdout)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

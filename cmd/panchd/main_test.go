package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	bad := filepath.Join(t.TempDir(), "bad.yaml")
	if err := os.WriteFile(bad, []byte("cluster_idd: x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	good := "../../deployments/local/node1.yaml"
	for name, tc := range map[string]struct {
		args []string
		code int
		want string
	}{
		"help":            {[]string{"--help"}, exitOK, ""},
		"no config":       {nil, exitUsage, "config"},
		"unknown flag":    {[]string{"--nope"}, exitUsage, "nope"},
		"argument":        {[]string{"--config", good, "x"}, exitUsage, "x"},
		"both init flags": {[]string{"--config", good, "--init", "--init-if-empty"}, exitUsage, "init-if-empty"},
		"missing file":    {[]string{"--config", bad + "x"}, exitFailure, "no such file"},
		"unknown field":   {[]string{"--config", bad}, exitFailure, "cluster_idd"},
		"valid config":    {[]string{"--config", good}, exitFailure, "not implemented yet"},
	} {
		t.Run(name, func(t *testing.T) {
			var out, errOut bytes.Buffer
			if code := run(tc.args, &out, &errOut); code != tc.code || !strings.Contains(errOut.String(), tc.want) {
				t.Fatalf("exit %d, stderr %q; want %d and %q", code, errOut.String(), tc.code, tc.want)
			}
		})
	}
}

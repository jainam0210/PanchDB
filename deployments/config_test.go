package deployments_test

import (
	"fmt"
	"net"
	"os"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/jainam0210/PanchDB/internal/config"
)

// load also checks what all deployments share: the thresholds and limits are
// the defaults, and are written out in the file.
func load(t *testing.T, file string) config.Config {
	t.Helper()
	c, err := config.Load(file)
	if err != nil {
		t.Fatal(err)
	}
	d := config.Default()
	if c.Snapshot != d.Snapshot || c.Limits != d.Limits || c.Timing != d.Timing || c.Sync != config.SyncAlways {
		t.Errorf("%s does not have the default settings", file)
	}
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"entries:", "log_bytes:", "tail_entries:", "max_incoming_bytes:", "group_commit_events:"} {
		if !strings.Contains(string(b), name) {
			t.Errorf("%s does not show %s", file, name)
		}
	}
	return c
}

func TestComposeConfigs(t *testing.T) {
	for _, n := range []int{3, 5} {
		for i := 1; i <= n; i++ {
			c := load(t, fmt.Sprintf("compose-%d/node%d.yaml", n, i))
			if len(c.Members) != n || int(c.NodeID) != i || !c.FaultInjection || c.DataDir != "/data/db" {
				t.Fatalf("bad node %d/%d", i, n)
			}
		}
	}
}

func TestLocalConfigsStayOnLoopback(t *testing.T) {
	for i := 1; i <= 3; i++ {
		c := load(t, fmt.Sprintf("local/node%d.yaml", i))
		for _, addr := range []string{c.PeerListen, c.ClientListen, c.MetricsListen, config.Default().MetricsListen} {
			if host, _, err := net.SplitHostPort(addr); err != nil || !net.ParseIP(host).IsLoopback() {
				t.Errorf("node %d listens on %s", i, addr)
			}
		}
	}
}

// Containers listen on all their interfaces, metrics included, so the published
// ports are what keeps them off the network.
func TestPublishedPortsStayOnLoopback(t *testing.T) {
	for _, n := range []int{3, 5} {
		file := map[int]string{3: "../compose.yaml", 5: "../compose-5.yaml"}[n]
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var c struct {
			Services map[string]struct {
				Ports       []string
				NetworkMode string `yaml:"network_mode"`
			}
		}
		if err := yaml.Unmarshal(b, &c); err != nil {
			t.Fatal(err)
		}
		if len(c.Services) != n+2 {
			t.Errorf("%s has %d services", file, len(c.Services))
		}
		for name, s := range c.Services {
			if len(s.Ports) == 0 || s.NetworkMode != "" {
				t.Errorf("%s: %s has ports %v and network mode %q", file, name, s.Ports, s.NetworkMode)
			}
			for _, p := range s.Ports {
				if !strings.HasPrefix(p, "127.0.0.1:") {
					t.Errorf("%s: %s publishes %s", file, name, p)
				}
			}
		}
	}
}

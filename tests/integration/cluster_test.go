package integration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/jainam0210/PanchDB/internal/pb"
	"github.com/jainam0210/PanchDB/pkg/client"
	"github.com/jainam0210/PanchDB/tests/testnet"
)

const patience = 60 * time.Second

var (
	enabled = os.Getenv("PANCHDB_E2E") == "1"
	// root holds the binaries and one directory per test.
	root string
	// starts runs functions on one thread that lives as long as the process.
	// Linux kills a child with Pdeathsig when the thread that started it ends.
	starts = make(chan func())
)

func TestMain(m *testing.M) {
	if !enabled {
		os.Exit(m.Run())
	}
	go func() {
		runtime.LockOSThread()
		for f := range starts {
			f()
		}
	}()
	code, err := buildAndRun(m)
	if err != nil {
		fmt.Fprintln(os.Stderr, "integration:", err)
		code = 1
	}
	os.Exit(code)
}

func buildAndRun(m *testing.M) (int, error) {
	base := os.Getenv("E2E_DIR")
	if base == "" {
		base = os.TempDir()
	}
	if err := os.MkdirAll(base, 0o755); err != nil {
		return 0, err
	}
	var err error
	if root, err = os.MkdirTemp(base, "run-"); err != nil {
		return 0, err
	}
	args := []string{"build", "-o", root + "/"}
	if os.Getenv("E2E_RACE") == "1" {
		args = append(args, "-race")
	}
	build := exec.Command("go", append(args, "../../cmd/panchd", "../../cmd/panchctl")...)
	if out, err := build.CombinedOutput(); err != nil {
		return 0, fmt.Errorf("build: %w\n%s", err, out)
	}
	code := m.Run()
	if code == 0 {
		return 0, os.RemoveAll(root)
	}
	fmt.Fprintln(os.Stderr, "integration: the files of this run are in", root)
	return code, nil
}

func e2e(t *testing.T) {
	t.Helper()
	if !enabled {
		t.Skip("needs real processes: run make e2e")
	}
}

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func eventually(t testing.TB, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(patience); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

type process struct {
	id     uint64
	client string // address
	peer   string // address for the other nodes
	scrape string // address of the metrics
	config string
	log    string
	conn   *grpc.ClientConn
	pb.ClusterClient
	pb.AdminClient

	cmd  *exec.Cmd // nil while it is down
	exit chan error
}

type cluster struct {
	t   testing.TB
	dir string
	p   map[uint64]*process
}

// newCluster starts a cluster of processes. extra is added to each configuration.
func newCluster(t testing.TB, size int, extra string) *cluster {
	t.Helper()
	c := &cluster{t: t, dir: filepath.Join(root, strings.ReplaceAll(t.Name(), "/", "-")), p: map[uint64]*process{}}
	must(t, os.MkdirAll(c.dir, 0o755))
	members := ""
	peers := map[uint64]string{}
	for id := uint64(1); id <= uint64(size); id++ {
		p := &process{id: id, client: testnet.Reserve(t), scrape: testnet.Reserve(t), config: filepath.Join(c.dir, fmt.Sprintf("node%d.yaml", id)), log: filepath.Join(c.dir, fmt.Sprintf("node%d.log", id))}
		p.peer = testnet.Reserve(t)
		peers[id] = p.peer
		members += fmt.Sprintf("  - {id: %d, peer_address: %q, client_address: %q}\n", id, peers[id], p.client)
		c.p[id] = p
	}
	for id, p := range c.p {
		text := fmt.Sprintf(`cluster_id: %q
node_id: %d
data_dir: %s
peer_listen: %s
client_listen: %s
metrics_listen: %s
fault_injection: true
timing: {tick: 10ms, heartbeat: 40ms, election_timeout_min: 250ms, election_timeout_max: 500ms}
members:
%s%s
`, t.Name(), id, filepath.Join(c.dir, fmt.Sprintf("data%d", id)), peers[id], p.client, p.scrape, members, extra)
		must(t, os.WriteFile(p.config, []byte(text), 0o644))
		var err error
		p.conn, err = grpc.NewClient("passthrough:///"+p.client, grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithConnectParams(grpc.ConnectParams{MinConnectTimeout: time.Second}))
		must(t, err)
		p.ClusterClient, p.AdminClient = pb.NewClusterClient(p.conn), pb.NewAdminClient(p.conn)
	}
	t.Cleanup(func() {
		for _, p := range c.p {
			c.kill(p.id)
			_ = p.conn.Close()
			b, err := os.ReadFile(p.log)
			if err != nil {
				t.Error(err)
			}
			// A test can pass although a node crashed or, with E2E_RACE=1, had a
			// data race.
			if bytes.Contains(b, []byte("DATA RACE")) || bytes.Contains(b, []byte("panic: ")) {
				t.Errorf("node %d had a data race or a panic: see %s", p.id, p.log)
			}
			if t.Failed() {
				lines := strings.Split(strings.TrimSpace(string(b)), "\n")
				t.Logf("last lines of node %d (all in %s):\n%s", p.id, p.log, strings.Join(lines[max(0, len(lines)-15):], "\n"))
			}
		}
		if !t.Failed() {
			_ = os.RemoveAll(c.dir) // the run directory goes too, at the end
		}
	})
	for id := range c.p {
		c.start(id, "--init")
	}
	return c
}

func (c *cluster) start(id uint64, flags ...string) {
	c.t.Helper()
	p := c.p[id]
	log, err := os.OpenFile(p.log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	must(c.t, err)
	defer log.Close()
	cmd := exec.Command(filepath.Join(root, "panchd"), append([]string{"--config", p.config}, flags...)...)
	cmd.Stdout, cmd.Stderr = log, log
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	started := make(chan error)
	starts <- func() { started <- cmd.Start() }
	must(c.t, <-started)
	p.cmd, p.exit = cmd, make(chan error, 1)
	go func() { p.exit <- cmd.Wait() }()
}

// kill is kill -9. It does nothing to a node that is down.
func (c *cluster) kill(id uint64) {
	if p := c.p[id]; p.cmd != nil {
		_ = p.cmd.Process.Kill()
		<-p.exit
		p.cmd = nil
	}
}

// terminate stops a node with SIGTERM, which must end in exit code 0.
func (c *cluster) terminate(id uint64) {
	c.t.Helper()
	p := c.p[id]
	must(c.t, p.cmd.Process.Signal(syscall.SIGTERM))
	select {
	case err := <-p.exit:
		if err != nil {
			c.t.Fatalf("node %d ended with %v after SIGTERM", id, err)
		}
	case <-time.After(patience):
		_ = p.cmd.Process.Signal(syscall.SIGQUIT) // leaves the stacks in the log
		<-p.exit
		p.cmd = nil
		c.t.Fatalf("node %d did not stop; its log has the stacks", id)
	}
	p.cmd = nil
}

func (c *cluster) status(id uint64) (*pb.StatusResponse, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return c.p[id].Status(ctx, &pb.StatusRequest{})
}

// leader waits for a leader other than not. It does not look at the commit
// index, which never catches up with the log while there is load.
func (c *cluster) leader(not uint64) uint64 {
	c.t.Helper()
	var leader uint64
	eventually(c.t, "a leader", func() bool {
		leader = 0
		var term uint64
		for id, p := range c.p {
			if id == not || p.cmd == nil {
				continue
			}
			s, err := c.status(id)
			if err == nil && s.GetRole() == pb.Role_ROLE_LEADER && s.GetHeader().GetTerm() > term {
				leader, term = id, s.GetHeader().GetTerm()
			}
		}
		return leader != 0
	})
	return leader
}

func (c *cluster) follower() uint64 { return c.leader(0)%uint64(len(c.p)) + 1 }

func (c *cluster) endpoints() []string {
	var list []string
	for id := uint64(1); id <= uint64(len(c.p)); id++ {
		list = append(list, c.p[id].client)
	}
	return list
}

func connect(t testing.TB, timeout time.Duration, endpoints ...string) *client.Client {
	t.Helper()
	c, err := client.New(client.Options{Endpoints: endpoints, Timeout: timeout})
	must(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// ctl runs panchctl against all nodes and checks its exit code.
func (c *cluster) ctl(want int, args ...string) string {
	c.t.Helper()
	cmd := exec.Command(filepath.Join(root, "panchctl"), append(args, "--endpoints", strings.Join(c.endpoints(), ","))...)
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	err := cmd.Run()
	if e := (*exec.ExitError)(nil); err != nil && !errors.As(err, &e) {
		c.t.Fatal(err)
	}
	if got := cmd.ProcessState.ExitCode(); got != want {
		c.t.Fatalf("panchctl %v: exit %d, want %d\n%s%s", args, got, want, out.String(), errOut.String())
	}
	return out.String()
}

// logged counts the lines of a node's log with a message.
func (c *cluster) logged(id uint64, msg string) int {
	b, err := os.ReadFile(c.p[id].log)
	must(c.t, err)
	return strings.Count(string(b), fmt.Sprintf(`"msg":%q`, msg))
}

// converged waits until every running node has applied the same index.
func (c *cluster) converged() {
	c.t.Helper()
	eventually(c.t, "the nodes to converge", func() bool {
		var index uint64
		for id, p := range c.p {
			if p.cmd == nil {
				continue
			}
			s, err := c.status(id)
			if err != nil || s.GetHeader().GetAppliedIndex() != s.GetLastLogIndex() || index != 0 && index != s.GetLastLogIndex() {
				return false
			}
			index = s.GetLastLogIndex()
		}
		return true
	})
}

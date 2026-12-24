package deployments_test

import (
	"fmt"
	"testing"

	"github.com/jainam0210/PanchDB/internal/config"
)

func TestComposeConfigs(t *testing.T) {
	for _, n := range []int{3, 5} {
		for i := 1; i <= n; i++ {
			c, err := config.Load(fmt.Sprintf("compose-%d/node%d.yaml", n, i))
			if err != nil {
				t.Fatal(err)
			}
			if len(c.Members) != n || int(c.NodeID) != i || !c.FaultInjection || c.Sync != "always" || c.DataDir != "/data/db" {
				t.Fatalf("bad node %d/%d", i, n)
			}
		}
	}
}

package deployments_test

import (
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
)

type panel struct {
	Type, Title string
	GridPos     struct{ X, Y, W, H int }
	Targets     []struct{ Expr, LegendFormat string }
	Options     struct{ TextMode string }
	FieldConfig struct {
		Defaults struct {
			Mappings []struct {
				Options map[string]struct{ Text, Color string }
			}
		}
	}
}

type board struct {
	Panels      []panel
	Annotations struct {
		List []struct {
			Enable            bool
			Expr, TitleFormat string
		}
	}
}

func loadBoard(t *testing.T) board {
	t.Helper()
	raw, err := os.ReadFile("monitoring/boards/panchdb.json")
	if err != nil {
		t.Fatal(err)
	}
	var b board
	if err := json.Unmarshal(raw, &b); err != nil {
		t.Fatal(err)
	}
	return b
}

func (b board) find(t *testing.T, title string) panel {
	t.Helper()
	for _, p := range b.Panels {
		if strings.HasPrefix(p.Title, title) {
			return p
		}
	}
	t.Fatalf("no panel %q", title)
	return panel{}
}

func TestDashboardShowsTheStateFirst(t *testing.T) {
	b := loadBoard(t)
	for i, title := range []string{"Current leader", "Nodes up", "Term", "Commit index"} {
		if p := b.Panels[i]; p.Title != title || p.Type != "stat" || p.GridPos.Y != 0 {
			t.Errorf("panel %d is %q of type %s in row %d, want the large value %q at the top", i, p.Title, p.Type, p.GridPos.Y, title)
		}
	}
	p := b.find(t, "Role of each node")
	if p.Type != "state-timeline" || len(p.Targets) != 1 || p.Targets[0].LegendFormat != "node {{node}}" {
		t.Fatalf("the roles must be a timeline with one row for each node: %+v", p)
	}
	// Both sides of the "or" must keep the same labels. With others, a node that
	// goes down would continue in a second row.
	if n := strings.Count(p.Targets[0].Expr, "sum by (node) ("); n != 2 {
		t.Errorf("%d parts of %q are summed by node only, want 2", n, p.Targets[0].Expr)
	}
	var texts []string
	for _, v := range []string{"0", "1", "2", "3", "4"} {
		texts = append(texts, p.FieldConfig.Defaults.Mappings[0].Options[v].Text)
	}
	if got := strings.Join(texts, " "); got != "down follower pre-candidate candidate leader" {
		t.Errorf("the roles are shown as %q", got)
	}
	for i, role := range []string{"follower", "pre_candidate", "candidate", "leader"} {
		if want := string(rune('1'+i)) + ` * panchdb_role{role="` + role + `"}`; !strings.Contains(p.Targets[0].Expr, want) {
			t.Errorf("the timeline does not contain %s", want)
		}
	}
}

func TestDashboardSeparatesClientOperations(t *testing.T) {
	b := loadBoard(t)
	for title, selector := range map[string]string{
		"Client operations": `operation!="RegisterSession"`, "RegisterSession": `operation="RegisterSession"`,
	} {
		expr := b.find(t, title).Targets[0].Expr
		if !strings.Contains(expr, selector) {
			t.Errorf("%s: %s does not select %s", title, expr, selector)
		}
		// A failover takes about a second. An average over many seconds hides it.
		m := regexp.MustCompile(`rate\([^\[]+\[(\w+)\]`).FindStringSubmatch(expr)
		if m == nil {
			t.Fatalf("%s: no rate in %s", title, expr)
		}
		if d, err := time.ParseDuration(m[1]); err != nil || d > 3*time.Second || d < 2*time.Second {
			t.Errorf("%s: the rate covers %s, want 2 or 3 scrapes of 1 s", title, m[1])
		}
	}
}

func TestDashboardMarksLeadersAndNamesNodes(t *testing.T) {
	b := loadBoard(t)
	if len(b.Annotations.List) != 1 || !b.Annotations.List[0].Enable ||
		!strings.Contains(b.Annotations.List[0].Expr, "panchdb_elections_won_total") || !strings.Contains(b.Annotations.List[0].TitleFormat, "node {{node}}") {
		t.Errorf("leader changes are not marked on the graphs: %+v", b.Annotations.List)
	}
	bare := regexp.MustCompile(`\{\{(node|peer)\}\}`)
	named := regexp.MustCompile(`(node|leader) \{\{(node|peer)\}\}`)
	for _, p := range b.Panels {
		for _, q := range p.Targets {
			if len(bare.FindAllString(q.LegendFormat, -1)) != len(named.FindAllString(q.LegendFormat, -1)) {
				t.Errorf("%s: the legend %q shows a bare number", p.Title, q.LegendFormat)
			}
		}
	}
}

// Every image of a node has the one name that make image builds.
func TestImageName(t *testing.T) {
	for _, file := range []string{"../compose.yaml", "../compose-5.yaml"} {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		names := regexp.MustCompile(`image: (panchdb\S*)`).FindAllStringSubmatch(string(raw), -1)
		if len(names) < 3 {
			t.Fatalf("%s has %d images of nodes", file, len(names))
		}
		for _, n := range names {
			if n[1] != "panchdb:dev" {
				t.Errorf("%s uses the image %s", file, n[1])
			}
		}
	}
	raw, err := os.ReadFile("../scripts/topology.py")
	if err != nil || !strings.Contains(string(raw), `IMAGE = "panchdb:dev"`) {
		t.Errorf("scripts/topology.py does not build panchdb:dev (%v)", err)
	}
}

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/jainam0210/PanchDB/internal/pb"
)

// These commands talk to single nodes. They bypass the client library, which
// talks to the cluster as a whole.

// view is what one endpoint says about itself, or why it could not be asked.
type view struct {
	endpoint string
	conn     *grpc.ClientConn
	status   *pb.StatusResponse
	err      error
}

// survey asks every endpoint at the same time. It returns a view for each, in
// the order of --endpoints, also for those that do not answer.
func (o *options) survey(ctx context.Context) (views []view, closeAll func()) {
	views = make([]view, len(o.endpoints))
	var wg sync.WaitGroup
	for i, e := range o.endpoints {
		wg.Go(func() {
			v := view{endpoint: e}
			v.conn, v.err = grpc.NewClient("passthrough:///"+e, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if v.err == nil {
				v.status, v.err = pb.NewClusterClient(v.conn).Status(ctx, &pb.StatusRequest{})
			}
			views[i] = v
		})
	}
	wg.Wait()
	return views, func() {
		for _, v := range views {
			if v.conn != nil {
				_ = v.conn.Close() // nothing was left to send
			}
		}
	}
}

// node finds the view of a node by its ID.
func node(views []view, id uint64) (view, error) {
	var missing []string
	for _, v := range views {
		if v.err != nil {
			missing = append(missing, v.endpoint)
		} else if v.status.GetHeader().GetNodeId() == id {
			return v, nil
		}
	}
	if len(missing) > 0 {
		return view{}, &exitError{code: exitUnavailable, err: fmt.Errorf("node %d was not found, and no answer came from %s", id, strings.Join(missing, ", "))}
	}
	return view{}, &exitError{code: exitFailure, err: fmt.Errorf("node %d is not behind any of the endpoints", id)}
}

// leader returns the leader of the highest term that anybody reports to lead. An
// isolated old leader may still believe that it leads an earlier term.
func leader(views []view) (view, error) {
	best := -1
	for i, v := range views {
		if v.err == nil && v.status.GetRole() == pb.Role_ROLE_LEADER &&
			(best < 0 || v.status.GetHeader().GetTerm() > views[best].status.GetHeader().GetTerm()) {
			best = i
		}
	}
	if best < 0 {
		return view{}, &exitError{code: exitUnavailable, err: errors.New("no endpoint reports to be the leader")}
	}
	return views[best], nil
}

// nodeError chooses the exit code for a failed call to one node.
func nodeError(v view, err error) error {
	if err == nil {
		return nil
	}
	code := exitUnavailable
	switch status.Code(err) {
	case codes.FailedPrecondition, codes.InvalidArgument, codes.Internal, codes.Unimplemented:
		code = exitFailure
	}
	return &exitError{code, fmt.Errorf("%s: %w", v.endpoint, err), v.endpoint + ": " + explain(err)}
}

// surveyed makes a command that first asks every endpoint.
func (o *options) surveyed(use, short string, args cobra.PositionalArgs, run func(ctx context.Context, views []view, w io.Writer, args []string) error) *cobra.Command {
	return &cobra.Command{Use: use, Short: short, Args: args, RunE: func(cmd *cobra.Command, args []string) error {
		ctx, cancel := context.WithTimeout(context.Background(), o.timeout)
		defer cancel()
		views, closeAll := o.survey(ctx)
		defer closeAll()
		return run(ctx, views, cmd.OutOrStdout(), args)
	}}
}

func roleName(r pb.Role) string { return strings.ToLower(strings.TrimPrefix(r.String(), "ROLE_")) }

// noAnswer says why a node has no status to show.
func (o *options) noAnswer(v view) string {
	if o.verbose {
		return v.err.Error()
	}
	return explain(v.err)
}

func (o *options) printStatus(_ context.Context, views []view, w io.Writer, _ []string) error {
	// Scripts depend on this form: one object per endpoint, whether it answered
	// or not.
	type row struct {
		Endpoint string          `json:"endpoint"`
		Error    string          `json:"error,omitempty"`
		Status   json.RawMessage `json:"status,omitempty"`
	}
	rows := make([]row, len(views))
	answered := false
	for i, v := range views {
		rows[i].Endpoint = v.endpoint
		if v.err != nil {
			rows[i].Error = o.noAnswer(v)
			continue
		}
		answered = true
		// Zero values are included, so that a script can rely on every field.
		b, err := protojson.MarshalOptions{EmitUnpopulated: true}.Marshal(v.status)
		if err != nil {
			return &exitError{code: exitFailure, err: err}
		}
		rows[i].Status = b
	}
	err := o.print(w, rows, func() {
		fmt.Fprintln(w, "Each row is that node's own view. The rows can disagree.")
		t := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		fmt.Fprintln(t, "ENDPOINT\tNODE\tROLE\tTERM\tLEADER\tCOMMIT\tAPPLIED\tLAST\tSNAPSHOT\tKEYS\tSESSIONS\tNOTES")
		for _, v := range views {
			if v.err != nil {
				fmt.Fprintf(t, "%s\t-\t-\t-\t-\t-\t-\t-\t-\t-\t-\tno answer: %s\n", v.endpoint, o.noAnswer(v))
				continue
			}
			s, h := v.status, v.status.GetHeader()
			var notes []string
			if s.GetSyncMode() != "always" {
				notes = append(notes, "sync is "+s.GetSyncMode())
			}
			if s.GetFaultInjection() {
				notes = append(notes, "fault injection enabled")
			}
			fmt.Fprintf(t, "%s\t%d\t%s\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%s\n", v.endpoint, h.GetNodeId(), roleName(s.GetRole()), h.GetTerm(),
				h.GetLeaderHint(), s.GetCommitIndex(), h.GetAppliedIndex(), s.GetLastLogIndex(), s.GetSnapshotIndex(), s.GetKeys(), s.GetSessions(), strings.Join(notes, ", "))
		}
		_ = t.Flush() // like Fprintf, which hides the same errors
	})
	if err == nil && !answered {
		err = &exitError{code: exitUnavailable, err: errors.New("no endpoint answered")}
	}
	return err
}

func clusterCommands(o *options) []*cobra.Command {
	members := o.surveyed("members", "List the configured members", cobra.NoArgs, func(ctx context.Context, views []view, w io.Writer, _ []string) error {
		err := error(&exitError{code: exitUnavailable, err: errors.New("no endpoint answered")})
		for _, v := range views {
			if v.err != nil {
				continue
			}
			var r *pb.MembersResponse
			r, err = pb.NewClusterClient(v.conn).Members(ctx, &pb.MembersRequest{})
			if err = nodeError(v, err); err != nil {
				continue
			}
			type member struct {
				Node   uint64 `json:"node"`
				Peer   string `json:"peer_address"`
				Client string `json:"client_address"`
			}
			list := make([]member, len(r.GetMembers()))
			for i, m := range r.GetMembers() {
				list[i] = member{m.GetNodeId(), m.GetPeerAddress(), m.GetClientAddress()}
			}
			return o.print(w, list, func() {
				t := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
				fmt.Fprintln(t, "NODE\tPEER ADDRESS\tCLIENT ADDRESS")
				for _, m := range list {
					fmt.Fprintf(t, "%d\t%s\t%s\n", m.Node, m.Peer, m.Client)
				}
				_ = t.Flush()
			})
		}
		return err
	})

	lead := o.surveyed("leader", "Show the leader", cobra.NoArgs, func(_ context.Context, views []view, w io.Writer, _ []string) error {
		v, err := leader(views)
		if err != nil {
			return err
		}
		h := v.status.GetHeader()
		return o.print(w, struct {
			Node     uint64 `json:"node"`
			Endpoint string `json:"endpoint"`
			Term     uint64 `json:"term"`
		}{h.GetNodeId(), v.endpoint, h.GetTerm()}, func() {
			fmt.Fprintf(w, "node %d at %s, term %d\n", h.GetNodeId(), v.endpoint, h.GetTerm())
		})
	})

	snapshot := o.surveyed("snapshot [NODE]", "Take a snapshot on one node, by default the leader", optionalNode, func(ctx context.Context, views []view, w io.Writer, args []string) error {
		v, err := leader(views)
		if len(args) > 0 {
			id, _ := parseNode(args[0]) // checked by optionalNode
			v, err = node(views, id)
		}
		if err != nil {
			return err
		}
		r, err := pb.NewAdminClient(v.conn).TriggerSnapshot(ctx, &pb.TriggerSnapshotRequest{})
		if err != nil {
			return nodeError(v, err)
		}
		return o.print(w, struct {
			Node  uint64 `json:"node"`
			Index uint64 `json:"snapshot_index"`
			Term  uint64 `json:"snapshot_term"`
		}{r.GetHeader().GetNodeId(), r.GetSnapshotIndex(), r.GetSnapshotTerm()}, func() {
			fmt.Fprintf(w, "node %d has a snapshot at index %d, term %d\n", r.GetHeader().GetNodeId(), r.GetSnapshotIndex(), r.GetSnapshotTerm())
		})
	})
	return []*cobra.Command{
		o.surveyed("status", "Show each node's own view of its state", cobra.NoArgs, o.printStatus), members, lead, snapshot,
	}
}

func parseNode(s string) (uint64, error) {
	id, err := strconv.ParseUint(s, 10, 64)
	if err != nil || id == 0 {
		return 0, fmt.Errorf("%q is not a node ID", s)
	}
	return id, nil
}

func optionalNode(cmd *cobra.Command, args []string) error {
	if err := cobra.MaximumNArgs(1)(cmd, args); err != nil {
		return err
	}
	return nodeIDs(cmd, args)
}

func nodeIDs(_ *cobra.Command, args []string) error {
	for _, a := range args {
		if _, err := parseNode(a); err != nil {
			return err
		}
	}
	return nil
}

func exactNodes(n int) cobra.PositionalArgs { return cobra.MatchAll(cobra.ExactArgs(n), nodeIDs) }

func faultCommand(o *options) *cobra.Command {
	fault := &cobra.Command{
		Use: "fault", Short: "Inject network faults between nodes", Args: cobra.NoArgs,
		Long: `Inject network faults between nodes. The nodes need fault_injection: true.
Client traffic is never affected. Faults are lost when a node restarts.`,
		RunE: func(*cobra.Command, []string) error {
			return errors.New("fault needs a subcommand: isolate, link or clear")
		},
	}
	set := func(ctx context.Context, v view, f *pb.PeerFault) error {
		_, err := pb.NewAdminClient(v.conn).SetFault(ctx, &pb.SetFaultRequest{Fault: f})
		return nodeError(v, err)
	}
	done := func(w io.Writer, format string, args ...any) error {
		text := fmt.Sprintf(format, args...)
		return o.print(w, struct {
			Result string `json:"result"`
		}{text}, func() { fmt.Fprintln(w, text) })
	}

	isolate := o.surveyed("isolate NODE", "Block all peer traffic of a node, in both directions", exactNodes(1), func(ctx context.Context, views []view, w io.Writer, args []string) error {
		id, _ := parseNode(args[0]) // checked by exactNodes
		v, err := node(views, id)
		if err != nil {
			return err
		}
		r, err := pb.NewClusterClient(v.conn).Members(ctx, &pb.MembersRequest{})
		if err != nil {
			return nodeError(v, err)
		}
		// Every message of the node passes its own transport, so setting the
		// faults there covers both directions.
		for _, m := range r.GetMembers() {
			if m.GetNodeId() != id {
				if err := set(ctx, v, &pb.PeerFault{PeerId: m.GetNodeId(), BlockInbound: true, BlockOutbound: true}); err != nil {
					return err
				}
			}
		}
		return done(w, "node %d is isolated from its peers", id)
	})

	var drop float64
	var delay time.Duration
	var link *cobra.Command
	link = o.surveyed("link FROM TO", "Disturb the messages from one node to another", func(cmd *cobra.Command, args []string) error {
		if err := exactNodes(2)(cmd, args); err != nil {
			return err
		}
		switch {
		case args[0] == args[1]:
			return errors.New("FROM and TO are the same node")
		case !(drop >= 0 && drop <= 1):
			return errors.New("--drop must be from 0 to 1")
		case delay < 0 || delay%time.Millisecond != 0 || delay/time.Millisecond > math.MaxUint32:
			return errors.New("--delay must be a whole number of milliseconds")
		}
		return nil
	}, func(ctx context.Context, views []view, w io.Writer, args []string) error {
		id, _ := parseNode(args[0]) // checked by exactNodes
		to, _ := parseNode(args[1])
		v, err := node(views, id)
		if err != nil {
			return err
		}
		f := &pb.PeerFault{PeerId: to, DropProbability: drop, DelayMs: uint32(delay / time.Millisecond)}
		f.BlockOutbound = !link.Flags().Changed("drop") && !link.Flags().Changed("delay")
		if err := set(ctx, v, f); err != nil {
			return err
		}
		if f.BlockOutbound {
			return done(w, "messages from node %d to node %d are blocked", id, to)
		}
		return done(w, "messages from node %d to node %d: drop %g, delay %s", id, to, drop, delay)
	})
	link.Long = `Disturb the messages from FROM to TO, requests and replies alike. The other
direction stays as it is. Without --drop and --delay, every message is blocked.

The fault is set on node FROM. It replaces any earlier fault that FROM has for
TO, including its part of "fault isolate FROM". With --drop 0 and --delay 0 the
link is healthy again.`
	link.Flags().Float64Var(&drop, "drop", 0, "probability of losing a message, from 0 to 1")
	link.Flags().DurationVar(&delay, "delay", 0, "added to every message, such as 20ms")

	clearAll := o.surveyed("clear", "Remove all faults of all nodes", cobra.NoArgs, func(ctx context.Context, views []view, w io.Writer, _ []string) error {
		// Clear what can be reached first, and then report the rest. A node that
		// is down has no faults, but from here it looks like one that is cut off.
		var failed []error
		var short []string
		code := exitUnavailable
		for _, v := range views {
			err := nodeError(v, v.err)
			if err == nil {
				_, err = pb.NewAdminClient(v.conn).ClearFaults(ctx, &pb.ClearFaultsRequest{})
				err = nodeError(v, err)
			}
			if err == nil {
				continue
			}
			failed = append(failed, errors.Unwrap(err))
			short = append(short, err.Error())
			if e := (*exitError)(nil); errors.As(err, &e) && e.code == exitFailure {
				code = exitFailure
			}
		}
		if len(failed) > 0 {
			text := fmt.Sprintf("faults are cleared on %d of %d nodes: ", len(views)-len(failed), len(views))
			return &exitError{code, fmt.Errorf("%s%w", text, errors.Join(failed...)), text + strings.Join(short, ", ")}
		}
		return done(w, "all faults are cleared")
	})
	fault.AddCommand(isolate, link, clearAll)
	return fault
}

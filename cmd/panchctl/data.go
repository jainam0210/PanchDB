package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"unicode/utf8"

	"github.com/spf13/cobra"

	"github.com/jainam0210/PanchDB/pkg/client"
)

// text is a key or value in JSON output. Bytes that are not valid UTF-8 cannot
// be a JSON string, so they become {"base64": "..."}.
type text []byte

func (t text) MarshalJSON() ([]byte, error) {
	if utf8.Valid(t) {
		return json.Marshal(string(t))
	}
	return json.Marshal(map[string][]byte{"base64": t})
}

type origin struct {
	Node         uint64 `json:"node"`
	Term         uint64 `json:"term"`
	AppliedIndex uint64 `json:"applied_index"`
}

func from(i client.Info) origin { return origin{i.NodeID, i.Term, i.AppliedIndex} }

func printJSON(w io.Writer, v any) error {
	e := json.NewEncoder(w)
	e.SetIndent("", "  ")
	e.SetEscapeHTML(false)
	return e.Encode(v)
}

// print writes v as JSON, or calls plain for text output.
func (o *options) print(w io.Writer, v any, plain func()) error {
	if o.output == "json" {
		return printJSON(w, v)
	}
	plain()
	return nil
}

func dataCommands(o *options) []*cobra.Command {
	// leaf makes a command that runs with a client and within the deadline.
	leaf := func(use, short string, args cobra.PositionalArgs, run func(ctx context.Context, c *client.Client, w io.Writer, args []string) error) *cobra.Command {
		return &cobra.Command{Use: use, Short: short, Args: args, RunE: func(cmd *cobra.Command, args []string) error {
			c, err := client.New(client.Options{Endpoints: o.endpoints, Timeout: o.timeout, MaxBatchOps: o.maxOps})
			if err != nil {
				return clientError(err)
			}
			defer c.Close()
			ctx, cancel := context.WithTimeout(context.Background(), o.timeout)
			defer cancel()
			return run(ctx, c, cmd.OutOrStdout(), args)
		}}
	}
	type written struct {
		Existed bool `json:"existed"`
		origin
	}

	put := leaf("put KEY VALUE", "Store a value", cobra.ExactArgs(2), func(ctx context.Context, c *client.Client, w io.Writer, args []string) error {
		r, err := c.Put(ctx, []byte(args[0]), []byte(args[1]))
		if err != nil {
			return clientError(err)
		}
		return o.print(w, written{r.Existed, from(r.Info)}, func() { fmt.Fprintln(w, "OK") })
	})

	get := leaf("get KEY", "Read a value", cobra.ExactArgs(1), func(ctx context.Context, c *client.Client, w io.Writer, args []string) error {
		r, err := c.Get(ctx, []byte(args[0]), consistencies[o.consistency])
		if err != nil {
			return clientError(err)
		}
		out := struct {
			Found bool  `json:"found"`
			Value *text `json:"value,omitempty"`
			Stale bool  `json:"stale"`
			origin
		}{Found: r.Found, Stale: r.Stale, origin: from(r.Info)}
		if r.Found {
			out.Value = (*text)(&r.Value)
		}
		err = o.print(w, out, func() {
			if r.Found {
				fmt.Fprintf(w, "%s\n", r.Value)
			}
		})
		if err == nil && !r.Found {
			err = &exitError{code: exitNoMatch, err: errors.New("key not found")}
		}
		return err
	})

	del := leaf("delete KEY", "Delete a key", cobra.ExactArgs(1), func(ctx context.Context, c *client.Client, w io.Writer, args []string) error {
		r, err := c.Delete(ctx, []byte(args[0]))
		if err != nil {
			return clientError(err)
		}
		return o.print(w, written{r.Existed, from(r.Info)}, func() {
			if r.Existed {
				fmt.Fprintln(w, "OK")
			} else {
				fmt.Fprintln(w, "OK, the key did not exist")
			}
		})
	})

	var absent bool
	cas := leaf("cas KEY EXPECTED NEW | cas --absent KEY NEW", "Replace a value if it equals EXPECTED, or create it if the key is missing",
		func(_ *cobra.Command, args []string) error {
			want := 3
			if absent {
				want = 2
			}
			if len(args) != want {
				return fmt.Errorf("accepts %d arg(s) here, received %d", want, len(args))
			}
			return nil
		},
		func(ctx context.Context, c *client.Client, w io.Writer, args []string) error {
			var r client.SwapResult
			var err error
			if absent {
				r, err = c.PutIfAbsent(ctx, []byte(args[0]), []byte(args[1]))
			} else {
				r, err = c.CompareAndSwap(ctx, []byte(args[0]), []byte(args[1]), []byte(args[2]))
			}
			if err != nil {
				return clientError(err)
			}
			out := struct {
				Swapped bool   `json:"swapped"`
				Current string `json:"current,omitempty"`
				Value   *text  `json:"value,omitempty"`
				origin
			}{Swapped: r.Swapped, origin: from(r.Info)}
			mismatch := ""
			switch r.Current {
			case client.CurrentAbsent:
				out.Current, mismatch = "absent", "the key does not exist"
			case client.CurrentReturned:
				out.Current, out.Value, mismatch = "returned", (*text)(&r.Value), fmt.Sprintf("the current value is %q", r.Value)
			case client.CurrentOmitted:
				out.Current, mismatch = "omitted", "the key has another value, which is too long to show"
			}
			err = o.print(w, out, func() {
				if r.Swapped {
					fmt.Fprintln(w, "OK")
				}
			})
			if err == nil && !r.Swapped {
				err = &exitError{code: exitNoMatch, err: errors.New("not swapped: " + mismatch)}
			}
			return err
		})
	cas.Flags().BoolVar(&absent, "absent", false, "expect that the key does not exist")

	batch := leaf("batch OPERATION...", "Apply several puts and deletes atomically", func(_ *cobra.Command, args []string) error {
		_, err := parseBatch(args)
		return err
	}, func(ctx context.Context, c *client.Client, w io.Writer, args []string) error {
		ops, err := parseBatch(args)
		if err != nil {
			return err
		}
		r, err := c.Batch(ctx, ops)
		if err != nil {
			return clientError(err)
		}
		return o.print(w, struct {
			Existed []bool `json:"existed"`
			origin
		}{r.Existed, from(r.Info)}, func() { fmt.Fprintf(w, "OK, %d operations\n", len(ops)) })
	})
	batch.Long = "Apply several puts and deletes atomically, in order.\nEach operation is \"put KEY VALUE\" or \"delete KEY\"."
	batch.Flags().IntVar(&o.maxOps, "max-ops", 0, "most operations, if limits.batch_ops of the cluster is not the default of 128")
	batch.Example = "  panchctl batch put a 1 put b 2 delete c"

	var limit int
	var after string
	scan := leaf("scan [PREFIX]", "List keys with a prefix", cobra.MaximumNArgs(1), func(ctx context.Context, c *client.Client, w io.Writer, args []string) error {
		q := client.ScanRequest{StartAfter: []byte(after), Limit: limit, Consistency: consistencies[o.consistency]}
		if len(args) > 0 {
			q.Prefix = []byte(args[0])
		}
		r, err := c.Scan(ctx, q)
		if err != nil {
			return clientError(err)
		}
		type pair struct {
			Key   text `json:"key"`
			Value text `json:"value"`
		}
		pairs := make([]pair, len(r.Pairs))
		for i, p := range r.Pairs {
			pairs[i] = pair{p.Key, p.Value}
		}
		return o.print(w, struct {
			Pairs []pair `json:"pairs"`
			More  bool   `json:"more"`
			Stale bool   `json:"stale"`
			origin
		}{pairs, r.More, r.Stale, from(r.Info)}, func() {
			for _, p := range r.Pairs {
				fmt.Fprintf(w, "%s\t%s\n", p.Key, p.Value)
			}
			if r.More {
				fmt.Fprintf(w, "(more keys follow; continue with --start-after %q)\n", r.Pairs[len(r.Pairs)-1].Key)
			}
		})
	})
	scan.Flags().IntVar(&limit, "limit", 0, "most pairs to return, at most 1000 (default 100)")
	scan.Flags().StringVar(&after, "start-after", "", "list only keys after this one")

	return []*cobra.Command{put, get, del, cas, batch, scan}
}

func parseBatch(args []string) ([]client.Op, error) {
	var ops []client.Op
	for i := 0; i < len(args); {
		rest := args[i+1:]
		switch {
		case args[i] == "put" && len(rest) >= 2:
			ops = append(ops, client.Op{Key: []byte(rest[0]), Value: []byte(rest[1])})
			i += 3
		case args[i] == "delete" && len(rest) >= 1:
			ops = append(ops, client.Op{Delete: true, Key: []byte(rest[0])})
			i += 2
		default:
			return nil, fmt.Errorf("argument %d: want \"put KEY VALUE\" or \"delete KEY\"", i+1)
		}
	}
	if len(ops) == 0 {
		return nil, errors.New("batch needs at least one operation")
	}
	return ops, nil
}

package kv

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

func TestLimitsCheck(t *testing.T) {
	l := DefaultLimits()
	b := func(n int) []byte { return bytes.Repeat([]byte("x"), n) }
	ops := func(n, valueBytes int) []Op {
		out := make([]Op, n)
		for i := range out {
			out[i] = Op{Key: b(1), Value: b(valueBytes)}
		}
		return out
	}
	put := func(k, v int) Command { return Command{Type: CmdPut, Session: 1, Sequence: 1, Key: b(k), Value: b(v)} }
	batch := func(o []Op) Command { return Command{Type: CmdBatch, Session: 1, Sequence: 1, Ops: o} }

	for name, tc := range map[string]struct {
		cmd  Command
		want string // empty means accepted
	}{
		"barrier":            {Command{Type: CmdBarrier}, ""},
		"register":           {Command{Type: CmdRegisterSession}, ""},
		"largest put":        {put(1<<10, 1<<20), ""},
		"empty value":        {put(1, 0), ""},
		"empty key":          {put(0, 1), "key is empty"},
		"long key":           {put(1<<10+1, 1), "key has"},
		"long value":         {put(1, 1<<20+1), "value has"},
		"unknown type":       {Command{Type: 99}, "unknown command"},
		"no session":         {Command{Type: CmdDelete, Sequence: 1, Key: b(1)}, "session"},
		"no sequence":        {Command{Type: CmdDelete, Session: 1, Key: b(1)}, "sequence"},
		"long expected":      {Command{Type: CmdCAS, Session: 1, Sequence: 1, Key: b(1), Expected: b(1<<20 + 1)}, "expected value"},
		"largest op count":   {batch(ops(128, 1)), ""},
		"empty batch":        {batch(nil), "batch is empty"},
		"too many ops":       {batch(ops(129, 1)), "129 operations"},
		"largest batch size": {batch(ops(1, 1<<20-1)), ""},
		"batch too big":      {batch(ops(2, 1<<19)), "batch has"},
		"bad key in batch":   {batch([]Op{{Key: b(1)}, {Delete: true}}), "operation 1"},
	} {
		t.Run(name, func(t *testing.T) {
			err := l.Check(tc.cmd)
			if tc.want == "" {
				if err != nil {
					t.Fatalf("rejected: %v", err)
				}
				return
			}
			if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want ErrInvalid containing %q", err, tc.want)
			}
		})
	}
}

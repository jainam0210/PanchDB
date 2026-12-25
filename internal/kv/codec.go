package kv

import (
	"encoding/binary"
	"fmt"
)

// Format bounds are independent of the leader's configurable request limits.
// Each command must fit in a WAL frame with its entry envelope.
const (
	maxCommand = (16 << 20) - 21
	maxOps     = maxCommand / 10 // tag, two lengths and at least one key byte
)

var le = binary.LittleEndian

type codec struct{}

func validCommand(c Command) bool {
	if c.Type == CmdBarrier || c.Type == CmdRegisterSession {
		return c.Session == 0 && c.Sequence == 0 && len(c.Key) == 0 && len(c.Value) == 0 &&
			!c.ExpectAbsent && len(c.Expected) == 0 && len(c.Ops) == 0
	}
	if c.Session == 0 || c.Sequence == 0 {
		return false
	}
	if c.Type != CmdCAS && (c.ExpectAbsent || len(c.Expected) != 0) {
		return false
	}
	if c.Type == CmdBatch {
		if len(c.Key) != 0 || len(c.Value) != 0 || len(c.Ops) == 0 || len(c.Ops) > maxOps {
			return false
		}
		size := 22
		for _, op := range c.Ops {
			if len(op.Key) == 0 || op.Delete && len(op.Value) != 0 {
				return false
			}
			size += 9 + len(op.Key) + len(op.Value)
			if size > maxCommand {
				return false
			}
		}
		return true
	}
	if len(c.Key) == 0 || len(c.Ops) != 0 || len(c.Key)+len(c.Value)+len(c.Expected)+31 > maxCommand {
		return false
	}
	switch c.Type {
	case CmdPut:
		return true
	case CmdDelete:
		return len(c.Value) == 0
	case CmdCAS:
		return !c.ExpectAbsent || len(c.Expected) == 0
	}
	return false
}

func flag(v bool) byte {
	if v {
		return 1
	}
	return 0
}

func blob(b, v []byte) []byte {
	b = le.AppendUint32(b, uint32(len(v)))
	return append(b, v...)
}

func (codec) Encode(c Command) ([]byte, error) {
	if !validCommand(c) {
		return nil, fmt.Errorf("%w: malformed command type %d", ErrInvalid, c.Type)
	}
	if c.Type == CmdBarrier || c.Type == CmdRegisterSession {
		return []byte{1, byte(c.Type)}, nil
	}
	// All at once: a buffer that grows would leave copies of a large value behind.
	// 31 bytes is the most that a command has besides these, in a CAS.
	size := 31 + len(c.Key) + len(c.Value) + len(c.Expected)
	for _, op := range c.Ops {
		size += 9 + len(op.Key) + len(op.Value)
	}
	b := append(make([]byte, 0, size), 1, byte(c.Type))
	b = le.AppendUint64(b, c.Session)
	b = le.AppendUint64(b, c.Sequence)
	if c.Type == CmdBatch {
		b = le.AppendUint32(b, uint32(len(c.Ops)))
		for _, op := range c.Ops {
			b = append(b, flag(op.Delete))
			b = blob(b, op.Key)
			b = blob(b, op.Value)
		}
	} else {
		b = blob(b, c.Key)
		if c.Type != CmdDelete {
			b = blob(b, c.Value)
		}
		if c.Type == CmdCAS {
			b = append(b, flag(c.ExpectAbsent))
			b = blob(b, c.Expected)
		}
	}
	return b, nil
}

type decoder struct {
	b   []byte
	bad bool
}

func (d *decoder) take(n uint32) []byte {
	if n > uint32(len(d.b)) {
		d.bad = true
		return nil
	}
	p := d.b[:n:n]
	d.b = d.b[n:]
	return p
}

func (d *decoder) uint32() uint32 {
	p := d.take(4)
	if p == nil {
		return 0
	}
	return le.Uint32(p)
}

func (d *decoder) blob() []byte { return d.take(d.uint32()) }

func (d *decoder) flag() bool {
	p := d.take(1)
	if p == nil || p[0] > 1 {
		d.bad = true
		return false
	}
	return p[0] == 1
}

func (codec) Decode(b []byte) (Command, error) {
	if len(b) < 2 || len(b) > maxCommand || b[0] != 1 {
		return Command{}, ErrInvalid
	}
	c := Command{Type: CommandType(b[1])}
	if c.Type == CmdBarrier || c.Type == CmdRegisterSession {
		if len(b) != 2 {
			return Command{}, ErrInvalid
		}
		return c, nil
	}
	if len(b) < 18 {
		return Command{}, ErrInvalid
	}
	c.Session = le.Uint64(b[2:])
	c.Sequence = le.Uint64(b[10:])
	d := decoder{b: b[18:]}
	if c.Type == CmdBatch {
		n := d.uint32()
		if n > maxOps || n > uint32(len(d.b)/10) {
			return Command{}, ErrInvalid
		}
		c.Ops = make([]Op, n)
		for i := range c.Ops {
			c.Ops[i] = Op{Delete: d.flag(), Key: d.blob(), Value: d.blob()}
			if d.bad {
				return Command{}, ErrInvalid
			}
		}
	} else {
		c.Key = d.blob()
		if c.Type != CmdDelete {
			c.Value = d.blob()
		}
		if c.Type == CmdCAS {
			c.ExpectAbsent = d.flag()
			c.Expected = d.blob()
		}
	}
	if d.bad || len(d.b) != 0 || !validCommand(c) {
		return Command{}, ErrInvalid
	}
	return c, nil
}

package kv

import (
	"bytes"
	"testing"
)

func TestCASCurrent(t *testing.T) {
	limit := bytes.Repeat([]byte("v"), MaxCASCurrentBytes)
	for name, tc := range map[string]struct {
		value  []byte
		exists bool
		state  CurrentState
		want   []byte
	}{
		"absent":         {nil, false, CurrentAbsent, nil},
		"empty value":    {[]byte{}, true, CurrentReturned, nil},
		"at the limit":   {limit, true, CurrentReturned, limit},
		"over the limit": {append(bytes.Clone(limit), 'v'), true, CurrentOmitted, nil},
	} {
		t.Run(name, func(t *testing.T) {
			state, v := CASCurrent(tc.value, tc.exists)
			if state != tc.state || !bytes.Equal(v, tc.want) {
				t.Fatalf("got state %d with %d bytes, want %d with %d", state, len(v), tc.state, len(tc.want))
			}
		})
	}
}

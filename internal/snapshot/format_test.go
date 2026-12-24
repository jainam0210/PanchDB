package snapshot

import (
	"bytes"
	"io"
	"testing"

	"github.com/jainam0210/PanchDB/internal/wal"
)

func FuzzSnapshot(f *testing.F) {
	p := wal.Position{Index: 2, Term: 1}
	var b bytes.Buffer
	if err := encode(&b, p, bytes.NewReader([]byte("body"))); err != nil {
		f.Fatal(err)
	}
	f.Add(b.Bytes())
	f.Fuzz(func(t *testing.T, data []byte) {
		raw := &rawReader{io.NewSectionReader(bytes.NewReader(data), 0, int64(len(data))), nil}
		body, err := decode(raw, p)
		if err != nil {
			return
		}
		v, err := io.ReadAll(body)
		if err != nil {
			return
		}
		var out bytes.Buffer
		if err := encode(&out, p, bytes.NewReader(v)); err != nil || !bytes.Equal(data, out.Bytes()) {
			t.Fatal("snapshot round trip")
		}
	})
}

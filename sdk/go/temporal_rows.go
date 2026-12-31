package velagraph

import (
	"bytes"
	"io"
	"sync"
)

// Reuse the HTTP download buffer only. The strict JSON decoder copies its
// input, and the caller owns all decoded rows and cells.
var temporalBodies = sync.Pool{New: func() any { return new(bytes.Buffer) }}

func readTemporalBody(r io.Reader) (*bytes.Buffer, error) {
	buf := temporalBodies.Get().(*bytes.Buffer)
	buf.Reset()
	// Read one byte beyond the wire limit so the caller can reject overflow
	// before decoding. Ignore Content-Length, including on chunked responses.
	if _, err := buf.ReadFrom(io.LimitReader(r, temporalResponseLimit+1)); err != nil {
		releaseTemporalBody(buf)
		return nil, err
	}
	return buf, nil
}

func releaseTemporalBody(buf *bytes.Buffer) {
	// A rare wide projection must not leave a multi-MiB buffer in the pool.
	if buf.Cap() <= 64<<10 {
		temporalBodies.Put(buf)
	}
}

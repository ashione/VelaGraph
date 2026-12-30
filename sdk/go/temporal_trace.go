package velagraph

import (
	"context"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"strings"
	"sync"
	"time"
)

// WithTemporalTrace enables per-call HTTP diagnostics for Read and
// CommitWithTiming. Supply a different nonzero ID for each traced call.
// Zero disables tracing, including a trace inherited from a parent context.
func WithTemporalTrace(ctx context.Context, id uint64) context.Context {
	return context.WithValue(ctx, temporalTraceKey{}, id)
}

type temporalTraceKey struct{}

// TemporalCommitTrace reports the six server commit phases in wire order.
// CPU intervals are either all available or all -1. WALSyncNS can be -1
// independently. WALSyncNS and IndexLockNS are nested intervals.
type TemporalCommitTrace struct {
	WallNS, CPUNS          [6]int64
	WALSyncNS, IndexLockNS int64
	// Optional paired RocksDB counters in wire order. Positions 15 and 16
	// (zero based) are bytes. The remaining counters are nanoseconds.
	Rocks *[18]int64 `json:",omitempty"`
}

// TemporalHTTPTrace reports timing intervals in nanoseconds. With tracing
// enabled, an unavailable interval is -1. ID is zero unless the service echoed
// the requested ID. Local intervals are available even on an older server.
type TemporalHTTPTrace struct {
	ID     uint64
	Reused bool
	// Consecutive intervals from Do through connection acquisition,
	// request write, first response byte and completion of the body read.
	GetConnNS, WriteNS, FirstByteNS, DownloadNS int64
	RustParseNS, RustSerializeNS, RustResumeNS  int64
	// RustCPUNS is thread CPU time within the server read or commit.
	// Commit is nil if a complete, matching stage record was not supplied.
	RustCPUNS int64
	Commit    *TemporalCommitTrace
	// Epoch timestamps are approximate loopback alignment anchors only.
	// RustHandlerNS spans request parts extraction through response readiness.
	HTTPStartUnixNS, RustStartUnixNS, RustHandlerNS int64
	// The server can only report a completed send on a later response.
	// Match these fields to PreviousID, never to the current ID.
	PreviousID        uint64
	ToWriteNS, SendNS int64
}

// httptrace hooks can overlap or arrive after Do returns. Each call has
// its own recorder. Hooks never retain or write into the returned value.
type temporalTrace struct {
	id                 uint64
	mu                 sync.Mutex
	conn, wrote, first time.Time
	reused, ambiguous  bool
}

func (t *temporalTrace) attach(ctx context.Context) context.Context {
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			now := time.Now()
			t.mu.Lock()
			t.ambiguous = t.ambiguous || !t.conn.IsZero()
			t.conn, t.reused = now, info.Reused
			t.mu.Unlock()
		},
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			now := time.Now()
			t.mu.Lock()
			t.ambiguous = t.ambiguous || !t.wrote.IsZero() || info.Err != nil
			t.wrote = now
			t.mu.Unlock()
		},
		GotFirstResponseByte: func() {
			now := time.Now()
			t.mu.Lock()
			t.ambiguous = t.ambiguous || !t.first.IsZero()
			t.first = now
			t.mu.Unlock()
		},
	})
}

func (t *temporalTrace) snapshot(start, end time.Time, header http.Header) TemporalHTTPTrace {
	out := TemporalHTTPTrace{
		HTTPStartUnixNS: start.UnixNano(), RustStartUnixNS: -1, RustHandlerNS: -1,
		GetConnNS: -1, WriteNS: -1, FirstByteNS: -1, DownloadNS: -1,
		RustParseNS: -1, RustSerializeNS: -1, RustResumeNS: -1,
		RustCPUNS: -1, ToWriteNS: -1, SendNS: -1,
	}
	t.mu.Lock()
	conn, wrote, first, reused, ambiguous := t.conn, t.wrote, t.first, t.reused, t.ambiguous
	t.mu.Unlock()

	// Never combine different attempts or count overlapping intervals.
	within := func(v time.Time) bool { return !v.IsZero() && !v.Before(start) && !v.After(end) }
	if !ambiguous {
		if within(conn) {
			out.GetConnNS, out.Reused = conn.Sub(start).Nanoseconds(), reused
		}
		if within(first) && (!within(conn) || !first.Before(conn)) {
			out.DownloadNS = end.Sub(first).Nanoseconds()
		}
		if within(wrote) && (!within(first) || !wrote.After(first)) && (!within(conn) || !wrote.Before(conn)) {
			if within(conn) {
				out.WriteNS = wrote.Sub(conn).Nanoseconds()
			}
			if within(first) {
				out.FirstByteNS = first.Sub(wrote).Nanoseconds()
			}
		}
	}
	var ns [3]int64
	if id := traceHeader(header, "X-Velagraph-Stages-Ns", ns[:]); id != 0 && id == t.id {
		out.ID = id
		out.RustParseNS, out.RustSerializeNS, out.RustResumeNS = ns[0], ns[1], ns[2]
		if cpu := traceHeader(header, "X-Velagraph-Cpu-Ns", ns[:1]); cpu == id {
			out.RustCPUNS = ns[0]
		}
		out.Commit = commitTrace(header, id)
		if handler := traceHeader(header, "X-Velagraph-Handler-Ns", ns[:2]); handler == id && ns[0] > 0 {
			out.RustStartUnixNS, out.RustHandlerNS = ns[0], ns[1]
		}
		if prev := traceHeader(header, "X-Velagraph-Previous-Ns", ns[:2]); prev != 0 && prev != id {
			out.PreviousID, out.ToWriteNS, out.SendNS = prev, ns[0], ns[1]
		}
	}
	return out
}

func commitTrace(header http.Header, id uint64) *TemporalCommitTrace {
	var ns [14]int64
	if id == 0 || parseTraceHeader(header, "X-Velagraph-Commit-Stages-Ns", ns[:], true) != id || ns[13] < 0 {
		return nil
	}
	for i := range 6 {
		if ns[i] < 0 || (ns[i+6] < 0) != (ns[6] < 0) {
			return nil
		}
	}
	c := &TemporalCommitTrace{
		WallNS: [6]int64(ns[:6]), CPUNS: [6]int64(ns[6:12]),
		WALSyncNS: ns[12], IndexLockNS: ns[13],
	}
	var counters [18]int64
	if traceHeader(header, "X-Velagraph-Rocks-Ns", counters[:]) == id {
		c.Rocks = &counters
	}
	return c
}

// Accept a single decimal ID and exactly the expected decimal durations.
// Invalid telemetry never changes the result of a successful operation.
func traceHeader(header http.Header, name string, ns []int64) uint64 {
	return parseTraceHeader(header, name, ns, false)
}

func parseTraceHeader(header http.Header, name string, ns []int64, allowUnavailable bool) uint64 {
	values := header.Values(name)
	if len(values) != 1 {
		return 0
	}
	field, rest, ok := strings.Cut(values[0], ",")
	id, err := strconv.ParseUint(field, 10, 64)
	if !ok || err != nil || id == 0 {
		return 0
	}
	for i := range ns {
		field, rest, ok = strings.Cut(rest, ",")
		if ok != (i+1 < len(ns)) {
			return 0
		}
		if allowUnavailable && field == "-1" {
			ns[i] = -1
			continue
		}
		n, err := strconv.ParseUint(field, 10, 63)
		if err != nil {
			return 0
		}
		ns[i] = int64(n)
	}
	return id
}

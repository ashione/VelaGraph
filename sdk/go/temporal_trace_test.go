package velagraph

import (
	"context"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ashione/VelaGraph/sdk/go/native"
)

func TestTemporalTraceOptIn(t *testing.T) {
	var calls, hooks atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		io.Copy(io.Discard, r.Body)
		id := r.Header.Get("X-Velagraph-Trace-Id")
		if r.Method != http.MethodPost || id == "0" {
			t.Errorf("unexpected request %s, trace %q", r.Method, id)
		}
		w.Header().Set("X-Velagraph-Stages-Ns", id+",1,0,3")
		w.Header().Set("X-Velagraph-Handler-Ns", id+",49,27")
		w.Header().Set("X-Velagraph-Cpu-Ns", id+",0")
		w.Header().Set("X-Velagraph-Previous-Ns", "18446744073709551615,4,5")
		if r.URL.Path == "/v1/temporal/commit" {
			w.Header().Set("X-Velagraph-Cpu-Ns", id+",21")
			w.Header().Set("X-Velagraph-Commit-Stages-Ns", id+",11,12,13,14,15,16,1,2,3,4,5,6,10,8")
			if id != "18446744073709551615" {
				t.Errorf("unexpected commit trace %q", id)
			}
			io.WriteString(w, `{"version":1}`)
			return
		}
		io.WriteString(w, `{"request_id":1,"version":1,"valid_time":0,"rust_ns":1,"rows":[]}`)
	}))
	defer server.Close()
	client, err := NewTemporalClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	ctx := httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { hooks.Add(1) },
	})
	traced := WithTemporalTrace(ctx, math.MaxUint64)
	version, timing, err := client.CommitWithTiming(traced, native.WriteBatch{})
	trace := timing.Trace
	if err != nil || version != 1 || trace.ID != math.MaxUint64 || trace.RustParseNS != 1 ||
		trace.RustSerializeNS != 0 || trace.RustResumeNS != 3 || trace.GetConnNS < 0 || trace.DownloadNS < 0 ||
		trace.HTTPStartUnixNS <= 0 || trace.RustStartUnixNS != 49 || trace.RustHandlerNS != 27 ||
		trace.PreviousID != 0 || trace.SendNS != -1 || trace.ToWriteNS != -1 {
		t.Fatalf("commit: %+v, %v", timing, err)
	}
	want := TemporalCommitTrace{WallNS: [6]int64{11, 12, 13, 14, 15, 16}, CPUNS: [6]int64{1, 2, 3, 4, 5, 6}, WALSyncNS: 10, IndexLockNS: 8}
	if trace.RustCPUNS != 21 || trace.Commit == nil || *trace.Commit != want {
		t.Fatalf("commit CPU and phase times: %+v, %+v", trace, trace.Commit)
	}
	if trace.WriteNS >= 0 && trace.FirstByteNS >= 0 &&
		trace.GetConnNS+trace.WriteNS+trace.FirstByteNS+trace.DownloadNS != timing.RoundTrip.Nanoseconds() {
		t.Fatalf("trace does not partition round trip: %+v", timing)
	}
	q := TemporalRead{RequestID: 1}
	for _, plain := range []context.Context{ctx, WithTemporalTrace(traced, 0)} {
		got, err := client.Read(plain, q)
		if err != nil || got.Timing.Trace != (TemporalHTTPTrace{}) {
			t.Fatalf("disabled trace: %+v, %v", got, err)
		}
	}
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := uint64(i + 10)
			got, err := client.Read(WithTemporalTrace(ctx, id), q)
			tr := got.Timing.Trace
			if err != nil || tr.ID != id || tr.RustCPUNS != 0 || tr.Commit != nil || tr.PreviousID != math.MaxUint64 || tr.ToWriteNS != 4 || tr.SendNS != 5 {
				t.Errorf("read %d: %+v, %v", id, got, err)
			}
		}()
	}
	wg.Wait()
	if calls.Load() != 15 || hooks.Load() != 15 {
		t.Fatalf("got %d POSTs and %d caller hooks", calls.Load(), hooks.Load())
	}
}

func TestTemporalTraceInvalidServerTiming(t *testing.T) {
	tr := &temporalTrace{id: 7}
	h := make(http.Header)
	for _, bad := range [][]string{
		nil, {"7,1,2,3", "7,1,2,3"}, {"8,1,2,3"}, {"0,1,2,3"}, {"7,1,2"}, {"7,1,2,3,"},
		{"7,1,-2,3"}, {"7,1, 2,3"}, {"7,1,,3"}, {"7,1,2,9223372036854775808"}, {"18446744073709551616,1,2,3"},
	} {
		h["X-Velagraph-Stages-Ns"] = bad
		h.Set("X-Velagraph-Previous-Ns", "6,1,2")
		h.Set("X-Velagraph-Cpu-Ns", "7,20")
		h.Set("X-Velagraph-Commit-Stages-Ns", "7,11,12,13,14,15,16,1,2,3,4,5,6,10,8")
		got := tr.snapshot(time.Time{}, time.Time{}, h)
		if got.ID != 0 || got.RustParseNS != -1 || got.RustSerializeNS != -1 || got.RustResumeNS != -1 ||
			got.RustCPUNS != -1 || got.Commit != nil || got.PreviousID != 0 || got.ToWriteNS != -1 || got.SendNS != -1 {
			t.Fatalf("accepted %q: %+v", bad, got)
		}
	}
	h.Set("X-Velagraph-Stages-Ns", "7,1,9223372036854775807,3")
	for _, bad := range []string{"", "7,1,2", "0,1,2", "6,2", "6,1,2,3", "6,0,-1"} {
		h.Set("X-Velagraph-Previous-Ns", bad)
		got := tr.snapshot(time.Time{}, time.Time{}, h)
		if got.ID != 7 || got.RustSerializeNS != math.MaxInt64 || got.PreviousID != 0 || got.ToWriteNS != -1 || got.SendNS != -1 {
			t.Fatalf("accepted previous %q: %+v", bad, got)
		}
	}
}

func TestTemporalTraceLateOrReversedHooks(t *testing.T) {
	start := time.Now()
	end := start.Add(10)
	rec := &temporalTrace{conn: start.Add(1), wrote: start.Add(3), first: start.Add(6), reused: true}
	got := rec.snapshot(start, end, nil)
	if !got.Reused || got.GetConnNS != 1 || got.WriteNS != 2 || got.FirstByteNS != 3 || got.DownloadNS != 4 {
		t.Fatalf("bad partition: %+v", got)
	}
	for _, wrote := range []time.Time{{}, start, end, end.Add(1)} {
		rec.wrote = wrote
		got := rec.snapshot(start, end, nil)
		if got.WriteNS != -1 || got.FirstByteNS != -1 || got.DownloadNS != 4 {
			t.Fatalf("overlap or missing hook: %+v", got)
		}
	}

	// Callbacks may still run after the snapshot. A duplicate callback
	// makes local intervals ambiguous and must not change earlier copies.
	hooks := httptrace.ContextClientTrace(rec.attach(context.Background()))
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			hooks.WroteRequest(httptrace.WroteRequestInfo{})
			hooks.GotConn(httptrace.GotConnInfo{})
			hooks.GotFirstResponseByte()
		}()
		rec.snapshot(start, end, nil)
	}
	wg.Wait()
	late := rec.snapshot(start, time.Now(), nil)
	if late.GetConnNS != -1 || late.WriteNS != -1 || late.FirstByteNS != -1 || late.DownloadNS != -1 || got.WriteNS != 2 {
		t.Fatalf("duplicate hooks: %+v", late)
	}
}

func TestTemporalTraceOptionalCPUAndCommitStages(t *testing.T) {
	const cpu = "X-Velagraph-Cpu-Ns"
	const stages = "X-Velagraph-Commit-Stages-Ns"
	const unavailable = "7,1,2,3,4,5,6,-1,-1,-1,-1,-1,-1,-1,0"
	h := make(http.Header)
	h.Set("X-Velagraph-Stages-Ns", "7,1,2,3")
	h.Set(stages, unavailable)
	rec := &temporalTrace{id: 7}
	snapshot := func() TemporalHTTPTrace { return rec.snapshot(time.Time{}, time.Time{}, h) }
	want := TemporalCommitTrace{WallNS: [6]int64{1, 2, 3, 4, 5, 6}, CPUNS: [6]int64{-1, -1, -1, -1, -1, -1}, WALSyncNS: -1}
	for _, bad := range [][]string{
		nil, {"8,1"}, {"7,-1"}, {"7,1,2"}, {"7,1", "7,1"}, {"7,9223372036854775808"},
	} {
		h[cpu] = bad
		got := snapshot()
		if got.RustCPUNS != -1 || got.Commit == nil || *got.Commit != want {
			t.Fatalf("CPU header %q: %+v %+v", bad, got, got.Commit)
		}
	}
	h.Set(cpu, "7,9223372036854775807")
	for _, bad := range [][]string{
		nil, {unavailable, unavailable}, {"8,1,2,3,4,5,6,1,2,3,4,5,6,7,8"},
		{"7,1,2,3,4,5,6,1,2,3,4,5,6,7"}, {unavailable + ",0"},
		{"7,-1,2,3,4,5,6,1,2,3,4,5,6,7,8"}, {"7,1,2,3,4,5,6,1,2,3,4,5,-1,7,8"},
		{"7,1,2,3,4,5,6,-1,-1,-1,-1,-1,0,7,8"}, {"7,1,2,3,4,5,6,1,2,3,4,5,6,-2,8"},
		{"7,1,2,3,4,5,6,1,2,3,4,5,6,7,-1"}, {"7,1,2,3,4,5,6,1,2,3,4,5,6,7,9223372036854775808"},
	} {
		h[stages] = bad
		got := snapshot()
		if got.ID != 7 || got.RustCPUNS != math.MaxInt64 || got.Commit != nil {
			t.Fatalf("commit header %q: %+v %+v", bad, got, got.Commit)
		}
	}
}

func TestTemporalTraceBadStagesPreserveAcknowledgement(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("X-Velagraph-Stages-Ns", "7,1,2,3")
		w.Header().Set("X-Velagraph-Cpu-Ns", "8,300")
		w.Header().Set("X-Velagraph-Commit-Stages-Ns", "7,1,2,3,4,5,6,1,2,3,4,-1,6,7,8")
		io.WriteString(w, `{"version":1}`)
	}))
	defer server.Close()
	client, err := NewTemporalClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	v, timing, err := client.CommitWithTiming(WithTemporalTrace(context.Background(), 7), native.WriteBatch{})
	if err != nil || v != 1 || calls.Load() != 1 || timing.Trace.ID != 7 || timing.Trace.Commit != nil || timing.Trace.RustCPUNS != -1 {
		t.Fatalf("commit: version %d, calls %d, timing %+v, error %v", v, calls.Load(), timing, err)
	}
}

func TestTemporalRocksTraceRequiresMatchingCommit(t *testing.T) {
	const rocks = "X-Velagraph-Rocks-Ns"
	const values = ",0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,9223372036854775807"
	const stages = "X-Velagraph-Commit-Stages-Ns"
	const phases = ",11,12,13,14,15,16,1,2,3,4,5,6,10,8"
	h := make(http.Header)
	rec := &temporalTrace{id: 7}
	snapshot := func() TemporalHTTPTrace { return rec.snapshot(time.Time{}, time.Time{}, h) }
	h.Set(rocks, "7"+values)
	h.Set(stages, "7"+phases)
	if snapshot().Commit != nil {
		t.Fatal("accepted RocksDB counters without primary token")
	}
	h.Set("X-Velagraph-Stages-Ns", "7,1,2,3")
	h.Set(stages, "8"+phases)
	if snapshot().Commit != nil {
		t.Fatal("accepted RocksDB counters for a different commit")
	}
	h.Set(stages, "7"+phases)
	got := snapshot()
	want := [18]int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, math.MaxInt64}
	if got.Commit == nil || got.Commit.Rocks == nil || *got.Commit.Rocks != want {
		t.Fatalf("lost raw RocksDB counters: %+v", got.Commit)
	}
	for _, bad := range [][]string{
		nil, {"7" + values, "7" + values}, {"8" + values}, {"0" + values}, {"7" + values + ",0"},
		{"7" + values + "0"}, {"7,0,1,2"}, {"7,-1" + values[2:]}, {"7, 1" + values[2:]}, {"7," + values[2:]},
	} {
		h[rocks] = bad
		got := snapshot()
		if got.ID != 7 || got.Commit == nil || got.Commit.WALSyncNS != 10 || got.Commit.Rocks != nil {
			t.Fatalf("bad RocksDB header %q changed timing or paired incorrectly: %+v", bad, got.Commit)
		}
	}
}

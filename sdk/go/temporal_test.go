package velagraph_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	vg "github.com/ashione/VelaGraph/sdk/go"
	"github.com/ashione/VelaGraph/sdk/go/native"
)

func temporalServer(t *testing.T, handler http.HandlerFunc) *vg.TemporalClient {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := vg.NewTemporalClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.CloseIdleConnections)
	return client
}

func TestTemporalSingleReadAndCommit(t *testing.T) {
	var calls atomic.Int32
	c := temporalServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != "POST" || r.Header.Get("Content-Type") != "application/json" {
			t.Error("expected JSON POST")
		}
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		switch r.URL.Path {
		case "/v1/temporal/commit":
			if string(data) != `{"expected_version":0,"mutations":[{"op":"delete_edge","id":0,"valid":{"from":-1,"to":null}}]}` {
				t.Errorf("commit wire format: %s", data)
			}
			io.WriteString(w, `{"version":1}`)
		case "/v1/temporal/read":
			var query vg.TemporalRead
			if err := json.Unmarshal(data, &query); err != nil || query.Filter == nil ||
				query.Filter.Key != "x" || query.Filter.Value != native.Null() ||
				query.EdgeLabel == nil || *query.EdgeLabel != "link" || query.ValidTime != -1 {
				t.Errorf("read wire format: %s", data)
			}
			io.WriteString(w, `{"request_id":42,"version":1,"valid_time":-1,"rust_ns":123,
                "rows":[{"start_index":0,"depth":1,"id":18446744073709551615,
                "values":[null,"Null",{"Integer":9223372036854775807}]}]}`)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	})
	m := native.DeleteEdge(0)
	m.Valid = &native.Interval{From: -1}
	v, err := c.Commit(context.Background(), native.WriteBatch{Mutations: []native.Mutation{m}})
	if err != nil || v != 1 || calls.Load() != 1 {
		t.Fatalf("commit: version %d, calls %d, error %v", v, calls.Load(), err)
	}
	label := "link"
	result, err := c.Read(context.Background(), vg.TemporalRead{
		RequestID: 42, Version: &v, ValidTime: -1, Starts: []uint64{7}, Direction: "out", EdgeLabel: &label,
		MinHops: 1, MaxHops: 1, Keys: []string{"missing", "x", "n"}, Filter: &vg.TemporalFilter{Key: "x", Value: native.Null()},
	})
	if err != nil || result.RustNS != 123 || result.RequestID != 42 || result.ValidTime != -1 ||
		result.Version != v || len(result.Rows) != 1 || calls.Load() != 2 {
		t.Fatalf("read: %+v, calls %d, error %v", result, calls.Load(), err)
	}
	row := result.Rows[0]
	if row.ID != ^uint64(0) || row.Depth != 1 || row.StartIndex != 0 || len(row.Values) != 3 ||
		row.Values[0] != nil || row.Values[1] == nil || *row.Values[1] != native.Null() ||
		row.Values[2] == nil || *row.Values[2] != native.Integer(1<<63-1) {
		t.Fatalf("lossy row %+v", row)
	}
}

func TestTemporalConcurrentReads(t *testing.T) {
	var calls atomic.Int32
	c := temporalServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var query vg.TemporalRead
		if err := json.NewDecoder(r.Body).Decode(&query); err != nil || query.Keys == nil || query.Version != nil {
			t.Error("nil keys must encode as [] and latest must remain unpinned")
		}
		fmt.Fprintf(w, `{"request_id":%d,"version":0,"valid_time":0,"rust_ns":0,"rows":[]}`, query.RequestID)
	})
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			q := vg.TemporalRead{RequestID: uint64(i), Starts: []uint64{0}, Direction: "out"}
			result, err := c.Read(context.Background(), q)
			if err != nil || result.RequestID != q.RequestID || result.Rows == nil || len(result.Rows) != 0 {
				t.Errorf("read %d: %+v, %v", i, result, err)
			}
		}()
	}
	wg.Wait()
	if calls.Load() != 12 {
		t.Fatalf("got %d POSTs", calls.Load())
	}
}

func TestTemporalRejectsMalformedReplies(t *testing.T) {
	const valid = `{"request_id":0,"version":0,"valid_time":0,"rust_ns":0,"rows":[{"start_index":0,"depth":0,"id":0,"values":[]}]}`
	v := uint64(0)
	q := vg.TemporalRead{Version: &v, Starts: []uint64{0}, Direction: "out"}
	for _, change := range [][2]string{
		{`"request_id":0`, `"request_id":2`}, {`"version":0`, `"version":1`},
		{`"valid_time":0`, `"valid_time":1`}, {`"rust_ns":0`, `"rust_ns":-1`},
		{`"request_id":0,`, ""}, {`"version":0,`, ""}, {`"valid_time":0,`, ""}, {`"rust_ns":0,`, ""},
		{`"start_index":0,`, ""}, {`"depth":0,`, ""}, {`"id":0,`, ""}, {`,"values":[]`, ""},
		{`"values":[]`, `"values":null`}, {`"values":[]`, `"values":[null]`},
		{`"start_index":0`, `"start_index":1`}, {`"depth":0`, `"depth":1`},
		{valid, valid + "{}"}, {valid, valid[:len(valid)-1]}, {valid, `{"request_id":0,"version":0,"valid_time":0,"rust_ns":0}`},
	} {
		body := strings.Replace(valid, change[0], change[1], 1)
		c := temporalServer(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, body) })
		if _, err := c.Read(context.Background(), q); err == nil {
			t.Errorf("accepted malformed response %q", body)
		}
	}
	for _, body := range []string{`{}`, `{"version":null}`, `{"version":0}`, `{"version":2}`} {
		c := temporalServer(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, body) })
		if _, err := c.Commit(context.Background(), native.WriteBatch{}); err == nil {
			t.Errorf("accepted invalid commit acknowledgement %q", body)
		}
	}
}

func TestTemporalEndpointLimitsAndNoRetry(t *testing.T) {
	for _, endpoint := range []string{"http://localhost:9999", "https://127.0.0.1:9999", "http://127.0.0.1:0",
		"http://127.0.0.1:65536", "http://127.0.0.1:80/path", "http://127.0.0.1:80@localhost:80"} {
		if _, err := vg.NewTemporalClient(endpoint); err == nil {
			t.Errorf("accepted endpoint %q", endpoint)
		}
	}
	var calls atomic.Int32
	c := temporalServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			http.Redirect(w, r, "/redirected", http.StatusFound)
		case 2:
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			io.WriteString(w, `{"version":1}`)
			io.WriteString(w, strings.Repeat(" ", 8<<20))
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Read(ctx, vg.TemporalRead{}); !errors.Is(err, context.Canceled) {
		t.Errorf("unexpected cancellation result: %v", err)
	}
	if _, err := c.Commit(context.Background(), native.WriteBatch{Metadata: native.Bytes{1}}); err == nil {
		t.Error("accepted metadata")
	}
	if _, err := c.Read(context.Background(), vg.TemporalRead{Keys: []string{strings.Repeat("x", 2<<20)}}); err == nil || calls.Load() != 0 {
		t.Fatal("invalid request reached server")
	}
	for i := 1; i <= 3; i++ {
		if _, err := c.Commit(context.Background(), native.WriteBatch{}); err == nil || calls.Load() != int32(i) {
			t.Fatalf("unexpected redirect, retry or successful commit at %d, calls %d, error %v", i, calls.Load(), err)
		}
	}
}

func TestTemporalServerTimeoutIsCountable(t *testing.T) {
	c := temporalServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusGatewayTimeout)
	})
	if _, err := c.Read(context.Background(), vg.TemporalRead{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected an execution timeout, got %v", err)
	}
}

func TestReadTimingIsLocalAndContainedInCall(t *testing.T) {
	c := temporalServer(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"request_id":0,"version":0,"valid_time":0,"rust_ns":1,"rows":[]}`)
	})
	start := time.Now()
	result, err := c.Read(context.Background(), vg.TemporalRead{Starts: []uint64{1}, Direction: "out"})
	elapsed := time.Since(start)
	times := result.Timing
	if err != nil || times.Encode < 0 || times.Decode < 0 || times.RoundTrip <= 0 || times.Encode+times.Decode+times.RoundTrip > elapsed {
		t.Fatalf("bad local timing %+v for %v: %v", times, elapsed, err)
	}
	b, err := json.Marshal(result)
	if err != nil || strings.Contains(string(b), "Timing") {
		t.Fatalf("local times on the wire: %s %v", b, err)
	}
}

func TestTimedCommitSinglePostAndOptionalServerIntervals(t *testing.T) {
	for _, tc := range []struct {
		header []string
		want   time.Duration
	}{
		{nil, -1}, {[]string{"0"}, 0}, {[]string{"1234"}, 1234},
		{[]string{"-1"}, -1}, {[]string{"1", "2"}, -1}, {[]string{"9223372036854775808"}, -1},
	} {
		var calls atomic.Int32
		c := temporalServer(t, func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if r.URL.Path != "/v1/temporal/commit" || r.Method != "POST" {
				t.Errorf("bad request: %v", r)
			}
			for _, v := range tc.header {
				w.Header().Add("X-Velagraph-Commit-Ns", v)
			}
			w.Header().Set("X-Velagraph-Dispatch-Ns", "17")
			io.WriteString(w, `{"version":7}`)
		})
		version, timing, err := c.CommitWithTiming(context.Background(), native.WriteBatch{ExpectedVersion: 6})
		if err != nil || calls.Load() != 1 || version != 7 || timing.RustCommit != tc.want || timing.Dispatch != 17 || timing.RoundTrip <= 0 {
			t.Fatalf("headers %v: %d %+v %v", tc.header, version, timing, err)
		}
	}
}

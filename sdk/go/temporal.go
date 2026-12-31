package velagraph

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ashione/VelaGraph/sdk/go/native"
)

const (
	temporalRequestLimit  = 2 << 20
	temporalResponseLimit = 8 << 20
)

// TemporalClient talks to one local temporal store over HTTP. It is safe for
// concurrent use and shares no routing or consistency state with managed Client.
// Request strings must be valid UTF-8. The encoded body is limited to 2 MiB.
type TemporalClient struct {
	endpoint string
	client   *http.Client
}

// NewTemporalClient accepts only http://127.0.0.1:port. Connections are pooled,
// with no proxies, redirects or request retries. Supply a deadline on each context.
func NewTemporalClient(endpoint string) (*TemporalClient, error) {
	port, ok := strings.CutPrefix(endpoint, "http://127.0.0.1:")
	n, err := strconv.ParseUint(port, 10, 16)
	if !ok || err != nil || n == 0 || strconv.FormatUint(n, 10) != port {
		return nil, errors.New("expected a temporal endpoint of the form http://127.0.0.1:port")
	}
	return &TemporalClient{endpoint: endpoint, client: &http.Client{
		Transport: &http.Transport{
			DisableCompression:     true,
			MaxIdleConnsPerHost:    64,
			IdleConnTimeout:        30 * time.Second,
			MaxResponseHeaderBytes: 16 << 10,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// CloseIdleConnections releases idle connections without interrupting active calls.
func (c *TemporalClient) CloseIdleConnections() {
	c.client.CloseIdleConnections()
}

// TemporalFilter compares one endpoint property by strict type and value.
// native.Null() matches an explicit null, never a missing key.
type TemporalFilter struct {
	Key   string       `json:"key"`
	Value native.Value `json:"value"`
}

// TemporalRead selects one local graph version and valid time in microseconds.
// Depths are inclusive. Filtering applies to emitted vertices, not traversal.
type TemporalRead struct {
	RequestID uint64          `json:"request_id"`
	Version   *uint64         `json:"version"` // nil selects the latest version once
	ValidTime int64           `json:"valid_time"`
	Starts    []uint64        `json:"starts"`
	Direction string          `json:"direction"` // out, in or both
	EdgeLabel *string         `json:"edge_label"`
	MinHops   uint8           `json:"min_hops"`
	MaxHops   uint8           `json:"max_hops"`
	Keys      []string        `json:"keys"`
	Filter    *TemporalFilter `json:"filter"`
}

// TemporalCallTiming splits SDK wall time. RoundTrip includes dispatch to
// the Rust blocking worker, execution, transport and body download. Decode
// includes response decoding and, for reads, row validation and assembly.
type TemporalCallTiming struct {
	Encode, RoundTrip, Decode time.Duration
	// Server intervals nested in RoundTrip. Negative means unavailable.
	Dispatch, RustCommit time.Duration
	// Trace is zero unless WithTemporalTrace requested additional diagnostics.
	Trace TemporalHTTPTrace
}

// TemporalReadTiming is the timing returned with a successful read.
type TemporalReadTiming = TemporalCallTiming

// TemporalResult carries the execution time of this exact read in nanoseconds.
type TemporalResult struct {
	RequestID uint64             `json:"request_id"`
	Version   uint64             `json:"version"`
	ValidTime int64              `json:"valid_time"`
	RustNS    int64              `json:"rust_ns"`
	Rows      []TemporalNeighbor `json:"rows"`
	Timing    TemporalReadTiming `json:"-"`
}

// TemporalNeighbor preserves one walk occurrence. Values follow the requested
// key order. A nil cell means missing; a non-nil Null is a stored value.
type TemporalNeighbor struct {
	StartIndex int             `json:"start_index"`
	Depth      uint8           `json:"depth"`
	ID         uint64          `json:"id"`
	Values     []*native.Value `json:"values"`
}

// Commit submits one expected-version batch. Each mutation requires Valid.
// After a transport error the write outcome may be unknown. Never blindly retry.
func (c *TemporalClient) Commit(ctx context.Context, batch native.WriteBatch) (uint64, error) {
	return c.commit(ctx, batch, nil)
}

// CommitWithTiming performs exactly one Commit and reports its timing.
// The caller must handle an uncertain outcome just as with Commit.
func (c *TemporalClient) CommitWithTiming(ctx context.Context, batch native.WriteBatch) (uint64, TemporalCallTiming, error) {
	var timing TemporalCallTiming
	version, err := c.commit(ctx, batch, &timing)
	if err != nil {
		return 0, TemporalCallTiming{}, err
	}
	return version, timing, nil
}

func (c *TemporalClient) commit(ctx context.Context, batch native.WriteBatch, timing *TemporalCallTiming) (uint64, error) {
	if len(batch.Metadata) != 0 {
		return 0, errors.New("temporal commit does not accept metadata")
	}
	if batch.Mutations == nil {
		batch.Mutations = []native.Mutation{}
	}
	var reply struct {
		Version *uint64 `json:"version"`
	}
	if err := c.post(ctx, "/v1/temporal/commit", batch, &reply, timing); err != nil {
		return 0, err
	}
	if reply.Version == nil || *reply.Version == 0 || *reply.Version-1 != batch.ExpectedVersion {
		return 0, errors.New("invalid temporal commit version")
	}
	return *reply.Version, nil
}

// Read makes at most one POST. A successful call decodes the entire result.
// Application-level reference comparisons belong outside this call.
func (c *TemporalClient) Read(ctx context.Context, q TemporalRead) (TemporalResult, error) {
	if q.Keys == nil {
		q.Keys = []string{}
	}
	var result TemporalResult
	var timing TemporalReadTiming
	if err := c.post(ctx, "/v1/temporal/read", q, &result, &timing); err != nil {
		return TemporalResult{}, err
	}
	assembly := time.Now()
	if result.RequestID != q.RequestID || (q.Version != nil && result.Version != *q.Version) ||
		result.ValidTime != q.ValidTime || result.RustNS < 0 || result.Rows == nil || len(result.Rows) > 10_000 {
		return TemporalResult{}, errors.New("incomplete or mismatched temporal read response")
	}
	for i, r := range result.Rows {
		if r.StartIndex < 0 || r.StartIndex >= len(q.Starts) || r.Depth < q.MinHops ||
			r.Depth > q.MaxHops || r.Values == nil || len(r.Values) != len(q.Keys) {
			return TemporalResult{}, fmt.Errorf("invalid temporal row %d", i)
		}
	}
	// A deadline can also elapse during response decoding.
	finished := time.Now()
	if err := temporalContextError(ctx, finished); err != nil {
		return TemporalResult{}, err
	}
	timing.Decode += finished.Sub(assembly)
	result.Timing = timing
	return result, nil
}

func decodeTemporalReply(body *bytes.Buffer, input, output any) error {
	result, read := output.(*TemporalResult)
	if !read {
		return decodeTemporalJSON(body, output)
	}
	if decoded, ok := decodeTemporalRead(body.Bytes(), 0, len(input.(TemporalRead).Keys)); ok {
		*result = decoded
		return nil
	}
	// Zero is meaningful for every scalar, including IDs and depth.
	var reply struct {
		RequestID *uint64 `json:"request_id"`
		Version   *uint64 `json:"version"`
		ValidTime *int64  `json:"valid_time"`
		RustNS    *int64  `json:"rust_ns"`
		Rows      []struct {
			StartIndex *int            `json:"start_index"`
			Depth      *uint8          `json:"depth"`
			ID         *uint64         `json:"id"`
			Values     []*native.Value `json:"values"`
		} `json:"rows"`
	}
	if err := decodeTemporalJSON(body, &reply); err != nil {
		return err
	}
	if reply.RequestID == nil || reply.Version == nil || reply.ValidTime == nil ||
		reply.RustNS == nil || reply.Rows == nil || len(reply.Rows) > 10_000 {
		return errors.New("incomplete or mismatched temporal read response")
	}
	rows := make([]TemporalNeighbor, len(reply.Rows))
	for i, r := range reply.Rows {
		if r.StartIndex == nil || r.Depth == nil || r.ID == nil {
			return fmt.Errorf("invalid temporal row %d", i)
		}
		rows[i] = TemporalNeighbor{StartIndex: *r.StartIndex, Depth: *r.Depth, ID: *r.ID, Values: r.Values}
	}
	*result = TemporalResult{RequestID: *reply.RequestID, Version: *reply.Version, ValidTime: *reply.ValidTime,
		RustNS: *reply.RustNS, Rows: rows}
	return nil
}

func decodeTemporalJSON(body *bytes.Buffer, output any) error {
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(output); err != nil {
		return fmt.Errorf("decode temporal response: %w", err)
	}
	if dec.Decode(new(json.RawMessage)) != io.EOF {
		return errors.New("trailing temporal response data")
	}
	return nil
}

// A delayed timer callback may leave Err nil after the deadline. Use the
// monotonic time of the operation itself. An acknowledged write keeps its
// version even if the caller's subsequent visibility probe has timed out.
func temporalContextError(ctx context.Context, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !at.Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// encoding/json replaces malformed UTF-8 with U+FFFD, even for map keys.
// Check the original strings first so different properties cannot coalesce.
// Only charge a lower bound here. Marshal determines the actual wire size.
func checkTemporalInput(input any) error {
	switch q := input.(type) {
	case native.WriteBatch:
		return q.CheckJSONInput(temporalRequestLimit)
	case TemporalRead:
		// Every start needs at least one digit and a separator or bracket.
		if len(q.Starts) > temporalRequestLimit/2 {
			return errTemporalRequestLimit
		}
		remaining := temporalRequestLimit - len(q.Starts)*2
		text := func(s string) error {
			if len(s) > remaining-2 {
				return errTemporalRequestLimit
			}
			remaining -= len(s) + 2
			if !utf8.ValidString(s) {
				return errors.New("temporal strings must be UTF-8")
			}
			return nil
		}
		if err := text(q.Direction); err != nil {
			return err
		}
		if q.EdgeLabel != nil {
			if err := text(*q.EdgeLabel); err != nil {
				return err
			}
		}
		for _, key := range q.Keys {
			if err := text(key); err != nil {
				return err
			}
		}
		if q.Filter != nil {
			if err := text(q.Filter.Key); err != nil {
				return err
			}
			if s, ok := q.Filter.Value.String(); ok {
				return text(s)
			}
		}
		return nil
	default:
		return errors.New("unknown temporal request")
	}
}

var errTemporalRequestLimit = errors.New("temporal request exceeds 2 MiB")

func (c *TemporalClient) post(ctx context.Context, path string, input, output any, timing *TemporalCallTiming) error {
	start := time.Now()
	if err := temporalContextError(ctx, start); err != nil {
		return err
	}
	if err := checkTemporalInput(input); err != nil {
		return err
	}
	data, err := json.Marshal(input)
	if err != nil {
		return err
	}
	if len(data) > temporalRequestLimit {
		return errTemporalRequestLimit
	}
	var trace *temporalTrace
	if timing != nil {
		if id, _ := ctx.Value(temporalTraceKey{}).(uint64); id != 0 {
			trace = &temporalTrace{id: id}
			ctx = trace.attach(ctx)
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	// bytes.Reader normally enables transparent body replay on a stale connection.
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	if trace != nil {
		req.Header.Set("X-Velagraph-Trace-Id", strconv.FormatUint(trace.id, 10))
	}
	sending := time.Now()
	if err := temporalContextError(ctx, sending); err != nil {
		return err
	}
	res, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusGatewayTimeout || res.StatusCode == http.StatusRequestTimeout {
		return fmt.Errorf("temporal %s: HTTP %d: %w", path, res.StatusCode, context.DeadlineExceeded)
	}
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("temporal %s: HTTP %d", path, res.StatusCode)
	}
	body, err := readTemporalBody(res.Body)
	if err != nil {
		return err
	}
	received := time.Now()
	defer releaseTemporalBody(body)
	if body.Len() > temporalResponseLimit || !utf8.Valid(body.Bytes()) {
		return errors.New("oversized or invalid temporal response")
	}
	if err := decodeTemporalReply(body, input, output); err != nil {
		return err
	}
	if timing != nil {
		timing.Encode = sending.Sub(start)
		timing.RoundTrip = received.Sub(sending)
		timing.Decode = time.Since(received)
		timing.Dispatch = serverDuration(res.Header, "X-Velagraph-Dispatch-Ns")
		timing.RustCommit = serverDuration(res.Header, "X-Velagraph-Commit-Ns")
		if trace != nil {
			timing.Trace = trace.snapshot(sending, received, res.Header)
		}
	}
	return nil
}

// Telemetry is optional. An older server or an invalid timing header cannot
// turn an acknowledged write into a failure or a reported zero duration.
func serverDuration(headers http.Header, key string) time.Duration {
	values := headers.Values(key)
	if len(values) == 1 {
		if n, err := strconv.ParseUint(values[0], 10, 63); err == nil {
			return time.Duration(n)
		}
	}
	return -1
}

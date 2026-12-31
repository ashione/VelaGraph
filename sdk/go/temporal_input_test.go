package velagraph

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/ashione/VelaGraph/sdk/go/native"
)

// Record requests before returning a valid acknowledgement or empty result.
type temporalPosts struct {
	calls int
	body  []byte
}

func (p *temporalPosts) RoundTrip(req *http.Request) (*http.Response, error) {
	p.calls++
	var err error
	p.body, err = io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	if req.URL.Path == "/v1/temporal/commit" {
		return temporalReplay(`{"version":1}`).RoundTrip(req)
	}
	return temporalReplay(`{"request_id":0,"version":1,"valid_time":0,"rust_ns":1,"rows":[]}`).RoundTrip(req)
}

func (p *temporalPosts) client() *TemporalClient {
	return &TemporalClient{endpoint: "http://127.0.0.1:1", client: &http.Client{Transport: p}}
}

func TestTemporalRejectsInvalidUTF8BeforePOST(t *testing.T) {
	ctx := context.Background()
	bad := "\xff"
	for name, m := range map[string]native.Mutation{
		"operation":    {Op: bad},
		"vertex label": native.PutVertex(native.Vertex{Labels: []string{"ok", bad}}),
		"vertex key":   native.PutVertex(native.Vertex{Properties: map[string]native.Value{bad: native.Integer(1)}}),
		// encoding/json would replace both invalid bytes with the third key.
		"vertex key collision": native.PutVertex(native.Vertex{Properties: map[string]native.Value{
			"\xff": native.Integer(1), "\xfe": native.Integer(2), "\ufffd": native.Integer(3),
		}}),
		"vertex text": native.PutVertex(native.Vertex{Properties: map[string]native.Value{"key": native.Text(bad)}}),
		"edge label":  native.PutEdge(native.Edge{Label: bad}),
		"edge key":    native.PutEdge(native.Edge{Label: "link", Properties: map[string]native.Value{bad: native.Null()}}),
		"edge text":   native.PutEdge(native.Edge{Label: "link", Properties: map[string]native.Value{"key": native.Text(bad)}}),
	} {
		t.Run(name, func(t *testing.T) {
			var posts temporalPosts
			c := posts.client()
			m.Valid = &native.Interval{}
			b := native.WriteBatch{Mutations: []native.Mutation{{Op: "delete_vertex", ID: 7, Valid: &native.Interval{}}, m}}
			if v, err := c.Commit(ctx, b); err == nil || v != 0 || posts.calls != 0 {
				t.Errorf("Commit returned %d, %v after %d POSTs", v, err, posts.calls)
			}
			if v, _, err := c.CommitWithTiming(ctx, b); err == nil || v != 0 || posts.calls != 0 {
				t.Errorf("CommitWithTiming returned %d, %v after %d POSTs", v, err, posts.calls)
			}
		})
	}
	for name, q := range map[string]TemporalRead{
		"direction":       {Direction: bad},
		"read edge label": {Direction: "out", EdgeLabel: &bad},
		"projection key":  {Direction: "out", Keys: []string{"ok", bad}},
		"filter key":      {Direction: "out", Filter: &TemporalFilter{Key: bad, Value: native.Null()}},
		"filter text":     {Direction: "out", Filter: &TemporalFilter{Key: "x", Value: native.Text(bad)}},
	} {
		t.Run(name, func(t *testing.T) {
			var posts temporalPosts
			q.Starts = []uint64{1}
			if _, err := posts.client().Read(ctx, q); err == nil || posts.calls != 0 {
				t.Errorf("Read returned %v after %d POSTs", err, posts.calls)
			}
		})
	}
}

func TestTemporalValidReplacementRuneAndRequestLimit(t *testing.T) {
	ctx := context.Background()
	var posts temporalPosts
	c := posts.client()
	const key = "\ufffd"
	q := TemporalRead{Starts: []uint64{1}, Direction: "out", Keys: []string{key}, Filter: &TemporalFilter{Key: key, Value: native.Text(key)}}
	if _, err := c.Read(ctx, q); err != nil || posts.calls != 1 || bytes.Count(posts.body, []byte(key)) != 3 {
		t.Fatalf("Read returned %v after %d POSTs, body %q", err, posts.calls, posts.body)
	}
	props := map[string]native.Value{key: native.Text(key)}
	m := native.PutVertex(native.Vertex{ID: 1, Properties: props})
	m.Valid = &native.Interval{}
	b := native.WriteBatch{Mutations: []native.Mutation{m}}
	base, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	padding := strings.Repeat("a", temporalRequestLimit-len(base))
	props[key] = native.Text(key + padding)
	if v, err := c.Commit(ctx, b); err != nil || v != 1 || posts.calls != 2 || len(posts.body) != temporalRequestLimit || bytes.Count(posts.body, []byte(key)) != 2 {
		t.Fatalf("exact limit: version %d, err %v, POSTs %d, body bytes %d", v, err, posts.calls, len(posts.body))
	}
	// Replacing one byte with a quote requires an extra escape byte.
	props[key] = native.Text(key + padding[1:] + "\"")
	if _, err := c.Commit(ctx, b); err == nil || posts.calls != 2 {
		t.Fatalf("escaped over-limit input: %v, POSTs %d", err, posts.calls)
	}
}

func TestTemporalOversizeReadPreflight(t *testing.T) {
	half := strings.Repeat("a", temporalRequestLimit/2)
	q := TemporalRead{Direction: "out", Keys: []string{half}, Filter: &TemporalFilter{Key: "k", Value: native.Text(half)}}
	if err := checkTemporalInput(q); err != errTemporalRequestLimit {
		t.Fatalf("oversized read preflight: %v", err)
	}
}

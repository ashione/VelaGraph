package velagraph

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ashione/VelaGraph/sdk/go/native"
)

// Model a timer callback that has not run yet even though the deadline passed.
type lateTimerContext struct {
	context.Context
	deadline time.Time
}

func (c lateTimerContext) Deadline() (time.Time, bool) { return c.deadline, true }

type pendingTimerTransport struct{ calls int }

func (p *pendingTimerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	p.calls++
	deadline, _ := r.Context().Deadline()
	time.Sleep(time.Until(deadline))
	body := `{"request_id":1,"version":1,"valid_time":0,"rust_ns":1,"rows":[]}`
	if r.URL.Path == "/v1/temporal/commit" {
		body = `{"version":1}`
	}
	return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header),
		Body: io.NopCloser(strings.NewReader(body))}, nil
}

func TestTemporalLateTimerReadDeadline(t *testing.T) {
	c, err := NewTemporalClient("http://127.0.0.1:1234")
	if err != nil {
		t.Fatal(err)
	}
	p := &pendingTimerTransport{}
	c.client.Transport = p
	q := TemporalRead{RequestID: 1, Starts: []uint64{1}, Direction: "out"}
	ctx := lateTimerContext{context.Background(), time.Now().Add(20 * time.Millisecond)}
	if _, err := c.Read(ctx, q); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("read finished after deadline with pending callback: %v", err)
	}
	// The expired context must not cause a second HTTP call.
	before := p.calls
	if _, err := c.Read(ctx, q); !errors.Is(err, context.DeadlineExceeded) || p.calls != before {
		t.Fatalf("expired context was sent: calls %d -> %d, err %v", before, p.calls, err)
	}
}

func TestTemporalCommitRetainsLateAcknowledgement(t *testing.T) {
	c, err := NewTemporalClient("http://127.0.0.1:1234")
	if err != nil {
		t.Fatal(err)
	}
	p := &pendingTimerTransport{}
	c.client.Transport = p
	ctx := lateTimerContext{context.Background(), time.Now().Add(100 * time.Millisecond)}
	v, _, err := c.CommitWithTiming(ctx, native.WriteBatch{})
	if err != nil || v != 1 || p.calls != 1 {
		t.Fatalf("lost an acknowledged version: v=%d, err=%v, calls=%d", v, err, p.calls)
	}
	if _, err := c.Read(ctx, TemporalRead{RequestID: 2}); !errors.Is(err, context.DeadlineExceeded) || p.calls != 1 {
		t.Fatalf("expired visibility probe: calls=%d, err=%v", p.calls, err)
	}
}

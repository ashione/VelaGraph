package main

import (
	"context"
	"errors"
	"testing"
	"time"

	vg "github.com/ashione/VelaGraph/sdk/go"
	"github.com/ashione/VelaGraph/sdk/go/native"
)

func TestReferenceUsesReturnedVersionAndEffectiveBoundary(t *testing.T) {
	g := fixture(config{Roots: 2, Fanout: 2, Seed: 364, Selectivity: 50})
	g.base = 7
	g.keep = []bool{true, false}
	row := func(id uint64, rank, epoch int64) vg.TemporalNeighbor {
		a, b := native.Integer(rank), native.Integer(epoch)
		return vg.TemporalNeighbor{Depth: 1, ID: id, Values: []*native.Value{&a, &b}}
	}
	// Root 1 points to 3,4 initially. Update 1 moves edge 1 to spare
	// vertex 5. Update 2 belongs to the other root. Update 3 moves it back.
	q := vg.TemporalRead{Starts: []uint64{1}, ValidTime: 10}
	r := vg.TemporalResult{Version: 9, ValidTime: 10, Rows: []vg.TemporalNeighbor{row(5, 0, 1), row(4, 1, 0)}}
	if err := g.verify(q, r, 8, 10); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]vg.TemporalNeighbor{
		{row(3, 0, 0), row(4, 1, 0)}, {row(4, 1, 0), row(5, 0, 1)}, {row(5, 0, 2), row(4, 1, 0)},
		{row(5, 0, 1)}, {row(5, 0, 1), row(4, 1, 0), row(4, 1, 0)},
	} {
		invalid := r
		invalid.Rows = bad
		if g.verify(q, invalid, 8, 10) == nil {
			t.Errorf("accepted %v", bad)
		}
	}
	if g.verify(q, r, 10, 10) == nil || g.verify(q, r, 7, 8) == nil {
		t.Fatal("accepted version outside in-flight window")
	}
	q.Filter = &vg.TemporalFilter{Key: "keep", Value: native.Boolean(true)}
	r.Version = 10
	r.Rows = []vg.TemporalNeighbor{row(3, 0, 3)}
	if err := g.verify(q, r, 10, 10); err != nil {
		t.Fatal(err)
	}
	q.ValidTime, r.ValidTime = 9, 9
	r.Rows = []vg.TemporalNeighbor{row(3, 0, 0)}
	if err := g.verify(q, r, 10, 10); err != nil {
		t.Fatal(err)
	}
}

func TestOfferedIncludesDropsAndFailuresAndPairsBeforeRanking(t *testing.T) {
	samples := []observation{
		{started: true, checked: true, ns: 10, pair: pair{1, 5, 10, 9, 1}},
		{started: true, checked: true, ns: 20, pair: pair{2, 5, 20, 1, 19}},
		{}, {started: true, ns: 3, err: context.DeadlineExceeded},
		{started: true, ns: 4, err: errors.New("bad response")},
		{started: true, ns: 5, checked: true, mismatch: true, err: errors.New("wrong order")},
	}
	r := testSummary(t, samples, time.Second, 2*time.Second, true)
	if r.OfferedPerS != 6 || r.AchievedPerS != 1 || r.Failed != 4 || r.Unserved != 1 || r.Timeouts != 1 ||
		r.Errors != 1 || r.Mismatches != 1 || r.Checked != 3 || r.CallNS.N != 5 || r.PairedGoNS.N != 2 ||
		r.PairedDifferenceNS.P95 != 19 || r.PairedDifferenceNS.P50 != 1 {
		t.Fatalf("wrong accounting: %+v", r)
	}
	u := testSummary(t, []observation{{started: true, ack: true, probe: true, err: context.DeadlineExceeded},
		{started: true, checked: true, ack: true, probe: true, visible: 42}}, time.Second, time.Second, false)
	if u.Successful != 1 || u.CommitsAcknowledged != 2 || u.VisibilityProbes != 2 || u.VisibilityNS.N != 1 ||
		u.VisibilityNS.P99 != 42 || u.Timeouts != 1 {
		t.Fatalf("wrong probe accounting: %+v", u)
	}
}

func TestAdmissionAndSchedule(t *testing.T) {
	c := config{Seed: 1, Roots: 4, Fanout: 16, Selectivity: 25, ReadRate: 15, Concurrency: 1, Timeout: time.Second, Duration: time.Second}
	if !c.valid() || c.matches() != 4 || arrivals(15, 1500*time.Millisecond) != 23 || arrivals(0, time.Second) != 0 {
		t.Fatal("unexpected fixture or schedule")
	}
	c.Warmup, c.Duration = 500*time.Millisecond, 4500*time.Millisecond
	c.ReadRate, c.UpdateRate = 99999, 1
	if !c.valid() {
		t.Fatal("large shape rejected")
	}
	c.Duration = time.Hour
	c.Warmup = time.Hour
	c.ReadRate = 100000
	c.UpdateRate = 10000
	if !c.valid() || c.measurementOffset() != 396000000 {
		t.Fatal("hour schedule rejected or ID ranges overlap")
	}
	s := newStream(c.ReadRate, 8, c.Duration, 250*time.Millisecond)
	if s.count != 360000000 || len(s.current.samples) != 100000 || len(s.free) != windowPool-1 || cap(s.jobs) != 25000 {
		t.Fatal("result storage or queue grew with duration")
	}
	c.Duration++
	if c.valid() {
		t.Fatal("phase exceeds one hour")
	}
}

func TestReadAndProbeCompletionAtDeadline(t *testing.T) {
	deadline := time.Now().Add(time.Second)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	if err := readCompletionError(ctx, deadline.Add(-time.Nanosecond), nil); err != nil {
		t.Fatalf("on-time result rejected: %v", err)
	}
	for _, end := range []time.Time{deadline, deadline.Add(time.Nanosecond)} {
		err := readCompletionError(ctx, end, nil)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("late result was accepted: %v", err)
		}
		for _, read := range []bool{true, false} {
			o := observation{started: true, ns: 10, err: err, ack: !read, probe: !read}
			s := testSummary(t, []observation{o}, time.Second, time.Second, read)
			if s.Timeouts != 1 || s.Successful != 0 || s.Checked != 0 || s.Failed != 1 ||
				s.PairedGoNS != nil || s.VisibilityNS != nil || (!read && (s.CommitsAcknowledged != 1 || s.VisibilityProbes != 1)) {
				t.Fatalf("incorrect timeout accounting: %+v", s)
			}
		}
	}
	if got := readCompletionError(ctx, deadline, context.Canceled); got != context.Canceled {
		t.Fatalf("masked cancellation: %v", got)
	}
}

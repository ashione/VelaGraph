package main

import (
	"testing"
	"time"
)

func TestTraceHeartbeatEndBucketsAndDrain(t *testing.T) {
	const duration = 3200 * time.Millisecond
	s := newTraceSession(config{ReadRate: 1, Concurrency: 1}, duration)
	start := time.Now()
	prev := start
	for _, elapsed := range []time.Duration{5, 12, 15, 1000, 3010, 3205} {
		next := start.Add(elapsed * time.Millisecond)
		s.recordHeartbeat(start, prev, next)
		prev = next
	}
	report := s.report(start, 0, &reducer{readSeconds: make([]readInterval, 4)}, &reducer{})
	if report.HeartbeatPeriodNS != 5000000 || len(report.Heartbeat) != 4 {
		t.Fatalf("unexpected heartbeat report %+v", report)
	}
	point := func(gapMS, endMS time.Duration) heartbeatGap {
		return heartbeatGap{int64(gapMS * time.Millisecond), start.Add(endMS * time.Millisecond).UnixNano()}
	}
	// The 2010 ms stretch ends in second three. It must not be split into
	// smaller intervals or manufacture a wake in second two.
	want := []heartbeatGap{point(7, 12), point(985, 1000), {}, point(2010, 3010)}
	for i, p := range report.Heartbeat {
		if p != want[i] {
			t.Fatalf("second %d: got %+v, want %+v", i, p, want[i])
		}
	}
	s.recordHeartbeat(start, prev, start.Add(6*time.Second))
	if len(s.heartbeat) != 4 || s.heartbeat[3] != point(2795, 6000) {
		t.Fatalf("unbounded or lost drain: %+v", s.heartbeat)
	}
}

func TestTraceHeartbeatStopBeforeFirstTick(t *testing.T) {
	// Simulate a late first wake. Stopping immediately must join the
	// goroutine and record the pending gap without waiting for a tick.
	s := newTraceSession(config{ReadRate: 1, Concurrency: 1}, time.Millisecond)
	start := time.Now().Add(-25 * time.Millisecond)
	stop := s.startHeartbeat(start)
	stop()
	report := s.report(start, 0, &reducer{readSeconds: make([]readInterval, 1)}, &reducer{})
	if p := report.Heartbeat[0]; p.GapNS < int64(25*time.Millisecond) || p.EndUnixNS < start.UnixNano() {
		t.Fatalf("lost final gap: %+v", p)
	}
}

package main

import (
	"context"
	"testing"
	"time"

	vg "github.com/ashione/VelaGraph/sdk/go"
)

func TestOriginalQueueAndAgeBound(t *testing.T) {
	// With no consumers a 10 ms pause can fill the legacy 16-slot buffer.
	start := time.Unix(0, 0)
	for _, tc := range []struct {
		window      time.Duration
		slots, full int
	}{
		{0, 16, 14}, {20 * time.Millisecond, 60, 0},
	} {
		s := newStream(3000, 8, 10*time.Millisecond, tc.window)
		for i := range s.current.samples {
			s.offer(job{i: i, due: start.Add(time.Duration(i) * time.Second / 3000), released: start.Add(10 * time.Millisecond)})
		}
		close(s.jobs)
		for j := range s.jobs {
			s.record(j, j.released, func() observation { return observation{started: true, lag: j.released.Sub(j.due).Nanoseconds()} })
		}
		summary := testStats(t, s, 10*time.Millisecond, true).total.Schedule
		if summary.QueueFull != tc.full || summary.Slots != tc.slots ||
			summary.PeakQueued != 30-tc.full || summary.FullWhileBehind != tc.full ||
			summary.MaxReleaseLagNS != 10000000 {
			t.Fatalf("wrong catchup accounting %+v", summary)
		}
	}
}

func TestExpiryAndWriteStopCountAsUnserved(t *testing.T) {
	start := time.Unix(0, 0)
	s := newStream(100, 1, 30*time.Millisecond, 10*time.Millisecond)
	late := job{i: 0, due: start, released: start.Add(s.window)}
	s.offer(late)
	next := job{i: 1, due: late.released, released: late.released}
	s.offer(next)
	s.record(<-s.jobs, next.due.Add(s.window), func() observation { t.Fatal("expired job executed"); return observation{} })
	s.current.samples[2] = observation{rejected: stoppedWriter}
	a := testStats(t, s, 30*time.Millisecond, false).total.Schedule
	u := testSummary(t, s.current.samples, time.Second, time.Second, false)
	if a.ExpiredAtRelease != 1 || a.ExpiredInQueue != 1 || a.StoppedWriter != 1 || u.Unserved != 3 || u.Failed != 3 ||
		u.ReleaseLagNS.N != 3 || u.ArrivalToResponseNS != nil {
		t.Fatalf("missed rejected work %+v %+v", a, u)
	}
}

func TestSeparateScheduleCostFromSingleRead(t *testing.T) {
	s := newStream(100, 1, 10*time.Millisecond, time.Millisecond)
	s.current.samples[0] = observation{started: true, checked: true, release: 50, lag: 130, ns: 500, verify: 5,
		pair: pair{1, 1, 500, 100, 400}, timing: vg.TemporalReadTiming{Encode: 20, RoundTrip: 325, Decode: 150}}
	r := testSummary(t, s.current.samples, time.Second, time.Second, true)
	if r.QueueWaitNS.P99 != 80 || r.ArrivalToResponseNS.P99 != 630 || r.ScheduleLagNS.P99 != 130 ||
		r.ReadTotals != (readTotals{500, 100, 20, 325, 150, 5}) || r.PairedGoNS.P99 != 500 || r.DecodeNS.P99 != 150 {
		t.Fatalf("stage boundary mismatch %+v", r)
	}
}

func TestQueueWindowLimitsAndRounding(t *testing.T) {
	c := config{Roots: 1, Fanout: 1, ReadRate: 1, Concurrency: 1, Timeout: time.Second, Duration: time.Second}
	for window, valid := range map[time.Duration]bool{
		-1: false, 0: true, time.Second: true, time.Second + 1: false,
	} {
		c.QueueWindow = window
		if c.valid() != valid {
			t.Errorf("window %s: expected admission %t", window, valid)
		}
	}
	if got := cap(newStream(50, 1, time.Second, 250*time.Millisecond).jobs); got != 13 {
		t.Errorf("expected rounded-up writer capacity of 13, got %d", got)
	}
	empty := newStream(0, 1, time.Second, time.Second)
	empty.produce(time.Now(), nil)
	if len(empty.current.samples) != 0 || testStats(t, empty, time.Second, false).total.Schedule.LastQuarterLagNS != nil {
		t.Fatal("unexpected samples for zero update rate")
	}
}

func TestLagQuartersAndCompletedAfterWindow(t *testing.T) {
	s := newStream(4, 1, time.Second, time.Second)
	s.current.samples[0] = observation{started: true, lag: 300}
	s.current.samples[1] = observation{started: true, lag: 400, ns: int64(time.Second), err: context.DeadlineExceeded}
	s.current.samples[2] = observation{started: true, ns: int64(500 * time.Millisecond)}
	s.current.samples[3] = observation{started: true, lag: 100, visible: int64(250 * time.Millisecond)}
	a := testStats(t, s, time.Second, true).total.Schedule
	if a.FirstQuarterLagNS.N != 1 || a.FirstQuarterLagNS.P99 != 300 || a.LastQuarterLagNS.N != 1 ||
		a.LastQuarterLagNS.P99 != 100 || a.CompletedAfterWindow != 1 || a.MaxScheduleLagNS != 400 {
		t.Fatalf("incorrect scheduled quarters or probe completion: %+v", a)
	}
}

package main

import (
	"testing"
	"time"

	vg "github.com/ashione/VelaGraph/sdk/go"
)

// Exercise the real nonblocking queue with a deterministic clock. A busy
// serial writer and a stalled producer have different rejection signatures,
// even with exactly the same arrival times and dispatch deadline.
func TestSerialWriterStalls(t *testing.T) {
	start := time.Unix(0, 0)
	for _, tc := range []struct {
		hold time.Duration
		each int
	}{{480 * time.Millisecond, 11}, {500 * time.Millisecond, 12}} {
		for _, stage := range []string{"commit", "probe", "producer"} {
			duration := tc.hold + time.Millisecond
			s := newStream(50, 1, duration, 250*time.Millisecond)
			resume := start.Add(tc.hold)
			for i := range s.current.samples {
				due := start.Add(time.Duration(i) * 20 * time.Millisecond)
				release := due
				if stage == "producer" && i > 0 {
					release = resume
				}
				s.offer(job{i: i, due: due, released: release})
				if i == 0 {
					j := <-s.jobs
					s.record(j, start, func() observation {
						w := &writeSpan{Version: 1}
						call := int64(0)
						if stage == "commit" {
							call = int64(tc.hold)
							w.CommitRustNS = call
						}
						if stage == "probe" {
							w.ProbeGoNS = int64(tc.hold)
							w.ProbeRustNS = w.ProbeGoNS
						}
						return observation{write: w, started: true, checked: true, ack: true, probe: true, ns: call, visible: call + w.ProbeGoNS}
					})
				}
			}
			close(s.jobs)
			for j := range s.jobs {
				s.record(j, resume, func() observation {
					return observation{started: true, checked: true, ack: true, probe: true, lag: int64(resume.Sub(j.due)), write: &writeSpan{Version: uint64(j.i + 1)}}
				})
			}
			stats := testStats(t, s, duration, false)
			a, d := stats.total.Schedule, stats.writes.updateDiagnostics
			if a.Slots != 13 || a.FullWhileBehind != 0 || d.FirstMisses[0].Previous.Index != 0 {
				t.Fatalf("%s: %+v %+v", stage, a, d)
			}
			if stage == "producer" {
				if a.ExpiredAtRelease != tc.each || a.QueueFull != 0 || a.ExpiredInQueue != 0 {
					t.Fatalf("late producer: %+v", a)
				}
				continue
			}
			if a.QueueFull != tc.each || a.ExpiredInQueue != tc.each || d.MissedRuns != 2 ||
				d.FirstMisses[0].LatePickup != tc.each || d.FirstMisses[1].Full != tc.each {
				t.Fatalf("%s: %+v %+v", stage, a, d)
			}
			slow := d.Slowest[0]
			if slow.Index != 0 || slow.VisibilityNS != int64(tc.hold) ||
				(stage == "probe") != (slow.ProbeRustNS == slow.VisibilityNS) ||
				(stage == "commit") != (slow.CommitRustNS == slow.VisibilityNS) {
				t.Fatalf("wrong %s attribution: %+v", stage, slow)
			}
		}
	}
}

func TestReadSecondsUseScheduledOrder(t *testing.T) {
	s := newStream(2, 1, 1500*time.Millisecond, 250*time.Millisecond)
	s.current.samples[0] = observation{started: true, ns: 50, lag: 90, pair: pair{RustNS: 10}, timing: vg.TemporalReadTiming{Dispatch: 3, RoundTrip: 40, Decode: 7}}
	s.current.samples[1] = observation{release: 500, rejected: full}
	s.current.samples = append(s.current.samples, observation{started: true, ns: 30, lag: 10, pair: pair{RustNS: 20}, timing: vg.TemporalReadTiming{Dispatch: -1}})
	intervals := testStats(t, s, 1500*time.Millisecond, true).readSeconds
	a, b := intervals[0], intervals[1]
	if len(intervals) != 2 || a.Offered != 2 || a.Unserved != 1 || a.MeanRustNS != 10 || a.MeanGoNS != 50 ||
		a.MaxReleaseLagNS != 500 || a.MeanDispatchNS != 3 || a.MeanDecodeNS != 7 || a.MeanRoundTripNS != 40 ||
		a.ScheduleLagNS.P99 != 90 || b.First != 2 || b.Offered != 1 || b.DispatchSamples != 0 || b.ScheduleLagNS.P99 != 10 {
		t.Fatalf("wrong interval summary: %+v", intervals)
	}
}

func TestBoundedUpdateDiagnosticsAndMissingHeaders(t *testing.T) {
	s := newStream(50, 1, time.Second, 250*time.Millisecond)
	for i := range s.current.samples {
		if i%2 == 0 {
			s.current.samples[i] = observation{rejected: full}
			continue
		}
		s.current.samples[i] = observation{started: true, lag: 10, visible: int64(i), write: &writeSpan{CommitRustNS: -1, CommitDispatchNS: -1, ProbeDispatchNS: -1}}
	}
	d := testStats(t, s, time.Second, false).writes.updateDiagnostics
	if d.MissedRuns != 25 || len(d.FirstMisses) != diagnosticSamples || d.FirstMisses[0].Previous != nil ||
		len(d.Slowest) != diagnosticSamples || d.Slowest[0].Index != 49 || d.Slowest[7].Index != 35 ||
		d.CommitRustNS != nil || d.CommitDispatchNS != nil || d.ProbeDispatchNS != nil ||
		d.ArrivalToVisibleNS.P99 != 59 || d.ProbeGoNS.N != 25 {
		t.Fatalf("bad diagnostics: %+v", d)
	}
}

package main

import (
	"context"
	"slices"
	"testing"
	"time"

	vg "github.com/ashione/VelaGraph/sdk/go"
)

func sampleTraceTiming(token, previous uint64) vg.TemporalCallTiming {
	h := vg.TemporalHTTPTrace{
		ID: token, Reused: previous != 0,
		GetConnNS: 1, WriteNS: 2, FirstByteNS: 30, DownloadNS: 4,
		RustParseNS: 5, RustSerializeNS: 6, RustResumeNS: 7,
		PreviousID: previous, ToWriteNS: -1, SendNS: -1,
	}
	if previous != 0 {
		h.ToWriteNS, h.SendNS = 8, 9
	}
	return vg.TemporalCallTiming{Encode: 1, RoundTrip: 37, Decode: 2, Dispatch: 3, Trace: h}
}

func TestTraceReceiptsCrossSecondsAndKinds(t *testing.T) {
	start := time.Unix(123, 0)
	s := newTraceSession(config{Concurrency: 1, ReadRate: 2, UpdateRate: 1}, 2*time.Second)
	w := s.worker(1)
	first := job{due: start, released: start.Add(5)}
	second := job{i: 1, due: start.Add(time.Second), released: start.Add(time.Second)}
	// Commits and probes share a request ID, but have different trace IDs.
	w.observe(traceCommit, first, start.Add(8), 7, 2, 10, 40, 4, sampleTraceTiming(15, 0), false, nil)
	w.observe(traceProbe, first, start.Add(8), 7, 2, 55, 41, 4, sampleTraceTiming(14, 15), false, nil)
	w.observe(traceCommit, second, second.due, 8, 3, 1, 42, 4, sampleTraceTiming(17, 14), false, nil)
	r := &reducer{readSeconds: make([]readInterval, 2)}
	out := s.report(start, 0, r, &reducer{})
	if out.StartUnixNS != start.UnixNano() || len(out.Lanes) != 3 || !slices.Equal(out.Seconds, []int{0, 1}) {
		t.Fatalf("unexpected report %+v", out)
	}
	c, p := out.Lanes[1], out.Lanes[2]
	want := traceCount{
		Calls: 2, Succeeded: 2, ServerMatched: 2, HTTPComplete: 2, Receipts: 1, Complete: 1,
		GoNS: 40, EncodeNS: 1, RoundTripNS: 37, GetConnNS: 1, WriteNS: 2, FirstByteNS: 30, DownloadNS: 4, DecodeNS: 2,
		DispatchNS: 3, RustNS: 4, RustParseNS: 5, RustSerializeNS: 6, RustResumeNS: 7, ToWriteNS: 8, SendNS: 9,
	}
	if c.Kind != "commit" || c.Counts != want || len(c.Samples) != 2 || c.LongestSend.ReceiptID != 15 {
		t.Fatalf("wrong commit attribution %+v", c)
	}
	last := c.Samples[1]
	if last.DueNS != int64(time.Second) || last.ID != 17 || last.ReceiptID != 0 || last.SendNS != -1 || last.ToWriteNS != -1 {
		t.Fatalf("invented a receipt at drain %+v", last)
	}
	if p.Kind != "probe" || p.Counts.Complete != 1 || p.Counts.GoNS != 41 || len(p.Samples) != 1 {
		t.Fatalf("wrong probe attribution %+v", p)
	}
	x := p.Samples[0]
	if x.ID != 14 || x.ReceiptID != 14 || x.RequestID != 7 || x.Version != 2 || x.DueNS != 0 ||
		x.ReleaseLagNS != 5 || x.QueueNS != 3 || x.StartLagNS != 55 || !x.Reused {
		t.Fatalf("probe moved into receipt second or lost its separate start time %+v", x)
	}
}

func TestTracePartialSamplesNeverEnterCompleteSums(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		server, receipt          uint64
		missingHook, missingRust bool
		matched, received, wrong int
	}{
		{"no receipt", 2, 0, false, false, 1, 0, 0},
		{"other token", 2, 41, false, false, 1, 0, 1},
		{"server mismatch", 41, 2, false, false, 0, 0, 0},
		{"missing hook", 2, 2, true, false, 1, 1, 0},
		{"missing Rust dispatch", 2, 2, false, true, 1, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newTraceSession(config{Concurrency: 1, ReadRate: 1}, time.Second).worker(0)
			timing := sampleTraceTiming(tc.server, 0)
			if tc.missingHook {
				timing.Trace.WriteNS = -1
			}
			if tc.missingRust {
				timing.Dispatch = -1
			}
			w.observe(traceRead, job{}, time.Time{}, 1, 8, 0, 40, 4, timing, true, nil)
			w.flush(sampleTraceTiming(4, tc.receipt).Trace)
			w.flush(sampleTraceTiming(6, 2).Trace) // A late receipt cannot repair the gap.
			l := w.lanes[traceRead]
			c := l.counts
			if c.Calls != 1 || c.Succeeded != 1 || c.ServerMatched != tc.matched || c.Receipts != tc.received ||
				c.WrongReceipt != tc.wrong || (c.HTTPComplete == 0) != tc.missingHook || c.Complete != 0 ||
				c.GoNS != 0 || c.SendNS != 0 || c.RustNS != 0 || !l.seconds[0].Historical {
				t.Fatalf("bad incomplete population %+v", l)
			}
		})
	}
}

func TestTraceSelectionBound(t *testing.T) {
	const n = 100
	s := newTraceSession(config{Concurrency: 1, ReadRate: 2, UpdateRate: 1}, n*time.Second)
	r := &reducer{readSeconds: make([]readInterval, n)}
	u := &reducer{updateSeconds: make([]writeInterval, n)}
	w := s.worker(0)
	for i := range n {
		r.readSeconds[i].ArrivalToResponseNS = &quantiles{P99: int64(i)}
		for k := range 2 {
			j := job{i: 2*i + k}
			id := uint64(j.i + 1)
			elapsed := int64(40 + k)
			if i == 5 {
				elapsed += 100
			}
			w.observe(traceRead, j, time.Time{}, id, 1, 0, elapsed, 4, sampleTraceTiming(2*id, 2*id-2), false, nil)
		}
	}
	r.readSeconds[7].Unserved = 1
	u.updateSeconds[9].Unserved = 2
	out := s.report(time.Time{}, 0, r, u)
	// 64 priority seconds (two losses then the 62 highest p99s),
	// plus the first baseline and this worker's worst SDK second.
	want := []int{0, 5, 7, 9}
	for i := n - 62; i < n; i++ {
		want = append(want, i)
	}
	l := out.Lanes[0]
	if !slices.Equal(out.Seconds, want) || len(l.Samples) != len(want) || l.Counts.Calls != 2*n || l.Counts.Complete != 2*n-1 {
		t.Fatalf("selection %v, samples %d, counts %+v", out.Seconds, len(l.Samples), l.Counts)
	}
	for i, second := range want {
		if l.Samples[i].RequestID != uint64(2*second+2) {
			t.Fatalf("did not retain slowest SDK call at second %d", second)
		}
	}
}

func TestTraceFailedCallBreaksReceiptChain(t *testing.T) {
	w := newTraceSession(config{Concurrency: 1, ReadRate: 3}, time.Second).worker(0)
	w.observe(traceRead, job{}, time.Time{}, 1, 1, 0, 40, 4, sampleTraceTiming(2, 0), false, nil)
	w.observe(traceRead, job{i: 1}, time.Time{}, 2, 0, 0, 200, 0, vg.TemporalCallTiming{}, false, context.DeadlineExceeded)
	w.observe(traceRead, job{i: 2}, time.Time{}, 3, 1, 100, 39, 4, sampleTraceTiming(6, 2), false, nil)
	w.flush(vg.TemporalHTTPTrace{})
	l := w.lanes[traceRead]
	if l.counts.Calls != 3 || l.counts.Succeeded != 2 || l.counts.Receipts != 0 || l.counts.Complete != 0 ||
		l.seconds[0].ID != 2 || l.longestArrival.ID != 6 {
		t.Fatalf("attributed through an error or retained failed sample %+v", l)
	}
}

func TestTraceBoundedMissesKeepOriginalCountsAndIDs(t *testing.T) {
	const n = maxTraceMisses + 5
	read, write := newStream(n, 1, time.Second, 0), newStream(n, 1, time.Second, 0)
	reasons := []rejection{full, expiredAtRelease, expiredInQueue, stoppedWriter}
	for i := range n {
		read.current.samples[i] = observation{rejected: reasons[i%3], release: 10, pickup: 11}
		write.current.samples[i] = observation{rejected: reasons[i%4], release: 20, pickup: 21}
	}
	r, u := testStats(t, read, time.Second, true), testStats(t, write, time.Second, false)
	s := newTraceSession(config{ReadRate: n, UpdateRate: n, Concurrency: 1}, time.Second)
	out := s.report(time.Time{}, 1000, r, u)
	if len(out.FirstMisses) != 2*maxTraceMisses || r.total.Unserved != n || u.total.Unserved != n {
		t.Fatalf("diagnostics changed full counts: %d %d %d", len(out.FirstMisses), r.total.Unserved, u.total.Unserved)
	}
	for i, miss := range out.FirstMisses {
		j, delta, kind, reason, release := i, 0, "read", i%3, int64(10)
		if i >= maxTraceMisses {
			j = i - maxTraceMisses
			delta, kind, reason, release = n, "commit", j%4, 20
		}
		pickup := int64(-1)
		if reason >= 2 {
			pickup = release + 1
		}
		if miss.Kind != kind || miss.RequestID != uint64(1001+delta+j) || miss.DueNS != int64(j)*int64(time.Second)/n ||
			miss.ReleaseLagNS != release || miss.PickupLagNS != pickup ||
			miss.Reason != []string{"full", "expired-at-release", "expired-in-queue", "stopped"}[reason] {
			t.Fatalf("miss %d: %+v", i, miss)
		}
	}
	for _, l := range out.Lanes {
		if l.Counts.Calls != 0 || len(l.Samples) != 0 {
			t.Fatalf("invented call for a missed arrival %+v", l)
		}
	}
}

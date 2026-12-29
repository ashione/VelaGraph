package main

import (
	"runtime/metrics"
	"time"
)

// Process-wide deltas between reducer samples. These clocks are independent
// of the scheduled cohorts: an overloaded worker can finish a cohort late.
type runtimeDelta struct {
	SampleNS                                                     int64
	HeapObjectsBytes, GCCycles, GCPausesGE1ms, RunnableWaitGE1ms uint64
	MaxGCPauseBucketNS, MaxRunnableWaitBucketNS                  int64
}

type runtimeSampler struct {
	samples     []metrics.Sample
	gc          uint64
	pause, wait []uint64
}

func (s *runtimeSampler) sample(start time.Time) *runtimeDelta {
	if s.samples == nil {
		s.samples = []metrics.Sample{
			{Name: "/memory/classes/heap/objects:bytes"},
			{Name: "/gc/cycles/total:gc-cycles"},
			{Name: "/gc/pauses:seconds"},
			{Name: "/sched/latencies:seconds"},
		}
	}
	metrics.Read(s.samples)
	gc := s.samples[1].Value.Uint64()
	r := &runtimeDelta{SampleNS: int64(time.Since(start)), HeapObjectsBytes: s.samples[0].Value.Uint64(), GCCycles: gc - s.gc}
	s.gc = gc
	r.GCPausesGE1ms, r.MaxGCPauseBucketNS = changes(s.samples[2].Value.Float64Histogram(), &s.pause)
	r.RunnableWaitGE1ms, r.MaxRunnableWaitBucketNS = changes(s.samples[3].Value.Float64Histogram(), &s.wait)
	return r
}

func changes(h *metrics.Float64Histogram, before *[]uint64) (count uint64, largest int64) {
	if *before == nil {
		*before = make([]uint64, len(h.Counts))
	}
	for i, n := range h.Counts {
		if n > (*before)[i] && h.Buckets[i] >= .001 {
			count += n - (*before)[i]
			largest = int64(h.Buckets[i] * 1e9)
		}
	}
	copy(*before, h.Counts)
	return
}

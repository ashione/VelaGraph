package main

import (
	"sort"
	"time"
)

// Keep server subintervals paired with the SDK call that carried them.
// A missing server header is -1, excluded from the server distribution.
type writeSpan struct {
	Version                                                   uint64
	CommitRustNS, CommitDispatchNS, CommitRoundTripNS         int64
	ProbeGoNS, ProbeRustNS, ProbeDispatchNS, ProbeRoundTripNS int64
	BetweenNS                                                 int64
}

type writePoint struct {
	Index                                                                int
	DueNS, ReleaseLagNS, QueueWaitNS, CommitGoNS, VisibilityNS, VerifyNS int64
	*writeSpan
}

type missedRun struct {
	First, Count                           int
	Full, LateRelease, LatePickup, Stopped int
	Previous                               *writePoint
}

type updateDiagnostics struct {
	CommitRustNS, CommitDispatchNS, CommitRoundTripNS         *quantiles
	ProbeGoNS, ProbeRustNS, ProbeDispatchNS, ProbeRoundTripNS *quantiles
	ArrivalToVisibleNS                                        *quantiles
	Slowest                                                   []writePoint
	MissedRuns                                                int
	FirstMisses                                               []missedRun
}

const diagnosticSamples = 8

// Updates are serialized through verification. Retain the preceding call
// when a contiguous set of arrivals was never started, even if it ended in
// error. Proximity alone does not imply that call caused the missed work.
func (s *stream) updateDiagnostics() updateDiagnostics {
	var d updateDiagnostics
	var commit, dispatch, roundTrip, probe, probeRust, probeDispatch, probeRoundTrip, visible []int64
	previous := -1
	point := func(i int) writePoint {
		o := &s.samples[i]
		return writePoint{Index: i, DueNS: int64(i) * int64(time.Second) / int64(s.rate),
			ReleaseLagNS: o.release, QueueWaitNS: o.lag - o.release, CommitGoNS: o.ns,
			VisibilityNS: o.visible, VerifyNS: o.verify, writeSpan: o.write}
	}
	for i := range s.samples {
		o := &s.samples[i]
		if !o.started {
			if i == previous+1 {
				d.MissedRuns++
				if d.MissedRuns <= diagnosticSamples {
					group := missedRun{First: i}
					if previous >= 0 {
						p := point(previous)
						group.Previous = &p
					}
					d.FirstMisses = append(d.FirstMisses, group)
				}
			}
			if d.MissedRuns <= diagnosticSamples {
				m := &d.FirstMisses[len(d.FirstMisses)-1]
				m.Count++
				switch o.rejected {
				case full:
					m.Full++
				case expiredAtRelease:
					m.LateRelease++
				case expiredInQueue:
					m.LatePickup++
				case stoppedWriter:
					m.Stopped++
				}
			}
			continue
		}
		previous = i
		if o.err != nil {
			continue
		}
		w := o.write
		if w.CommitRustNS >= 0 {
			commit = append(commit, w.CommitRustNS)
		}
		if w.CommitDispatchNS >= 0 {
			dispatch = append(dispatch, w.CommitDispatchNS)
		}
		roundTrip = append(roundTrip, w.CommitRoundTripNS)
		probe = append(probe, w.ProbeGoNS)
		probeRust = append(probeRust, w.ProbeRustNS)
		if w.ProbeDispatchNS >= 0 {
			probeDispatch = append(probeDispatch, w.ProbeDispatchNS)
		}
		probeRoundTrip = append(probeRoundTrip, w.ProbeRoundTripNS)
		visible = append(visible, o.lag+o.visible)
		// Rank by service time including the separate probe, not by backlog.
		j := sort.Search(len(d.Slowest), func(j int) bool { return d.Slowest[j].VisibilityNS < o.visible })
		if j < diagnosticSamples {
			if len(d.Slowest) < diagnosticSamples {
				d.Slowest = append(d.Slowest, writePoint{})
			}
			copy(d.Slowest[j+1:], d.Slowest[j:])
			d.Slowest[j] = point(i)
		}
	}
	d.CommitRustNS, d.CommitDispatchNS, d.CommitRoundTripNS = percentiles(commit), percentiles(dispatch), percentiles(roundTrip)
	d.ProbeGoNS, d.ProbeRustNS = percentiles(probe), percentiles(probeRust)
	d.ProbeDispatchNS, d.ProbeRoundTripNS = percentiles(probeDispatch), percentiles(probeRoundTrip)
	d.ArrivalToVisibleNS = percentiles(visible)
	return d
}

// Group by scheduled second to keep late work in its original interval.
// Compact local means expose changes in worker demand without a hot-path
// counter or another set of histograms per request.
type readInterval struct {
	First, Offered, Unserved, Verified, DispatchSamples                 int
	MaxReleaseLagNS, MaxScheduleLagNS                                   int64
	ScheduleLagNS                                                       *quantiles
	MeanGoNS, MeanRustNS, MeanDispatchNS, MeanRoundTripNS, MeanDecodeNS int64
}

func (s *stream) readIntervals() []readInterval {
	var intervals []readInterval
	lag := make([]int64, 0, min(s.rate, len(s.samples)))
	for start := 0; start < len(s.samples); start += s.rate {
		batch := s.samples[start:min(start+s.rate, len(s.samples))]
		b := readInterval{First: start, Offered: len(batch)}
		lag = lag[:0]
		for i := range batch {
			o := &batch[i]
			b.MaxReleaseLagNS = max(b.MaxReleaseLagNS, o.release)
			if !o.started {
				b.Unserved++
				continue
			}
			lag = append(lag, o.lag)
			b.MaxScheduleLagNS = max(b.MaxScheduleLagNS, o.lag)
			if o.err != nil {
				continue
			}
			b.Verified++
			b.MeanGoNS += o.ns
			b.MeanRustNS += o.pair.RustNS
			b.MeanRoundTripNS += int64(o.timing.RoundTrip)
			b.MeanDecodeNS += int64(o.timing.Decode)
			if o.timing.Dispatch >= 0 {
				b.DispatchSamples++
				b.MeanDispatchNS += int64(o.timing.Dispatch)
			}
		}
		if n := int64(b.Verified); n > 0 {
			b.MeanGoNS /= n
			b.MeanRustNS /= n
			b.MeanRoundTripNS /= n
			b.MeanDecodeNS /= n
		}
		if b.DispatchSamples > 0 {
			b.MeanDispatchNS /= int64(b.DispatchSamples)
		}
		b.ScheduleLagNS = percentiles(lag)
		intervals = append(intervals, b)
	}
	return intervals
}

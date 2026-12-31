package main

import (
	"sort"
	"time"

	vg "github.com/ashione/VelaGraph/sdk/go"
)

// Keep server subintervals paired with the SDK call that carried them.
// A missing server header is -1, excluded from the server distribution.
type writeSpan struct {
	Commit                                                    *vg.TemporalCommitTrace
	CommitCPUNS, ProbeCPUNS                                   int64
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
type writeTracker struct {
	updateDiagnostics
	previous *writePoint
	inMiss   bool
}

func (d *writeTracker) observe(i int, due time.Duration, o *observation, c *columns) {
	if !o.started {
		if !d.inMiss {
			d.inMiss = true
			d.MissedRuns++
			if d.MissedRuns <= diagnosticSamples {
				d.FirstMisses = append(d.FirstMisses, missedRun{First: i, Previous: d.previous})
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
		return
	}
	d.inMiss = false
	d.previous = &writePoint{Index: i, DueNS: int64(due), ReleaseLagNS: o.release, QueueWaitNS: o.lag - o.release,
		CommitGoNS: o.ns, VisibilityNS: o.visible, VerifyNS: o.verify, writeSpan: o.write}
	if o.err != nil {
		return
	}
	w := o.write
	if w.CommitRustNS >= 0 {
		c.add(commitRust, w.CommitRustNS)
	}
	if w.CommitDispatchNS >= 0 {
		c.add(commitDispatch, w.CommitDispatchNS)
	}
	c.add(commitRoundTrip, w.CommitRoundTripNS)
	c.add(probeGo, w.ProbeGoNS)
	c.add(probeRust, w.ProbeRustNS)
	if w.ProbeDispatchNS >= 0 {
		c.add(probeDispatch, w.ProbeDispatchNS)
	}
	c.add(probeRoundTrip, w.ProbeRoundTripNS)
	c.add(arrivalVisible, o.lag+o.visible)
	j := sort.Search(len(d.Slowest), func(j int) bool { return d.Slowest[j].VisibilityNS < o.visible })
	if j < diagnosticSamples {
		if len(d.Slowest) < diagnosticSamples {
			d.Slowest = append(d.Slowest, writePoint{})
		}
		copy(d.Slowest[j+1:], d.Slowest[j:])
		d.Slowest[j] = *d.previous
	}
}

// Seconds are grouped by due time, never by when a response completed.
type interval struct {
	First, Offered, Unserved, Verified, Errors, Timeouts, Mismatches      int
	QueueFull, ExpiredAtRelease, ExpiredInQueue, StoppedWriter            int
	MaxReleaseLagNS, MaxScheduleLagNS, MaxResponseNS                      int64
	ScheduleLagNS, ReleaseLagNS, QueueWaitNS, ArrivalToResponseNS, CallNS *quantiles
	ScheduleOver5ms, ScheduleOver50ms, ResponseOver50ms                   int
}

type readPoint struct {
	pair
	ReleaseLagNS, QueueWaitNS, DispatchNS, RoundTripNS, DecodeNS int64
	Historical                                                   bool
}

type readInterval struct {
	CPU cpuSummary
	interval
	DispatchSamples, HistoricalVerified                                 int
	MeanGoNS, MeanRustNS, MeanDispatchNS, MeanRoundTripNS, MeanDecodeNS int64
	MeanHistoricalRustNS, MeanCurrentRustNS                             int64
	PairedRustNS                                                        *quantiles
	SlowestCall, SlowestResponse                                        *readPoint
	Runtime                                                             *runtimeDelta
}

type writeInterval struct {
	interval
	VisibilityNS, ArrivalToVisibleNS, CommitRustNS, ProbeGoNS, ProbeRustNS *quantiles
	Probes                                                                 int
}

func (b *readInterval) observe(o *observation) {
	if !o.started || o.err != nil {
		return
	}
	if t := o.timing.Trace; t.ID != 0 && t.ID == o.pair.RequestID<<1 {
		b.CPU.observe(o.pair.RustNS, t.RustCPUNS)
	}
	b.MeanGoNS += o.ns
	b.MeanRustNS += o.pair.RustNS
	b.MeanRoundTripNS += int64(o.timing.RoundTrip)
	b.MeanDecodeNS += int64(o.timing.Decode)
	if o.timing.Dispatch >= 0 {
		b.DispatchSamples++
		b.MeanDispatchNS += int64(o.timing.Dispatch)
	}
	if o.historical {
		b.HistoricalVerified++
		b.MeanHistoricalRustNS += o.pair.RustNS
	} else {
		b.MeanCurrentRustNS += o.pair.RustNS
	}
	point := func() *readPoint {
		return &readPoint{o.pair, o.release, o.lag - o.release, int64(o.timing.Dispatch), int64(o.timing.RoundTrip), int64(o.timing.Decode), o.historical}
	}
	if p := b.SlowestCall; p == nil || o.ns > p.GoNS {
		b.SlowestCall = point()
	}
	if p := b.SlowestResponse; p == nil || o.ns+o.lag > p.GoNS+p.ReleaseLagNS+p.QueueWaitNS {
		b.SlowestResponse = point()
	}
}

func (b *readInterval) means() {
	if n := int64(b.Verified); n > 0 {
		b.MeanGoNS /= n
		b.MeanRustNS /= n
		b.MeanRoundTripNS /= n
		b.MeanDecodeNS /= n
	}
	if b.DispatchSamples > 0 {
		b.MeanDispatchNS /= int64(b.DispatchSamples)
	}
	if b.HistoricalVerified > 0 {
		b.MeanHistoricalRustNS /= int64(b.HistoricalVerified)
	}
	if n := b.Verified - b.HistoricalVerified; n > 0 {
		b.MeanCurrentRustNS /= int64(n)
	}
}

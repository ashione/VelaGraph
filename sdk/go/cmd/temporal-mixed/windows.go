package main

import (
	"fmt"
	"os"
	"time"
)

// Only the reducer owns these fields. The phase cap of one hour bounds
// compact interval summaries to 3600 per stream, independent of the rate.
type reducer struct {
	duration      time.Duration
	rate          int
	reads         bool
	total         summary
	writes        writeTracker
	misses        []traceMiss
	readSeconds   []readInterval
	updateSeconds []writeInterval
	cols          columns
	ranks         rankStore
	done          chan struct{}
	err           error
	runtime       runtimeSampler
}

func (s *stream) reduce(duration time.Duration, reads bool, start time.Time, progress bool) *reducer {
	a := &reducer{duration: duration, rate: s.rate, reads: reads, done: make(chan struct{})}
	if reads {
		a.runtime.sample(start)
	}
	go func() {
		defer close(a.done)
		for w := range s.pending {
			<-w.ready
			a.consume(w, start)
			s.free <- w
			if progress && (a.total.Offered%(10*s.rate) == 0 || a.total.Offered == s.count) {
				stream := "writes"
				if reads {
					stream = "reads"
				}
				fmt.Fprintf(os.Stderr, "%.1fs %s offered=%d failed=%d unserved=%d max_lag_ms=%.3f stats_error=%v\n",
					time.Since(start).Seconds(), stream, a.total.Offered, a.total.Offered-a.total.Successful,
					a.total.Unserved, float64(a.total.Schedule.MaxScheduleLagNS)/1e6, a.err)
			}
		}
	}()
	return a
}

func (a *reducer) consume(w *sampleWindow, start time.Time) {
	s := &a.total
	before := *s
	b := interval{First: w.first, Offered: len(w.samples)}
	var r readInterval
	if a.reads && !start.IsZero() {
		r.Runtime = a.runtime.sample(start)
	}
	for k := range a.cols {
		a.cols[k] = a.cols[k][:0]
	}
	for j := range w.samples {
		i := w.first + j
		due := time.Duration(i) * time.Second / time.Duration(a.rate)
		o := &w.samples[j]
		s.observe(o, &a.cols, a.reads, a.rate, due, a.duration)
		if !o.started {
			a.miss(i, due, o)
		}
		if a.reads {
			r.observe(o)
		} else {
			a.writes.observe(i, due, o, &a.cols)
		}
		b.MaxReleaseLagNS = max(b.MaxReleaseLagNS, o.release)
		if o.started {
			b.MaxScheduleLagNS = max(b.MaxScheduleLagNS, o.lag)
			b.MaxResponseNS = max(b.MaxResponseNS, o.lag+o.ns)
			if o.lag > int64(5*time.Millisecond) {
				b.ScheduleOver5ms++
			}
			if o.lag > int64(50*time.Millisecond) {
				b.ScheduleOver50ms++
			}
			if o.lag+o.ns > int64(50*time.Millisecond) {
				b.ResponseOver50ms++
			}
		}
	}
	b.Unserved = s.Unserved - before.Unserved
	b.Verified = s.Successful - before.Successful
	b.Errors = s.Errors - before.Errors
	b.Timeouts = s.Timeouts - before.Timeouts
	b.Mismatches = s.Mismatches - before.Mismatches
	b.QueueFull = s.Schedule.QueueFull - before.Schedule.QueueFull
	b.ExpiredInQueue = s.Schedule.ExpiredInQueue - before.Schedule.ExpiredInQueue
	b.ExpiredAtRelease = s.Schedule.ExpiredAtRelease - before.Schedule.ExpiredAtRelease
	b.StoppedWriter = s.Schedule.StoppedWriter - before.Schedule.StoppedWriter
	var q [columnCount]*quantiles
	for k, xs := range a.cols {
		if len(xs) == 0 {
			continue
		}
		q[k] = percentiles(xs)
		if a.err == nil {
			a.err = a.ranks.add(k, xs)
		}
	}
	b.ScheduleLagNS, b.ReleaseLagNS, b.QueueWaitNS = q[scheduleLag], q[releaseLag], q[queueWait]
	b.ArrivalToResponseNS, b.CallNS = q[response], q[callTime]
	if a.reads {
		r.interval = b
		r.means()
		r.PairedRustNS = q[pairedRust]
		a.readSeconds = append(a.readSeconds, r)
	} else {
		a.updateSeconds = append(a.updateSeconds, writeInterval{interval: b, VisibilityNS: q[visibility],
			ArrivalToVisibleNS: q[arrivalVisible], CommitRustNS: q[commitRust], ProbeGoNS: q[probeGo],
			ProbeRustNS: q[probeRust], Probes: s.VisibilityProbes - before.VisibilityProbes})
	}
}

// Rank extraction runs only after both producers have stopped and the last
// response and independent verification have completed. No per-window drain.
func (a *reducer) finish(s *stream, elapsed time.Duration) error {
	<-a.done
	t, d := &a.total, &a.writes.updateDiagnostics
	t.Schedule.Slots, t.Schedule.PeakQueued = cap(s.jobs), s.peakQueued
	t.rates(a.duration, elapsed)
	if t.Offered != s.count {
		return fmt.Errorf("recorded %d of %d arrivals", t.Offered, s.count)
	}
	if a.err != nil {
		return a.err
	}
	fields := [columnCount]**quantiles{
		releaseLag: &t.ReleaseLagNS, queueWait: &t.QueueWaitNS, response: &t.ArrivalToResponseNS,
		callTime: &t.CallNS, scheduleLag: &t.ScheduleLagNS, firstLag: &t.Schedule.FirstQuarterLagNS, lastLag: &t.Schedule.LastQuarterLagNS,
		encodeTime: &t.EncodeNS, roundTrip: &t.RoundTripNS, decodeTime: &t.DecodeNS, verifyTime: &t.VerifyNS,
		pairedGo: &t.PairedGoNS, pairedRust: &t.PairedRustNS, difference: &t.PairedDifferenceNS, visibility: &t.VisibilityNS,
		commitRust: &d.CommitRustNS, commitDispatch: &d.CommitDispatchNS, commitRoundTrip: &d.CommitRoundTripNS,
		probeGo: &d.ProbeGoNS, probeRust: &d.ProbeRustNS, probeDispatch: &d.ProbeDispatchNS,
		probeRoundTrip: &d.ProbeRoundTripNS, arrivalVisible: &d.ArrivalToVisibleNS,
	}
	for k, field := range fields {
		q, err := a.ranks.finish(k)
		if err != nil {
			return err
		}
		*field = q
	}
	return nil
}

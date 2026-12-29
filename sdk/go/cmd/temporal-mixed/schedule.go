package main

import (
	"time"

	vg "github.com/ashione/VelaGraph/sdk/go"
)

// Keep offering at absolute times even when the worker pool is busy.
// QueueWindow=0 reproduces the original slots and no age check.
type job struct {
	i             int
	due, released time.Time
	query         vg.TemporalRead
}

type stream struct {
	jobs    chan job
	samples []observation
	rate    int
	window  time.Duration
	// Written only by the producer, read after all goroutines join.
	peakQueued int
}

func newStream(rate, workers int, duration, window time.Duration) *stream {
	slots := max(2*workers, arrivals(rate, window))
	return &stream{jobs: make(chan job, slots), samples: make([]observation, arrivals(rate, duration)), rate: rate, window: window}
}

type rejection uint8

const (
	accepted rejection = iota
	full
	expiredAtRelease
	expiredInQueue
	stoppedWriter
)

func (s *stream) expired(j job, now time.Time) bool {
	return s.window > 0 && now.Sub(j.due) >= s.window
}

func (s *stream) offer(j job) {
	why := full
	if s.expired(j, j.released) {
		why = expiredAtRelease
	} else {
		select {
		case s.jobs <- j:
			s.peakQueued = max(s.peakQueued, len(s.jobs))
			return
		default:
			// An unsuccessful nonblocking send observed a saturated queue.
			s.peakQueued = cap(s.jobs)
		}
	}
	s.samples[j.i] = observation{release: j.released.Sub(j.due).Nanoseconds(), rejected: why}
}

func (s *stream) produce(start time.Time, query func(int) vg.TemporalRead) {
	defer close(s.jobs)
	for i := range s.samples {
		j := job{i: i, due: start.Add(time.Duration(i) * time.Second / time.Duration(s.rate))}
		if query != nil {
			j.query = query(i)
		}
		time.Sleep(time.Until(j.due))
		j.released = time.Now()
		s.offer(j)
	}
}

func (s *stream) record(j job, now time.Time, run func() observation) {
	var o observation
	if s.expired(j, now) {
		o.rejected = expiredInQueue
	} else {
		o = run()
	}
	o.release = j.released.Sub(j.due).Nanoseconds()
	s.samples[j.i] = o
}

// Summarize after drain. Count missed arrivals against the same absolute
// schedule as completed requests, even when the producer itself was late.
type scheduleStats struct {
	Slots, PeakQueued                                                           int
	QueueFull, FullWhileBehind, ExpiredAtRelease, ExpiredInQueue, StoppedWriter int
	CompletedAfterWindow                                                        int
	MaxReleaseLagNS, MaxScheduleLagNS                                           int64
	FirstQuarterLagNS, LastQuarterLagNS                                         *quantiles
}

func (s *stream) scheduleStats(duration time.Duration) scheduleStats {
	out := scheduleStats{Slots: cap(s.jobs), PeakQueued: s.peakQueued}
	var first, last []int64
	for i, o := range s.samples {
		out.MaxReleaseLagNS = max(out.MaxReleaseLagNS, o.release)
		switch o.rejected {
		case full:
			out.QueueFull++
			if o.release*int64(s.rate) >= int64(time.Second) {
				out.FullWhileBehind++
			}
		case expiredAtRelease:
			out.ExpiredAtRelease++
		case expiredInQueue:
			out.ExpiredInQueue++
		case stoppedWriter:
			out.StoppedWriter++
		}
		if !o.started {
			continue
		}
		out.MaxScheduleLagNS = max(out.MaxScheduleLagNS, o.lag)
		due := time.Duration(i) * time.Second / time.Duration(s.rate)
		if due < duration/4 {
			first = append(first, o.lag)
		}
		if due >= 3*duration/4 {
			last = append(last, o.lag)
		}
		if o.err == nil && due+time.Duration(o.lag+max(o.ns, o.visible)) > duration {
			out.CompletedAfterWindow++
		}
	}
	out.FirstQuarterLagNS = percentiles(first)
	out.LastQuarterLagNS = percentiles(last)
	return out
}

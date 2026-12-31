package main

import (
	"sync/atomic"
	"time"

	vg "github.com/ashione/VelaGraph/sdk/go"
)

// Keep offering at absolute times even when the worker pool is busy.
// QueueWindow=0 reproduces the original slots and no age check.
type job struct {
	i             int
	due, released time.Time
	query         vg.TemporalRead
	frame         *sampleWindow
}

// A job keeps its scheduled window even across a late pickup, SDK timeout,
// or out-of-order completion. Each slot has one writer. The last writer
// publishes the entire window, including every rejection, to the reducer.
type sampleWindow struct {
	first     int
	samples   []observation
	remaining atomic.Int32
	ready     chan struct{}
}

func (w *sampleWindow) reset(first, count int) {
	w.first = first
	w.samples = w.samples[:count]
	w.remaining.Store(int32(count))
}

func (w *sampleWindow) save(i int, o observation) {
	w.samples[i-w.first] = o
	if w.remaining.Add(-1) == 0 {
		w.ready <- struct{}{}
	}
}

// This pool contains result slots only. It never holds a job for dispatch.
const windowPool = 4

type stream struct {
	jobs          chan job
	count, rate   int
	window        time.Duration
	current       *sampleWindow
	free, pending chan *sampleWindow
	// Written only by the producer, read after all goroutines join.
	peakQueued, statsStalls int
}

func newStream(rate, workers int, duration, window time.Duration) *stream {
	slots := max(2*workers, arrivals(rate, window))
	s := &stream{jobs: make(chan job, slots), count: arrivals(rate, duration), rate: rate, window: window,
		free: make(chan *sampleWindow, windowPool), pending: make(chan *sampleWindow, windowPool)}
	for k := 0; k < windowPool && (k == 0 || k*rate < s.count); k++ {
		w := &sampleWindow{samples: make([]observation, min(rate, s.count)), ready: make(chan struct{}, 1)}
		if k == 0 {
			s.current = w
			w.reset(0, len(w.samples))
		} else {
			s.free <- w
		}
	}
	return s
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
	j.frame = s.current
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
	j.frame.save(j.i, observation{release: j.released.Sub(j.due).Nanoseconds(), rejected: why})
}

func (s *stream) produce(start time.Time, query func(int) vg.TemporalRead) {
	defer close(s.jobs)
	defer close(s.pending)
	for i := 0; i < s.count; i++ {
		if i%s.rate == 0 {
			if i > 0 {
				select {
				case s.current = <-s.free:
				default:
					// Never overwrite a delayed window or move the clock.
					// Preserve all counts but disqualify this run.
					s.statsStalls++
					s.current = <-s.free
				}
				s.current.reset(i, min(s.rate, s.count-i))
			}
			s.pending <- s.current
		}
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
	o.pickup = int64(now.Sub(j.due))
	o.release = j.released.Sub(j.due).Nanoseconds()
	j.frame.save(j.i, o)
}

// Aggregate in scheduled order. Count missed arrivals against the same absolute
// schedule as completed requests, even when the producer itself was late.
type scheduleStats struct {
	Slots, PeakQueued                                                           int
	QueueFull, FullWhileBehind, ExpiredAtRelease, ExpiredInQueue, StoppedWriter int
	CompletedAfterWindow                                                        int
	MaxReleaseLagNS, MaxScheduleLagNS                                           int64
	FirstQuarterLagNS, LastQuarterLagNS                                         *quantiles
}

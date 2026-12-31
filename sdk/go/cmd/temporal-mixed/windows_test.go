package main

import (
	"testing"
	"time"
)

// Feed deterministic observations into the same reducer as the live driver.
func testStats(t *testing.T, s *stream, duration time.Duration, reads bool) *reducer {
	t.Helper()
	a := &reducer{duration: duration, rate: s.rate, reads: reads, done: make(chan struct{})}
	xs := s.current.samples
	for i := 0; i < len(xs); i += s.rate {
		a.consume(&sampleWindow{first: i, samples: xs[i:min(i+s.rate, len(xs))]}, time.Time{})
	}
	close(a.done)
	defer a.ranks.close()
	if err := a.finish(s, duration); err != nil {
		t.Fatal(err)
	}
	return a
}

func testSummary(t *testing.T, samples []observation, duration, elapsed time.Duration, reads bool) summary {
	t.Helper()
	s := newStream(len(samples), 1, time.Second, 0)
	s.current.samples = samples
	for i := range samples {
		if !reads && samples[i].started && samples[i].err == nil && samples[i].write == nil {
			samples[i].write = &writeSpan{}
		}
	}
	r := testStats(t, s, duration, reads).total
	r.rates(duration, elapsed)
	return r
}

// Deliberately complete a later window before the first one. Jobs retain
// their own slots and the reducer must keep request order, not finish order.
func TestWindowReuseAndGlobalRanks(t *testing.T) {
	const rate = 10
	const duration = 10500 * time.Millisecond
	s := newStream(rate, 2, duration, 250*time.Millisecond)
	a := s.reduce(duration, true, time.Now(), false)
	defer a.ranks.close()
	var last <-chan struct{}
	var finishFirst func()
	var expected []int64
	for i := 0; i < s.count; i += rate {
		w := s.current
		if i > 0 {
			w = <-s.free
			w.reset(i, min(rate, s.count-i))
		}
		s.pending <- w
		put := func() {
			for j := len(w.samples) - 1; j >= 0; j-- {
				k := i + j
				lag := int64(k + 1)
				w.save(k, observation{started: true, checked: true, lag: lag, ns: 1, historical: k%2 == 0,
					pair: pair{RequestID: uint64(k + 1), GoNS: 1, RustNS: 2, DifferenceNS: -1}})
			}
		}
		if i == 0 {
			finishFirst = put
			continue
		}
		done := make(chan struct{})
		go func() { put(); close(done) }()
		last = done
		if i == rate {
			<-last
			finishFirst()
		}
	}
	close(s.pending)
	<-last
	if err := a.finish(s, duration); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < s.count; i++ {
		expected = append(expected, int64(i+1))
	}
	r := a.total
	if len(a.readSeconds) != 11 || a.readSeconds[10].Offered != 5 || a.readSeconds[10].HistoricalVerified != 3 ||
		*r.ScheduleLagNS != *percentiles(expected) || r.PairedDifferenceNS.P99 != -1 ||
		r.Schedule.FirstQuarterLagNS.N != 27 || r.Schedule.LastQuarterLagNS.N != 26 ||
		r.Schedule.LastQuarterLagNS.P50 != 92 || r.Failed != 0 || r.Checked != s.count ||
		len(r.FirstPairs) != 16 || r.FirstPairs[15].RequestID != 16 || len(s.free) != windowPool {
		t.Fatalf("incorrect cross-window summary %+v", r)
	}
}

func TestWriterMissSpansScheduledSeconds(t *testing.T) {
	s := newStream(2, 1, 2*time.Second, 250*time.Millisecond)
	ok := observation{started: true, ack: true, checked: true, probe: true, ns: 10, visible: 15, write: &writeSpan{ProbeGoNS: 5}}
	s.current.samples = []observation{ok, {rejected: full}, {rejected: expiredInQueue}, ok}
	a := testStats(t, s, 2*time.Second, false)
	d := a.writes
	if d.MissedRuns != 1 || d.FirstMisses[0].Count != 2 || d.FirstMisses[0].Previous.Index != 0 ||
		a.total.Failed != 2 || a.total.VisibilityNS.N != 2 || a.updateSeconds[1].ExpiredInQueue != 1 ||
		a.updateSeconds[0].QueueFull != 1 || a.updateSeconds[1].Probes != 1 || d.Slowest[1].Index != 3 {
		t.Fatalf("broken missed run %+v", d)
	}
}

package main

import (
	"context"
	"errors"
	"net"
	"slices"
	"time"
)

type quantiles struct {
	N             int
	P50, P95, P99 int64
}

func percentiles(xs []int64) *quantiles {
	if len(xs) == 0 {
		return nil
	}
	slices.Sort(xs)
	rank := func(p int) int64 { return xs[(int64(len(xs))*int64(p)+99)/100-1] }
	return &quantiles{len(xs), rank(50), rank(95), rank(99)}
}

// Sums over the same verified reads. Rust execution is nested inside
// RoundTrip. Concurrent durations overlap, so these are not CPU times.
type readTotals struct {
	GoNS, RustNS, EncodeNS, RoundTripNS, DecodeNS, VerifyNS int64
}
type summary struct {
	ReadTotals                                                                              readTotals
	Schedule                                                                                scheduleStats
	ReleaseLagNS, QueueWaitNS, ArrivalToResponseNS                                          *quantiles
	EncodeNS, RoundTripNS, DecodeNS, VerifyNS                                               *quantiles
	Offered, Attempted, Successful, Failed, Unserved, Errors, Timeouts, Mismatches, Checked int
	Filtered, Historical, CommitsAcknowledged, VisibilityProbes                             int
	OfferedPerS, AchievedPerS, FailureRate                                                  float64
	FirstFailure                                                                            string `json:",omitempty"`
	CallNS, ScheduleLagNS                                                                   *quantiles
	PairedGoNS, PairedRustNS, PairedDifferenceNS                                            *quantiles
	VisibilityNS                                                                            *quantiles
	FirstPairs                                                                              []pair `json:",omitempty"`
}

// Column numbers are internal to a single stream. Each column is sorted
// once per second, used for local quantiles and saved for exact phase ranks.
const (
	releaseLag = iota
	queueWait
	response
	callTime
	scheduleLag
	firstLag
	lastLag
	encodeTime
	roundTrip
	decodeTime
	verifyTime
	pairedGo
	pairedRust
	difference
	visibility
	commitRust
	commitDispatch
	commitRoundTrip
	probeGo
	probeRust
	probeDispatch
	probeRoundTrip
	arrivalVisible
	columnCount
)

type columns [columnCount][]int64

func (c *columns) add(k int, v int64) {
	c[k] = append(c[k], v)
}

func (s *summary) observe(o *observation, c *columns, reads bool, rate int, due, duration time.Duration) {
	s.Offered++
	c.add(releaseLag, o.release)
	a := &s.Schedule
	a.MaxReleaseLagNS = max(a.MaxReleaseLagNS, o.release)
	switch o.rejected {
	case full:
		a.QueueFull++
		if o.release*int64(rate) >= int64(time.Second) {
			a.FullWhileBehind++
		}
	case expiredAtRelease:
		a.ExpiredAtRelease++
	case expiredInQueue:
		a.ExpiredInQueue++
	case stoppedWriter:
		a.StoppedWriter++
	}
	if !o.started {
		s.Unserved++
		return
	}
	a.MaxScheduleLagNS = max(a.MaxScheduleLagNS, o.lag)
	if due < duration/4 {
		c.add(firstLag, o.lag)
	}
	if due >= 3*duration/4 {
		c.add(lastLag, o.lag)
	}
	if o.err == nil && due+time.Duration(o.lag+max(o.ns, o.visible)) > duration {
		a.CompletedAfterWindow++
	}
	s.Attempted++
	c.add(callTime, o.ns)
	c.add(scheduleLag, o.lag)
	c.add(queueWait, o.lag-o.release)
	c.add(response, o.lag+o.ns)
	if o.checked {
		s.Checked++
	}
	if o.filtered {
		s.Filtered++
	}
	if o.historical {
		s.Historical++
	}
	if o.ack {
		s.CommitsAcknowledged++
	}
	if o.probe {
		s.VisibilityProbes++
	}
	if o.err != nil {
		if s.FirstFailure == "" {
			s.FirstFailure = o.err.Error()
		}
		var n net.Error
		switch {
		case o.mismatch:
			s.Mismatches++
		case errors.Is(o.err, context.DeadlineExceeded) || (errors.As(o.err, &n) && n.Timeout()):
			s.Timeouts++
		default:
			s.Errors++
		}
		return
	}
	s.Successful++
	if !reads {
		c.add(visibility, o.visible)
		return
	}
	c.add(encodeTime, int64(o.timing.Encode))
	c.add(roundTrip, int64(o.timing.RoundTrip))
	c.add(decodeTime, int64(o.timing.Decode))
	c.add(verifyTime, o.verify)
	p := o.pair
	s.ReadTotals.GoNS += p.GoNS
	s.ReadTotals.RustNS += p.RustNS
	s.ReadTotals.DecodeNS += int64(o.timing.Decode)
	s.ReadTotals.RoundTripNS += int64(o.timing.RoundTrip)
	s.ReadTotals.EncodeNS += int64(o.timing.Encode)
	s.ReadTotals.VerifyNS += o.verify
	c.add(pairedGo, p.GoNS)
	c.add(pairedRust, p.RustNS)
	c.add(difference, p.DifferenceNS)
	if len(s.FirstPairs) < 16 {
		s.FirstPairs = append(s.FirstPairs, p)
	}
}

func (s *summary) rates(duration, elapsed time.Duration) {
	s.Failed = s.Offered - s.Successful
	if s.Offered > 0 {
		s.FailureRate = float64(s.Failed) / float64(s.Offered)
	}
	s.OfferedPerS = float64(s.Offered) / duration.Seconds()
	s.AchievedPerS = float64(s.Successful) / elapsed.Seconds()
}

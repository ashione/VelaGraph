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
	rank := func(p int) int64 { return xs[(len(xs)*p+99)/100-1] }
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

func summarize(samples []observation, window, elapsed time.Duration, reads bool) summary {
	s := summary{Offered: len(samples)}
	var calls, lag, goNS, rustNS, diffs, visible []int64
	var release, queue, arrival, encode, roundTrip, decode, verify []int64
	for _, o := range samples {
		release = append(release, o.release)
		if !o.started {
			s.Unserved++
			continue
		}
		s.Attempted++
		calls = append(calls, o.ns)
		lag = append(lag, o.lag)
		queue = append(queue, o.lag-o.release)
		arrival = append(arrival, o.lag+o.ns)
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
			continue
		}
		s.Successful++
		if reads {
			encode = append(encode, o.timing.Encode.Nanoseconds())
			roundTrip = append(roundTrip, o.timing.RoundTrip.Nanoseconds())
			decode = append(decode, o.timing.Decode.Nanoseconds())
			verify = append(verify, o.verify)
			p := o.pair
			s.ReadTotals.GoNS += p.GoNS
			s.ReadTotals.RustNS += p.RustNS
			s.ReadTotals.DecodeNS += o.timing.Decode.Nanoseconds()
			s.ReadTotals.RoundTripNS += o.timing.RoundTrip.Nanoseconds()
			s.ReadTotals.EncodeNS += o.timing.Encode.Nanoseconds()
			s.ReadTotals.VerifyNS += o.verify
			goNS = append(goNS, p.GoNS)
			rustNS = append(rustNS, p.RustNS)
			diffs = append(diffs, p.DifferenceNS)
			if len(s.FirstPairs) < 16 {
				s.FirstPairs = append(s.FirstPairs, *p)
			}
		} else {
			visible = append(visible, o.visible)
		}
	}
	s.Failed = s.Offered - s.Successful
	if s.Offered > 0 {
		s.FailureRate = float64(s.Failed) / float64(s.Offered)
	}
	s.OfferedPerS = float64(s.Offered) / window.Seconds()
	s.AchievedPerS = float64(s.Successful) / elapsed.Seconds()
	s.CallNS, s.ScheduleLagNS = percentiles(calls), percentiles(lag)
	s.PairedGoNS, s.PairedRustNS, s.PairedDifferenceNS = percentiles(goNS), percentiles(rustNS), percentiles(diffs)
	s.VisibilityNS = percentiles(visible)
	s.ReleaseLagNS, s.QueueWaitNS, s.ArrivalToResponseNS = percentiles(release), percentiles(queue), percentiles(arrival)
	s.EncodeNS, s.RoundTripNS, s.DecodeNS, s.VerifyNS = percentiles(encode), percentiles(roundTrip), percentiles(decode), percentiles(verify)
	return s
}

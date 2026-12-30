package main

import "time"

const heartbeatPeriod = 5 * time.Millisecond

// One maximum per second, indexed by the monotonic end of the gap.
// Unix time is only an alignment anchor. Empty seconds remain zero when
// a stall spans them. Drain and the final wake belong to the last bucket.
type heartbeatGap struct {
	GapNS, EndUnixNS int64
}

func (s *traceSession) recordHeartbeat(start, prev, end time.Time) {
	if len(s.heartbeat) == 0 || !end.After(prev) {
		return
	}
	second := min(int(end.Sub(start)/time.Second), len(s.heartbeat)-1)
	gap := end.Sub(prev).Nanoseconds()
	if gap > s.heartbeat[second].GapNS {
		s.heartbeat[second] = heartbeatGap{GapNS: gap, EndUnixNS: end.UnixNano()}
	}
}

// Measure actual Go wakeups, independent of SDK calls and the reducer.
// A ticker can coalesce events and its timestamps refer to scheduled ticks.
// Sample time.Now after receipt instead. The caller joins this sole writer
// after measuring drain and before reading the report.
func (s *traceSession) startHeartbeat(start time.Time) func() {
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(heartbeatPeriod)
		defer ticker.Stop()
		prev := start
		for {
			select {
			case <-ticker.C:
				now := time.Now()
				s.recordHeartbeat(start, prev, now)
				prev = now
			case <-stop:
				// Capture a delayed wake even if no more ticks are processed.
				s.recordHeartbeat(start, prev, time.Now())
				return
			}
		}
	}()
	return func() {
		close(stop)
		<-done
	}
}

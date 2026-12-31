package main

import (
	"sort"
	"time"

	vg "github.com/ashione/VelaGraph/sdk/go"
)

// A worker owns its connection, pending receipt and samples. No cross-worker
// lock, export goroutine or extra request participates in the measurement.
// Even tokens identify reads and probes, odd tokens identify commits.
const (
	traceRead = iota
	traceCommit
	traceProbe
	traceKinds
)

var traceNames = [traceKinds]string{"read", "commit", "probe"}

type tracePoint struct {
	RustCPUNS                                                      int64
	Commit                                                         *vg.TemporalCommitTrace
	Kind                                                           string
	Worker                                                         int
	ID, RequestID, Version                                         uint64
	DueNS, ReleaseLagNS, QueueNS, StartLagNS, GoNS                 int64
	HTTPStartUnixNS, RustStartUnixNS, RustHandlerNS                int64
	EncodeNS, RoundTripNS, DecodeNS                                int64
	GetConnNS, WriteNS, FirstByteNS, DownloadNS                    int64
	DispatchNS, RustNS, RustParseNS, RustSerializeNS, RustResumeNS int64
	ToWriteNS, SendNS                                              int64
	ServerID, ReceiptID                                            uint64
	Reused, Historical                                             bool
}

// Sums use one population with every stage present. Missing receipts,
// unavailable hooks and failures remain visible in the counts.
type traceCount struct {
	Calls, Succeeded, ServerMatched, HTTPComplete, Receipts, Complete, WrongReceipt    int
	GoNS, EncodeNS, RoundTripNS, GetConnNS, WriteNS, FirstByteNS, DownloadNS, DecodeNS int64
	DispatchNS, RustNS, RustParseNS, RustSerializeNS, RustResumeNS, ToWriteNS, SendNS  int64
}

type traceLane struct {
	cpu                         cpuSummary
	profile                     *commitProfile
	worker                      int
	kind                        string
	seconds                     []tracePoint
	counts                      traceCount
	longestSend, longestArrival tracePoint
}

type traceWorker struct {
	rate    int
	lanes   [traceKinds]*traceLane
	pending tracePoint
	last    *traceLane
}

type traceSession struct {
	workers   []*traceWorker
	heartbeat []heartbeatGap
}

func newTraceSession(c config, duration time.Duration) *traceSession {
	seconds := arrivals(1, duration)
	t := &traceSession{heartbeat: make([]heartbeatGap, seconds)}
	for i := 0; i <= c.Concurrency; i++ {
		w := &traceWorker{rate: c.ReadRate}
		if i == c.Concurrency {
			w.rate = c.UpdateRate
		}
		for k := 0; k < traceKinds; k++ {
			if (k == traceRead) == (i < c.Concurrency) && w.rate > 0 {
				w.lanes[k] = &traceLane{worker: i, kind: traceNames[k], seconds: make([]tracePoint, seconds)}
				if k == traceCommit {
					w.lanes[k].profile = &commitProfile{}
				}
			}
		}
		t.workers = append(t.workers, w)
	}
	return t
}

func (s *traceSession) worker(i int) *traceWorker {
	if s == nil {
		return nil
	}
	return s.workers[i]
}

// The kernel cannot report completion in the response being sent. The next
// request on the same HTTP/1 connection carries a receipt for the previous
// token. Never borrow a timing across a retry, a different token or a gap.
func (w *traceWorker) flush(next vg.TemporalHTTPTrace) {
	if w.last == nil {
		return
	}
	p, l := w.pending, w.last
	w.last = nil
	c := &l.counts
	httpOK := p.GetConnNS >= 0 && p.WriteNS >= 0 && p.FirstByteNS >= 0 && p.DownloadNS >= 0
	if httpOK {
		c.HTTPComplete++
	}
	if p.ID == p.ServerID {
		c.ServerMatched++
		if next.PreviousID == p.ID && next.ToWriteNS >= 0 && next.SendNS >= 0 {
			p.ReceiptID = next.PreviousID
			p.ToWriteNS, p.SendNS = next.ToWriteNS, next.SendNS
			c.Receipts++
			if l.longestSend.ID == 0 || p.SendNS > l.longestSend.SendNS {
				l.longestSend = p
			}
		} else if next.PreviousID != 0 {
			c.WrongReceipt++
		}
	}
	if p.ID == p.ServerID {
		l.cpu.observe(p.RustNS, p.RustCPUNS)
		if l.profile != nil {
			l.profile.observe(&p)
		}
	}
	if httpOK && p.ReceiptID == p.ID && p.DispatchNS >= 0 && p.RustNS >= 0 &&
		p.RustParseNS >= 0 && p.RustSerializeNS >= 0 && p.RustResumeNS >= 0 {
		c.Complete++
		c.GoNS += p.GoNS
		c.EncodeNS += p.EncodeNS
		c.RoundTripNS += p.RoundTripNS
		c.GetConnNS += p.GetConnNS
		c.WriteNS += p.WriteNS
		c.FirstByteNS += p.FirstByteNS
		c.DownloadNS += p.DownloadNS
		c.DecodeNS += p.DecodeNS
		c.DispatchNS += p.DispatchNS
		c.RustNS += p.RustNS
		c.RustParseNS += p.RustParseNS
		c.RustSerializeNS += p.RustSerializeNS
		c.RustResumeNS += p.RustResumeNS
		c.ToWriteNS += p.ToWriteNS
		c.SendNS += p.SendNS
	}
	b := &l.seconds[p.DueNS/int64(time.Second)]
	if b.ID == 0 || p.GoNS > b.GoNS {
		*b = p
	}
	if p.StartLagNS+p.GoNS > l.longestArrival.StartLagNS+l.longestArrival.GoNS {
		l.longestArrival = p
	}
}

// StartLagNS is from due time to this SDK call. For probes it includes
// the preceding commit. QueueNS ends at worker pickup, before SDK setup.
func (w *traceWorker) observe(kind int, j job, pickup time.Time, id, version uint64, lag, elapsed, rust int64, t vg.TemporalCallTiming, historical bool, err error) {
	if w == nil {
		return
	}
	h := t.Trace
	w.flush(h)
	l := w.lanes[kind]
	l.counts.Calls++
	if err != nil {
		return
	}
	l.counts.Succeeded++
	token := id << 1
	if kind == traceCommit {
		token++
	}
	w.pending = tracePoint{Kind: traceNames[kind], Worker: l.worker, ID: token, RequestID: id, Version: version,
		DueNS: int64(j.i) * int64(time.Second) / int64(w.rate), ReleaseLagNS: int64(j.released.Sub(j.due)), QueueNS: int64(pickup.Sub(j.released)),
		StartLagNS: lag, GoNS: elapsed, EncodeNS: int64(t.Encode), RoundTripNS: int64(t.RoundTrip), DecodeNS: int64(t.Decode),
		RustCPUNS: h.RustCPUNS, Commit: h.Commit,
		HTTPStartUnixNS: h.HTTPStartUnixNS, RustStartUnixNS: h.RustStartUnixNS, RustHandlerNS: h.RustHandlerNS,
		GetConnNS: h.GetConnNS, WriteNS: h.WriteNS, FirstByteNS: h.FirstByteNS, DownloadNS: h.DownloadNS,
		DispatchNS: int64(t.Dispatch), RustNS: rust, RustParseNS: h.RustParseNS, RustSerializeNS: h.RustSerializeNS,
		RustResumeNS: h.RustResumeNS, ToWriteNS: -1, SendNS: -1, ServerID: h.ID, Reused: h.Reused, Historical: historical}
	w.last = l
}

type traceMiss struct {
	Kind                             string
	RequestID                        uint64
	DueNS, ReleaseLagNS, PickupLagNS int64
	Reason                           string
}

const maxTraceMisses = 128

func (a *reducer) miss(i int, due time.Duration, o *observation) {
	if len(a.misses) >= maxTraceMisses {
		return
	}
	kind := "read"
	if !a.reads {
		kind = "commit"
	}
	r := traceMiss{Kind: kind, RequestID: uint64(i + 1), DueNS: int64(due), ReleaseLagNS: o.release, PickupLagNS: -1}
	switch o.rejected {
	case full:
		r.Reason = "full"
	case expiredAtRelease:
		r.Reason = "expired-at-release"
	case expiredInQueue:
		r.Reason = "expired-in-queue"
		r.PickupLagNS = o.pickup
	case stoppedWriter:
		r.Reason = "stopped"
		r.PickupLagNS = o.pickup
	}
	a.misses = append(a.misses, r)
}

type traceLaneReport struct {
	CPU                         cpuSummary
	CommitProfile               *commitProfileReport `json:",omitempty"`
	Worker                      int
	Kind                        string
	Counts                      traceCount
	LongestSend, LongestArrival tracePoint
	Samples                     []tracePoint
}
type traceReport struct {
	StartUnixNS       int64
	HeartbeatPeriodNS int64
	Heartbeat         []heartbeatGap
	Seconds           []int
	Lanes             []traceLaneReport
	FirstMisses       []traceMiss
}

// Choose a shared set of seconds after drain. Prioritize losses, then read
// p99. Add the worst SDK second per worker, plus first and last baselines.
// The retained sample is the slowest successful call of that kind in the
// scheduled second for that worker. This is diagnostic, not an estimator.
func (s *traceSession) report(start time.Time, offset uint64, r, u *reducer) traceReport {
	out := traceReport{StartUnixNS: start.UnixNano(), HeartbeatPeriodNS: int64(heartbeatPeriod), Heartbeat: s.heartbeat}
	for _, a := range []*reducer{r, u} {
		for _, x := range a.misses {
			x.RequestID += offset
			if a == u {
				x.RequestID += uint64(r.total.Offered)
			}
			out.FirstMisses = append(out.FirstMisses, x)
		}
	}
	n := len(r.readSeconds)
	selected := make([]bool, n)
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	severity := func(i int) (int, int64) {
		b := r.readSeconds[i]
		lost := b.Unserved
		if i < len(u.updateSeconds) {
			lost += u.updateSeconds[i].Unserved
		}
		q := b.ArrivalToResponseNS
		if q == nil {
			return lost, 0
		}
		return lost, q.P99
	}
	sort.SliceStable(order, func(i, j int) bool {
		x, a := severity(order[i])
		y, b := severity(order[j])
		return x > y || x == y && a > b
	})
	for _, i := range order[:min(n, 64)] {
		selected[i] = true
	}
	if n > 0 {
		selected[0], selected[n-1] = true, true
	}
	var lanes []*traceLane
	for _, w := range s.workers {
		w.flush(vg.TemporalHTTPTrace{})
		for _, l := range w.lanes {
			if l == nil {
				continue
			}
			lanes = append(lanes, l)
			worst := 0
			for i, p := range l.seconds {
				if p.GoNS > l.seconds[worst].GoNS {
					worst = i
				}
			}
			if n > 0 {
				selected[worst] = true
			}
		}
	}
	for i, yes := range selected {
		if yes {
			out.Seconds = append(out.Seconds, i)
		}
	}
	for _, l := range lanes {
		rep := traceLaneReport{CPU: l.cpu, CommitProfile: l.profile.report(), Worker: l.worker, Kind: l.kind, Counts: l.counts, LongestSend: l.longestSend, LongestArrival: l.longestArrival}
		for _, i := range out.Seconds {
			if p := l.seconds[i]; p.ID != 0 {
				rep.Samples = append(rep.Samples, p)
			}
		}
		out.Lanes = append(out.Lanes, rep)
	}
	return out
}

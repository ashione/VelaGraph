package main

import (
	"math"
	"testing"

	vg "github.com/ashione/VelaGraph/sdk/go"
)

func TestBoundedPhaseRanks(t *testing.T) {
	var h phaseHistogram
	h.add(-1, 4)
	if h.report().Count != 0 || h.upper(99) != -1 {
		t.Fatal("missing observation became a zero")
	}
	for i := 0; i <= 10000; i++ {
		h.add(int64(i), uint64(i+1))
	}
	r := h.report()
	if r.Count != 10001 || r.SumNS != 50005000 || r.MaxRequestID != 10001 || r.MaxNS != 10000 ||
		r.P50UpperNS < 5000 || r.P50UpperNS > 5000+5000/64 ||
		r.P99UpperNS < 9900 || r.P99UpperNS > 10000 {
		t.Fatal(r)
	}
	var largest phaseHistogram
	largest.add(math.MaxInt64, 1)
	if largest.upper(99) != math.MaxInt64 {
		t.Fatal("overflow at maximum duration")
	}
}

func TestCommitProfileNesting(t *testing.T) {
	var c commitProfile
	a := vg.TemporalCommitTrace{WallNS: [6]int64{1, 2, 3, 80, 30, 7}, CPUNS: [6]int64{0, 1, 2, 3, 4, 5}, WALSyncNS: 42, IndexLockNS: 5}
	p := tracePoint{ID: 7, RequestID: 3, RustNS: 130, Commit: &a}
	c.observe(&p)
	b := a
	b.WALSyncNS = -1
	b.CPUNS = [6]int64{-1, -1, -1, -1, -1, -1}
	p.Commit = &b
	p.ID, p.RequestID = 9, 4
	c.observe(&p)
	p.RustNS = 120
	c.observe(&p)
	p.RustNS = 130
	b.IndexLockNS = 31
	c.observe(&p)
	r := c.report()
	if r.Invalid != 2 || r.Wall["Other"].SumNS != 14 || r.Wall["WALSync"].Count != 1 ||
		r.Wall["WALSync"].SumNS != 42 || r.CPU["Write"].Count != 1 || r.Wall["Write"].SumNS != 160 ||
		r.Slowest["WALSync"].RequestID != 3 || r.Wall["IndexLock"].MaxNS != 5 {
		t.Fatal("mismatched or double-counted stages")
	}
}

func TestCPUObservation(t *testing.T) {
	var s cpuSummary
	s.observe(5000001, -1)
	s.observe(5000001, 999999)
	s.observe(5000000, 5000001)
	if s.Count != 2 || s.WallOver5ms != 1 || s.CPUOver5ms != 1 || s.WallOver5msCPUUnder1ms != 1 ||
		s.WallNS != 10000001 || s.ThreadNS != 6000000 {
		t.Fatal(s)
	}
}

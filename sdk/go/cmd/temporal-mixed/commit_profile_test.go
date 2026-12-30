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

func TestRocksProfilePairedCountersAndExtrema(t *testing.T) {
	var profile commitProfile
	add := func(id uint64, raw *[18]int64, sync int64) {
		c := &vg.TemporalCommitTrace{WallNS: [6]int64{1, 2, 3, 200, 5, 6}, WALSyncNS: sync, Rocks: raw}
		token := id<<1 | 1
		profile.observe(&tracePoint{ID: token, ServerID: token, RequestID: id, RustNS: 220, Commit: c})
	}
	add(1, nil, 12)
	if report := profile.report(); report.Rocks != nil || report.RocksSlowest != nil || report.Wall["WALSync"].Count != 1 {
		t.Fatal("missing RocksDB counters affected existing commit statistics")
	}
	a := &[18]int64{100, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 1500, 1600, 17}
	add(2, a, 40)
	add(3, &[18]int64{110, 0, 0, 0, 0, 0, 0, 0, 90, 0, 0, 0, 0, 0, 0, 100, 0, 51}, 110)
	add(4, &[18]int64{50}, 51)
	add(5, &[18]int64{66}, -1)
	r := profile.report()
	if len(r.Rocks) != 19 || len(r.RocksSlowest) != 19 || r.WalNonSyncUnderflow != 1 || r.WalNonSyncMissingSync != 1 ||
		r.Rocks["WalNonSync"] != (rocksStats{Unit: "ns", Count: 2, Sum: 60, P50Upper: 0, P99Upper: 60, Max: 60, MaxRequestID: 2}) {
		t.Fatalf("incorrect paired difference or missing samples: %+v", r.Rocks)
	}
	for i, name := range rocksMetricNames[:18] {
		v := r.Rocks[name]
		p := r.RocksSlowest[name]
		if v.Count != 4 || p.RequestID != v.MaxRequestID || p.Commit == nil || p.Commit.Rocks == nil || p.Commit.Rocks[i] != v.Max {
			t.Fatalf("wrong maximum for %s: %+v %+v", name, v, p)
		}
	}
	if r.Rocks["BytesWritten"].Unit != "bytes" || r.Rocks["BytesWritten"].Sum != 1600 ||
		r.Rocks["BytesRead"].Unit != "bytes" || r.Rocks["BytesRead"].Max != 1600 ||
		r.Rocks["FileWriteCPU"].Unit != "ns" || r.Rocks["FileWriteCPU"].Max != 51 ||
		r.Rocks["FileWrite"].MaxRequestID != 3 || r.RocksSlowest["WalNonSync"].Commit.Rocks != a {
		t.Fatalf("incorrect units or samples: %+v", r.Rocks)
	}
}

func TestRocksProfileRejectsMismatchAndMissingDifference(t *testing.T) {
	var profile commitProfile
	p := tracePoint{ID: 3, ServerID: 5, RequestID: 1, RustNS: 20,
		Commit: &vg.TemporalCommitTrace{WallNS: [6]int64{0, 0, 0, 20}, WALSyncNS: 1, Rocks: &[18]int64{}}}
	profile.observe(&p)
	if profile.report().Rocks != nil {
		t.Fatal("mismatched server token contributed RocksDB counters")
	}
	p.ServerID = p.ID
	profile.observe(&p)
	r := profile.report()
	if r.Rocks["WalNonSync"].Count != 0 || r.Rocks["WalNonSync"].Max != -1 || r.WalNonSyncUnderflow != 1 ||
		r.Rocks["WalGroup"].Count != 1 || r.Rocks["WalGroup"].Max != 0 {
		t.Fatal("confused a missing difference with a real zero")
	}
	if _, ok := r.RocksSlowest["WalNonSync"]; ok {
		t.Fatal("retained a fabricated maximum")
	}
}

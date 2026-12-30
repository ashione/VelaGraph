package main

import (
	"math/bits"
	"time"
)

// CPU intervals are measured by the Rust worker, never by subtracting
// timestamps from two different machines. Net wall minus CPU can include
// blocking, preemption and clock error. Keep the raw, unclamped totals.
type cpuSummary struct {
	Count, WallOver5ms, CPUOver5ms, WallOver5msCPUUnder1ms int
	WallNS, ThreadNS                                       int64
}

func (s *cpuSummary) observe(wall, cpu int64) {
	if wall < 0 || cpu < 0 {
		return
	}
	s.Count++
	s.WallNS += wall
	s.ThreadNS += cpu
	if cpu > int64(5*time.Millisecond) {
		s.CPUOver5ms++
	}
	if wall > int64(5*time.Millisecond) {
		s.WallOver5ms++
		if cpu < int64(time.Millisecond) {
			s.WallOver5msCPUUnder1ms++
		}
	}
}

// Fixed 64 sub-buckets per power of two. Diagnostic upper endpoints
// only. The soak's existing exact order statistics never use this type.
// A stream contains at most 36 million writes per phase.
type phaseHistogram struct {
	bins     [64 * 64]uint32
	n        int
	sum, max int64
	maxID    uint64
}

func (h *phaseHistogram) add(ns int64, id uint64) bool {
	if ns < 0 {
		return false
	}
	shift := max(0, bits.Len64(uint64(ns))-7)
	h.bins[shift*64+int(ns>>shift)]++
	h.n++
	h.sum += ns
	if h.n == 1 || h.max < ns {
		h.max, h.maxID = ns, id
		return true
	}
	return false
}

func (h *phaseHistogram) upper(percent int) int64 {
	if h.n == 0 {
		return -1
	}
	rank := (int64(h.n)*int64(percent) + 99) / 100
	for i, count := range h.bins {
		rank -= int64(count)
		if rank <= 0 {
			shift := max(0, i/64-1)
			return min(h.max, int64((uint64(i-shift*64+1)<<shift)-1))
		}
	}
	panic("phase histogram count mismatch")
}

type phaseStats struct {
	Count                                int
	SumNS, P50UpperNS, P99UpperNS, MaxNS int64
	MaxRequestID                         uint64
}

func (h *phaseHistogram) report() phaseStats {
	if h.n == 0 {
		return phaseStats{P50UpperNS: -1, P99UpperNS: -1, MaxNS: -1}
	}
	return phaseStats{h.n, h.sum, h.upper(50), h.upper(99), h.max, h.maxID}
}

var commitPhaseNames = [...]string{"Encode", "WriterLock", "Prepare", "Write", "IntervalIndex", "RevisionCache", "WALSync", "IndexLock", "Other"}

// RocksDB counters may overlap. Preserve the raw file-write CPU value
// even on platforms that cannot provide a reliable thread clock.
var rocksMetricNames = [...]string{
	"WalGroup", "WriteThreadWait", "MemTable", "WriteDelay", "ScheduleFlushCompaction",
	"PrePost", "DBMutex", "DBCondition", "FileWrite", "FileSync", "PrepareWrite",
	"RangeSync", "Allocate", "FileOpen", "FileRead", "BytesWritten", "BytesRead", "FileWriteCPU",
	"WalNonSync",
}

type rocksProfile struct {
	hist                   [len(rocksMetricNames)]phaseHistogram
	worst                  [len(rocksMetricNames)]tracePoint
	underflow, missingSync int
}

// Units are explicit because two wire counters measure bytes.
type rocksStats struct {
	Unit                         string
	Count                        int
	Sum, P50Upper, P99Upper, Max int64
	MaxRequestID                 uint64
}

func (s *rocksProfile) observe(p *tracePoint) {
	raw := p.Commit.Rocks
	for i, value := range raw {
		if s.hist[i].add(value, p.RequestID) {
			s.worst[i] = *p
		}
	}
	// The sync timer can have a coarser resolution than WalGroup.
	// Never turn a missing or inverted pair into a zero-duration sample.
	sync := p.Commit.WALSyncNS
	if sync < 0 {
		s.missingSync++
	} else if raw[0] < sync {
		s.underflow++
	} else if s.hist[len(raw)].add(raw[0]-sync, p.RequestID) {
		s.worst[len(raw)] = *p
	}
}

func (s *rocksProfile) report(out *commitProfileReport) {
	out.WalNonSyncUnderflow, out.WalNonSyncMissingSync = s.underflow, s.missingSync
	out.Rocks = make(map[string]rocksStats, len(s.hist))
	out.RocksSlowest = make(map[string]tracePoint, len(s.hist))
	for i, name := range rocksMetricNames {
		unit := "ns"
		if name == "BytesWritten" || name == "BytesRead" {
			unit = "bytes"
		}
		h := s.hist[i].report()
		out.Rocks[name] = rocksStats{Unit: unit, Count: h.Count, Sum: h.SumNS, P50Upper: h.P50UpperNS,
			P99Upper: h.P99UpperNS, Max: h.MaxNS, MaxRequestID: h.MaxRequestID}
		if h.Count > 0 {
			out.RocksSlowest[name] = s.worst[i]
		}
	}
}

type commitProfile struct {
	wall     [len(commitPhaseNames)]phaseHistogram
	cpu      [6]phaseHistogram
	worst    [len(commitPhaseNames)]tracePoint
	rejected int
	rocks    *rocksProfile
}

type commitProfileReport struct {
	Wall, CPU                                  map[string]phaseStats
	Slowest                                    map[string]tracePoint
	Invalid                                    int
	Rocks                                      map[string]rocksStats `json:",omitempty"`
	RocksSlowest                               map[string]tracePoint `json:",omitempty"`
	WalNonSyncUnderflow, WalNonSyncMissingSync int
}

func (s *commitProfile) observe(p *tracePoint) {
	c := p.Commit
	if c == nil {
		return
	}
	rest := p.RustNS
	for _, ns := range c.WallNS {
		if ns < 0 || ns > rest {
			s.rejected++
			return
		}
		rest -= ns
	}
	if c.IndexLockNS < 0 || c.IndexLockNS > c.WallNS[4] {
		s.rejected++
		return
	}
	wall := [len(commitPhaseNames)]int64{}
	copy(wall[:], c.WallNS[:])
	// A microsecond RocksDB sample is nested inside Write. Timestamp
	// quantization can put it slightly above the outer monotonic interval.
	wall[6], wall[7], wall[8] = c.WALSyncNS, c.IndexLockNS, rest
	for i, ns := range wall {
		if s.wall[i].add(ns, p.RequestID) {
			s.worst[i] = *p
		}
	}
	for i, ns := range c.CPUNS {
		s.cpu[i].add(ns, p.RequestID)
	}
	if c.Rocks != nil && p.ID != 0 && p.ServerID == p.ID {
		if s.rocks == nil {
			s.rocks = &rocksProfile{}
		}
		s.rocks.observe(p)
	}
}

func (s *commitProfile) report() *commitProfileReport {
	if s == nil {
		return nil
	}
	out := &commitProfileReport{Wall: map[string]phaseStats{}, CPU: map[string]phaseStats{}, Slowest: map[string]tracePoint{}, Invalid: s.rejected}
	for i, k := range commitPhaseNames {
		out.Wall[k] = s.wall[i].report()
		if i < len(s.cpu) {
			out.CPU[k] = s.cpu[i].report()
		}
		if s.worst[i].ID != 0 {
			out.Slowest[k] = s.worst[i]
		}
	}
	if s.rocks != nil {
		s.rocks.report(out)
	}
	return out
}

// Command temporal-mixed drives a fresh temporal HTTP service through the Go SDK.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	vg "github.com/ashione/VelaGraph/sdk/go"
	"github.com/ashione/VelaGraph/sdk/go/native"
)

type config struct {
	Seed                                                   int64
	Roots, Fanout, Selectivity, FilteredPct, HistoricalPct int
	ReadRate, UpdateRate, Concurrency                      int
	Duration, Warmup, Timeout, QueueWindow                 time.Duration
}

func (c config) matches() int { return (c.Selectivity*c.Fanout + 50) / 100 }

func (c config) valid() bool {
	return c.Roots >= 1 && c.Roots <= 4096 && c.Fanout >= 1 && c.Fanout <= 512 && c.Roots*c.Fanout <= 250000 &&
		c.Selectivity >= 0 && c.Selectivity <= 100 && c.FilteredPct >= 0 && c.FilteredPct <= 100 &&
		c.HistoricalPct >= 0 && c.HistoricalPct <= 100 && c.ReadRate > 0 && c.ReadRate <= 100000 &&
		c.UpdateRate >= 0 && c.UpdateRate <= 10000 && c.Concurrency > 0 && c.Concurrency <= 63 &&
		c.Duration > 0 && c.Duration <= time.Hour && c.Warmup >= 0 && c.Warmup <= time.Hour &&
		c.Timeout > 0 && c.Timeout <= time.Minute && c.QueueWindow >= 0 && c.QueueWindow <= time.Second
}

type driver struct {
	*graph
	readers           []*vg.TemporalClient
	writer            *vg.TemporalClient
	committed, issued atomic.Uint64
	// Only the single writer changes this flag. A failed commit may have landed.
	uncertain bool
	progress  bool
	trace     bool
}

type observation struct {
	started, checked, mismatch, ack, probe bool
	filtered, historical                   bool
	err                                    error
	ns, lag, visible                       int64
	pair                                   pair
	write                                  *writeSpan
	rejected                               rejection
	release, verify, pickup                int64
	timing                                 vg.TemporalReadTiming
}

type pair struct {
	RequestID, Version         uint64
	GoNS, RustNS, DifferenceNS int64
}

// Use the end of the SDK call, before verification. The timer goroutine may
// still be waiting to run, or it may fire later while results are checked.
func readCompletionError(ctx context.Context, end time.Time, err error) error {
	if err == nil {
		if deadline, ok := ctx.Deadline(); ok && !end.Before(deadline) {
			return context.DeadlineExceeded
		}
	}
	return err
}

func (d *driver) read(client *vg.TemporalClient, j job, pickup time.Time, tr *traceWorker) observation {
	q, due := j.query, j.due
	ctx, cancel := context.WithTimeout(context.Background(), d.Timeout)
	defer cancel()
	if tr != nil {
		ctx = vg.WithTemporalTrace(ctx, q.RequestID<<1)
	}
	floor := d.committed.Load()
	start := time.Now()
	result, err := client.Read(ctx, q)
	end := time.Now()
	elapsed := end.Sub(start).Nanoseconds()
	err = readCompletionError(ctx, end, err)
	o := observation{started: true, lag: start.Sub(due).Nanoseconds(), ns: elapsed, err: err,
		filtered: q.Filter != nil, historical: q.ValidTime < effective}
	if err == nil {
		o.checked = true
		checking := time.Now()
		o.err = d.verify(q, result, floor, d.issued.Load())
		o.verify = time.Since(checking).Nanoseconds()
		o.timing = result.Timing
		o.mismatch = o.err != nil
		o.pair = pair{q.RequestID, result.Version, elapsed, result.RustNS, elapsed - result.RustNS}
	}
	tr.observe(traceRead, j, pickup, q.RequestID, result.Version, o.lag, elapsed, result.RustNS, result.Timing, o.historical, o.err)
	return o
}

func (d *driver) update(id uint64, j job, pickup time.Time, tr *traceWorker) observation {
	due := j.due
	if d.uncertain {
		return observation{rejected: stoppedWriter}
	}
	version := d.committed.Load()
	epoch := version + 1 - d.base
	root := int((epoch - 1) % uint64(d.Roots))
	batch := native.WriteBatch{ExpectedVersion: version, Mutations: d.branch(root, 0, epoch)}
	probe := vg.TemporalRead{RequestID: id, ValidTime: effective, Starts: []uint64{uint64(root + 1)},
		Direction: "out", MinHops: 1, MaxHops: 1, Keys: []string{"rank", "epoch"}}
	ctx, cancel := context.WithTimeout(context.Background(), d.Timeout)
	defer cancel()
	commitCtx := ctx
	if tr != nil {
		commitCtx = vg.WithTemporalTrace(ctx, id<<1|1)
		ctx = vg.WithTemporalTrace(ctx, id<<1)
	}
	d.issued.Store(version + 1)
	start := time.Now()
	next, timing, err := d.writer.CommitWithTiming(commitCtx, batch)
	ack := time.Now()
	elapsed := ack.Sub(start).Nanoseconds()
	o := observation{started: true, lag: start.Sub(due).Nanoseconds(), ns: elapsed, err: err}
	if err != nil {
		tr.observe(traceCommit, j, pickup, id, next, o.lag, elapsed, int64(timing.RustCommit), timing, false, err)
		d.uncertain = true
		return o
	}
	d.committed.Store(next)
	o.ack = true
	o.probe = true
	// One separate latest read checks both the rewired edge and updated value.
	// No second writer can obscure this update before the observation.
	probing := time.Now()
	result, err := d.writer.Read(ctx, probe)
	end := time.Now()
	err = readCompletionError(ctx, end, err)
	visible := end.Sub(start).Nanoseconds()
	o.write = &writeSpan{CommitCPUNS: -1, ProbeCPUNS: -1, Version: next, CommitRustNS: int64(timing.RustCommit), CommitDispatchNS: int64(timing.Dispatch),
		CommitRoundTripNS: int64(timing.RoundTrip), BetweenNS: probing.Sub(ack).Nanoseconds(), ProbeGoNS: end.Sub(probing).Nanoseconds(),
		ProbeRustNS: -1, ProbeDispatchNS: -1, ProbeRoundTripNS: -1}
	if timing.Trace.ID == id<<1|1 {
		o.write.CommitCPUNS, o.write.Commit = timing.Trace.RustCPUNS, timing.Trace.Commit
	}
	if result.Timing.Trace.ID == id<<1 {
		o.write.ProbeCPUNS = result.Timing.Trace.RustCPUNS
	}
	o.err = err
	if err == nil {
		o.checked = true
		o.write.ProbeRustNS = result.RustNS
		o.write.ProbeDispatchNS = int64(result.Timing.Dispatch)
		o.write.ProbeRoundTripNS = int64(result.Timing.RoundTrip)
		checking := time.Now()
		o.err = d.verify(probe, result, next, next)
		o.verify = time.Since(checking).Nanoseconds()
		o.mismatch = o.err != nil
		if o.err == nil {
			o.visible = visible
		}
	}
	tr.observe(traceCommit, j, pickup, id, next, o.lag, elapsed, int64(timing.RustCommit), timing, false, nil)
	tr.observe(traceProbe, j, pickup, id, result.Version, int64(probing.Sub(due)), o.write.ProbeGoNS, result.RustNS, result.Timing, false, o.err)
	return o
}

// Count deadlines strictly before the phase end, including partial seconds.
func arrivals(rate int, duration time.Duration) int {
	return int((int64(rate)*duration.Nanoseconds() + 1e9 - 1) / 1e9)
}

func (d *driver) phase(duration time.Duration, seed int64, offset uint64) (map[string]any, bool) {
	reads := newStream(d.ReadRate, d.Concurrency, duration, d.QueueWindow)
	updates := newStream(d.UpdateRate, 1, duration, d.QueueWindow)
	random := rand.New(rand.NewSource(seed))

	var wg sync.WaitGroup
	var active, peak atomic.Int32
	var traces *traceSession
	if d.trace {
		traces = newTraceSession(d.config, duration)
	}
	for i, client := range d.readers {
		worker := traces.worker(i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range reads.jobs {
				n := active.Add(1)
				for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
				}
				pickup := time.Now()
				reads.record(j, pickup, func() observation { return d.read(client, j, pickup, worker) })
				active.Add(-1)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		worker := traces.worker(len(d.readers))
		for j := range updates.jobs {
			pickup := time.Now()
			updates.record(j, pickup, func() observation { return d.update(offset+uint64(reads.count+j.i+1), j, pickup, worker) })
		}
	}()
	start := time.Now()
	var stopHeartbeat func()
	if traces != nil {
		stopHeartbeat = traces.startHeartbeat(start)
	}
	readStats := reads.reduce(duration, true, start, d.progress)
	writeStats := updates.reduce(duration, false, start, d.progress)
	wg.Add(1)
	go func() {
		defer wg.Done()
		updates.produce(start, nil)
	}()
	reads.produce(start, func(i int) vg.TemporalRead { return d.query(random, offset+uint64(i+1)) })
	time.Sleep(time.Until(start.Add(duration)))
	wg.Wait()
	elapsed := time.Since(start)
	if stopHeartbeat != nil {
		stopHeartbeat()
	}
	statsErr := errors.Join(readStats.finish(reads, elapsed), writeStats.finish(updates, elapsed))
	scratchBytes := readStats.ranks.end + writeStats.ranks.end
	statsErr = errors.Join(statsErr, readStats.ranks.close(), writeStats.ranks.close())
	r, u := readStats.total, writeStats.total
	stalls := reads.statsStalls + updates.statsStalls
	failed := r.Failed + u.Failed
	offered := r.Offered + u.Offered
	result := map[string]any{
		"elapsed_s": elapsed.Seconds(), "drain_ns": (elapsed - duration).Nanoseconds(), "offered": offered, "failed": failed,
		"offered_per_s":  float64(offered) / duration.Seconds(),
		"achieved_per_s": float64(offered-failed) / elapsed.Seconds(),
		"failure_rate":   float64(failed) / float64(offered),
		"reads":          r, "updates": u, "peak_read_workers": peak.Load(),
		"write_stages": writeStats.writes.updateDiagnostics, "read_seconds": readStats.readSeconds,
		"update_seconds": writeStats.updateSeconds, "statistics_stalls": stalls,
		"statistics_s":       (time.Since(start) - elapsed).Seconds(),
		"rank_scratch_bytes": scratchBytes,
	}
	if traces != nil {
		result["trace"] = traces.report(start, offset, readStats, writeStats)
	}
	if statsErr != nil {
		result["statistics_error"] = statsErr.Error()
	}
	return result, failed == 0 && statsErr == nil && stalls == 0
}

// A long warm-up may itself have more than a million request IDs.
func (c config) measurementOffset() uint64 {
	return max(1000000, uint64(arrivals(c.ReadRate, c.Warmup)+arrivals(c.UpdateRate, c.Warmup)))
}

func run() error {
	var c config
	trace := flag.Bool("trace", false, "retain bounded paired HTTP and socket timing diagnostics")
	progress := flag.Bool("progress", false, "report accumulated counts to stderr every ten scheduled seconds")
	endpoint := flag.String("endpoint", "", "fresh loopback temporal service")
	flag.Int64Var(&c.Seed, "seed", 364, "synthetic graph and workload seed")
	flag.IntVar(&c.Roots, "roots", 32, "independent stars")
	flag.IntVar(&c.Fanout, "fanout", 16, "outgoing edges per star (1..512)")
	flag.IntVar(&c.Selectivity, "selectivity", 25, "matching percentage, rounded to nearest leaf")
	flag.IntVar(&c.FilteredPct, "filtered-pct", 80, "percentage of reads using the property filter")
	flag.IntVar(&c.HistoricalPct, "historical-pct", 20, "percentage of reads at valid time 9 instead of 10")
	flag.IntVar(&c.ReadRate, "read-rate", 500, "offered reads/s")
	flag.IntVar(&c.UpdateRate, "update-rate", 20, "offered commits/s")
	flag.IntVar(&c.Concurrency, "concurrency", 4, "reader workers (1..63), plus one writer")
	flag.DurationVar(&c.Warmup, "warmup", time.Second, "separate mixed warm-up")
	flag.DurationVar(&c.Duration, "duration", 5*time.Second, "measurement window")
	flag.DurationVar(&c.Timeout, "timeout", 2*time.Second, "deadline per read or update including visibility")
	flag.DurationVar(&c.QueueWindow, "queue-window", 250*time.Millisecond, "maximum age at dispatch (0: original two slots per worker, no age limit)")
	flag.Parse()
	if !c.valid() || flag.NArg() != 0 {
		return errors.New("invalid parameters (maximum phase duration 1h)")
	}
	// One reusable HTTP transport per worker across both phases. Each
	// worker has only one in-flight request, so a read burst cannot take
	// another worker's idle connection or contend on the same idle pool.
	writer, err := vg.NewTemporalClient(*endpoint)
	if err != nil {
		return err
	}
	defer writer.CloseIdleConnections()
	d := driver{graph: fixture(c), writer: writer, progress: *progress, trace: *trace}
	for i := 0; i < c.Concurrency; i++ {
		reader, err := vg.NewTemporalClient(*endpoint)
		if err != nil {
			return err
		}
		defer reader.CloseIdleConnections()
		d.readers = append(d.readers, reader)
	}
	start := time.Now()
	if err = d.ingest(writer); err != nil {
		return fmt.Errorf("ingestion: %w", err)
	}
	ingest := time.Since(start)
	d.committed.Store(d.base)
	d.issued.Store(d.base)
	report := map[string]any{
		"config": c, "logical_cpus": runtime.NumCPU(), "go_version": runtime.Version(),
		"initial_vertices": c.Roots * (c.Fanout + 1), "initial_edges": c.Roots * c.Fanout,
		"matching_per_root": c.matches(), "base_version": d.base, "ingest_s": ingest.Seconds(),
	}
	warmOK := true
	if c.Warmup > 0 {
		report["warmup"], warmOK = d.phase(c.Warmup, c.Seed+1, 0)
	}
	report["measurement_start_version"] = d.committed.Load()
	result, ok := d.phase(c.Duration, c.Seed+2, c.measurementOffset())
	report["measurement"] = result
	report["last_ack_version"] = d.committed.Load()
	if err = json.NewEncoder(os.Stdout).Encode(report); err != nil {
		return err
	}
	if !ok || !warmOK {
		return errors.New("workload contained failures, unserved arrivals or invalid statistics")
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

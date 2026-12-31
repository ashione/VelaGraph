package main

import (
	"errors"
	"math"
	"math/rand"
	"os"
	"slices"
	"testing"
)

func TestRankStoreExactAcrossWindows(t *testing.T) {
	var s rankStore
	t.Cleanup(func() {
		if err := s.close(); err != nil {
			t.Error(err)
		}
	})
	if err := s.add(31, nil); err != nil {
		t.Fatal(err)
	}
	if q, err := s.finish(31); q != nil || err != nil || s.file != nil {
		t.Fatalf("empty column: %v %v", q, err)
	}

	var oracle [32][]int64
	add := func(metric int, values []int64) {
		t.Helper()
		slices.Sort(values)
		oracle[metric] = append(oracle[metric], values...)
		if err := s.add(metric, values); err != nil {
			t.Fatal(err)
		}
		clear(values) // The producer can reuse its sample buffer immediately.
	}
	check := func(metric int) {
		t.Helper()
		a := oracle[metric]
		slices.Sort(a)
		at := func(p int) int64 { return a[(len(a)*p+99)/100-1] }
		want := quantiles{N: len(a), P50: at(50), P95: at(95), P99: at(99)}
		if got, err := s.finish(metric); err != nil || got == nil || *got != want {
			t.Fatalf("metric %d: got %+v, %v, want %+v", metric, got, err, want)
		}
	}

	add(0, []int64{math.MinInt64, math.MaxInt64})
	check(0)
	add(31, []int64{-1})
	check(31)
	add(31, make([]int64, 98))
	add(31, []int64{math.MaxInt64})
	add(1, []int64{-17, -17, -17})
	add(2, []int64{65535, 65536, 65537, 1 << 32, 1 << 48})
	rng := rand.New(rand.NewSource(368))
	for i := 0; i < 30; i++ {
		a := make([]int64, rng.Intn(300))
		for k := range a {
			a[k] = int64(rng.Uint64())
		}
		add(0, a)
		for k := range a {
			a[k] = int64(rng.Intn(900000))
		}
		add(3, a)
	}
	for _, metric := range []int{31, 0, 1, 2, 3, 0} {
		check(metric)
	}
	name := s.file.Name()
	if err := s.close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(name); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("scratch path after close: %v", err)
	}
}

func TestRankStoreBeyondHalfMillion(t *testing.T) {
	var s rankStore
	defer s.close()
	// Unequal windows place the 99th percentile precisely at the
	// upper end of the first five, regardless of the last window's p99.
	window := make([]int64, 100000)
	for i := 0; i < 5; i++ {
		if err := s.add(0, window); err != nil {
			t.Fatal(err)
		}
	}
	for i := range window {
		window[i] = 1
	}
	if err := s.add(0, window[:5050]); err != nil {
		t.Fatal(err)
	}
	if q, err := s.finish(0); err != nil || q == nil || q.N != 505050 || q.P99 != 0 {
		t.Fatalf("before boundary: %+v %v", q, err)
	}
	if err := s.add(0, window[:1]); err != nil {
		t.Fatal(err)
	}
	if q, err := s.finish(0); err != nil || q == nil || q.N != 505051 || q.P99 != 1 || q.P95 != 0 {
		t.Fatalf("after boundary: %+v %v", q, err)
	}
}

func TestRankStoreRejectsInvalidOrUnreadableSamples(t *testing.T) {
	var s rankStore
	defer s.close()
	if s.add(0, []int64{2, 1}) == nil || s.add(-1, nil) == nil {
		t.Fatal("accepted unsorted values or invalid column")
	}
	if _, err := s.finish(32); err == nil {
		t.Fatal("accepted out-of-range column")
	}
	if err := s.add(0, []int64{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.file.WriteAt([]byte{1}, 0); err != nil {
		t.Fatal(err)
	}
	if q, err := s.finish(0); err == nil || q != nil {
		t.Fatalf("accepted damaged window: %+v", q)
	}
	if err := s.file.Truncate(0); err != nil {
		t.Fatal(err)
	}
	if q, err := s.finish(0); err == nil || q != nil {
		t.Fatalf("accepted truncated window: %+v", q)
	}
	if err := s.file.Close(); err != nil {
		t.Fatal(err)
	}
	name := s.file.Name()
	if s.add(0, []int64{2}) == nil || s.close() == nil {
		t.Fatal("ignored write or close error")
	}
	if _, err := os.Stat(name); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("scratch path after failed close: %v", err)
	}
}

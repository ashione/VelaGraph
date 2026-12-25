//go:build cgo && velagraph_native

package native

import (
	"context"
	"fmt"
	"slices"
	"testing"
)

// BenchmarkProjectionPoints times a complete grid of IDs and projection views.
// Larger grids use explicit chunks of pinned immutable versions. Only one
// BatchPoints call at a time shares a RocksDB snapshot.
func BenchmarkProjectionPoints(b *testing.B) {
	ctx := context.Background()
	s, err := OpenOrderedProjections(ctx, b.TempDir(), false)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	const at = 5
	version := uint64(1)
	projections := []ProjectionPointRequest{
		{Pair: 0, View: FirstView, Version: &version},
		{Pair: 0, View: SecondView, Version: &version},
		{Pair: 1, View: FirstView, Version: &version},
		{Pair: 1, View: SecondView, Version: &version},
	}
	for k, p := range projections {
		rows := make([]ProjectionChange, 256)
		for i := range rows {
			base := uint64(k*1000 + i)
			rows[i] = ProjectionChange{ID: uint64(i), Entries: []ProjectionEntry{
				{base + 2, 0, 10}, {base + 3, 0, at}, {base, at, 10}, {base, 0, 10},
			}}
		}
		if v, err := s.Publish(ctx, p.Pair, p.View, 0, rows); err != nil || v != version {
			b.Fatal(v, err)
		}
	}
	for _, n := range []int{1, 8, 64, 256} {
		for _, width := range []int{1, 2, 4} {
			var points []ProjectionPointRequest
			var expected [][]uint64
			for i := range n {
				for k, p := range projections[:width] {
					p.ID = uint64(i)
					points = append(points, p)
					base := uint64(k*1000 + i)
					expected = append(expected, []uint64{base + 2, base, base})
				}
			}
			for _, method := range []string{"Point", "BatchPoints"} {
				b.Run(fmt.Sprintf("ids%d/projections%d/%s", n, width, method), func(b *testing.B) {
					check := func(i int, row ProjectionPoint) {
						if row.Version != version || !slices.Equal(row.IDs, expected[i]) {
							b.Fatalf("slot %d: got %+v, want %v at version %d", i, row, expected[i], version)
						}
					}
					read := func() {
						if method == "Point" {
							for i, p := range points {
								row, err := s.Point(ctx, p.Pair, p.View, p.Version, at, p.ID)
								if err != nil {
									b.Fatal(err)
								}
								check(i, row)
							}
							return
						}
						for i := 0; i < len(points); i += MaxProjectionPoints {
							chunk := points[i:min(i+MaxProjectionPoints, len(points))]
							rows, err := s.BatchPoints(ctx, at, chunk)
							if err != nil || len(rows) != len(chunk) {
								b.Fatalf("chunk %d: %d rows, %v", i, len(rows), err)
							}
							for j, row := range rows {
								check(i+j, row)
							}
						}
					}
					read()
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						read()
					}
					b.StopTimer()
					calls := len(points)
					if method == "BatchPoints" {
						calls = (calls + MaxProjectionPoints - 1) / MaxProjectionPoints
					}
					b.ReportMetric(float64(calls), "calls/op")
				})
			}
		}
	}
}

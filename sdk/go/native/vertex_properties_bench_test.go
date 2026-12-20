//go:build cgo && velagraph_native

package native

import (
	"context"
	"fmt"
	"testing"
)

// Match the synthetic dataset and pinned read in compare_prepared_projection.
// Both paths return owned values and check every cell on every iteration.
func BenchmarkNativeVertexProperties(b *testing.B) {
	ctx := context.Background()
	s, err := OpenTemporal(ctx, b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	keys := []string{"p0", "p1", "p2", "p3", "p4"}
	expected := func(id uint64, i int) Value { return Integer(int64(id)*10 + int64(i)) }
	var all []uint64
	var mutations []Mutation
	for id := uint64(1); id <= 32; id++ {
		props := make(map[string]Value)
		for i, key := range keys {
			props[key] = expected(id, i)
		}
		m := PutVertex(Vertex{ID: id, Properties: props})
		m.Valid = &Interval{From: 0}
		mutations = append(mutations, m)
		all = append(all, id)
	}
	version, err := s.Apply(ctx, WriteBatch{Mutations: mutations})
	if err != nil {
		b.Fatal(err)
	}
	at := int64(10)
	opts := QueryOptions{Version: &version, ValidTimeMicros: &at}
	var plans []*Prepared
	for _, key := range keys {
		p, err := Prepare(ctx, "g.V(1).values('"+key+"')", PrepareOptions{BindStartIDs: true})
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()
		plans = append(plans, p)
	}
	for _, size := range []int{1, 8, 32} {
		ids := all[:size]
		b.Run(fmt.Sprintf("ids=%d/prepared", size), func(b *testing.B) {
			perPage := MaxQueries / len(keys)
			calls := 0
			b.ReportAllocs()
			for iter := 0; iter < b.N; iter++ {
				for start := 0; start < size; start += perPage {
					page := ids[start:min(start+perPage, size)]
					queries := make([]Query, 0, len(page)*len(keys))
					for i := range page {
						for _, p := range plans {
							queries = append(queries, p.Query(page[i:i+1]))
						}
					}
					batch, err := s.Query(ctx, queries, opts)
					calls++
					if err != nil || batch.Version != version || len(batch.Results) != len(queries) {
						b.Fatal("invalid prepared result", err)
					}
					for j, result := range batch.Results {
						if len(result.Rows) != 1 || result.Rows[0].Kind != "Value" || result.Rows[0].Value != expected(page[j/len(keys)], j%len(keys)) {
							b.Fatal("prepared value mismatch")
						}
					}
				}
			}
			b.ReportMetric(float64(calls)/float64(b.N), "calls/op")
		})
		b.Run(fmt.Sprintf("ids=%d/project", size), func(b *testing.B) {
			b.ReportAllocs()
			for iter := 0; iter < b.N; iter++ {
				batch, err := s.ProjectVertexProperties(ctx, ids, keys, opts)
				if err != nil || batch.Version != version || len(batch.Rows) != size {
					b.Fatal("invalid projection", err)
				}
				for i, row := range batch.Rows {
					if row.ID != ids[i] || len(row.Values) != len(keys) {
						b.Fatal("projection shape mismatch")
					}
					for j, value := range row.Values {
						if value == nil || *value != expected(row.ID, j) {
							b.Fatal("projection value mismatch")
						}
					}
				}
			}
			b.ReportMetric(1, "calls/op")
		})
	}
}

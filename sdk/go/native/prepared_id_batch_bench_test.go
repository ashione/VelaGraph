//go:build cgo && velagraph_native

package native

import (
	"context"
	"fmt"
	"testing"
)

// BenchmarkPreparedIDBatch compares one temporal batch per call. Text construction,
// plan preparation and warm-up are excluded. All paths check every owned value.
func BenchmarkPreparedIDBatch(b *testing.B) {
	ctx := context.Background()
	store, err := OpenTemporal(ctx, b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()
	var writes WriteBatch
	for n := int64(1); n <= 32; n++ {
		m := PutVertex(Vertex{ID: uint64(n), Properties: map[string]Value{"x": Integer(n), "y": Integer(-n)}})
		m.Valid = &Interval{From: 0}
		writes.Mutations = append(writes.Mutations, m)
	}
	version, err := store.Apply(ctx, writes)
	if err != nil {
		b.Fatal(err)
	}
	at := int64(10)
	opts := QueryOptions{Version: &version, ValidTimeMicros: &at}
	texts := []string{"g.V(1).values('x')", "g.V(1).values('y')"}
	group, err := PrepareIDBatch(ctx, texts)
	if err != nil {
		b.Fatal(err)
	}
	defer group.Close()
	var plans []*Prepared
	for _, text := range texts {
		p, err := Prepare(ctx, text, PrepareOptions{BindStartIDs: true})
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()
		plans = append(plans, p)
	}
	for _, n := range []int{1, 8, 32} {
		ids := make([]uint64, n)
		var raw []Query
		for i := range ids {
			ids[i] = uint64(i + 1)
			for _, key := range []string{"x", "y"} {
				raw = append(raw, Query{Text: fmt.Sprintf("g.V(%d).values('%s')", ids[i], key)})
			}
		}
		run := func(name string, read func() (BatchResult, error)) {
			b.Run(fmt.Sprintf("ids%d/%s", n, name), func(b *testing.B) {
				check := func() {
					r, err := read()
					if err != nil || r.Version != version || len(r.Results) != 2*n {
						b.Fatalf("read: version %d results %d error %v", r.Version, len(r.Results), err)
					}
					for j, result := range r.Results {
						want := int64(ids[j/2])
						if j%2 != 0 {
							want = -want
						}
						if len(result.Rows) != 1 || result.Rows[0].Kind != "Value" || result.Rows[0].Value != Integer(want) {
							b.Fatalf("unexpected slot %d: %+v", j, result)
						}
					}
				}
				check()
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					check()
				}
			})
		}
		run("text", func() (BatchResult, error) { return store.Query(ctx, raw, opts) })
		run("manual", func() (BatchResult, error) {
			qs := make([]Query, 0, len(raw))
			for i := range ids {
				for _, p := range plans {
					qs = append(qs, p.Query(ids[i:i+1]))
				}
			}
			return store.Query(ctx, qs, opts)
		})
		run("group", func() (BatchResult, error) { return group.Query(ctx, store, ids, opts) })
	}
}

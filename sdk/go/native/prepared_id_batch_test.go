//go:build cgo && velagraph_native

package native

import (
	"context"
	"errors"
	"math"
	"reflect"
	"sync"
	"testing"
)

func TestPreparedIDBatchOrderAndLifetime(t *testing.T) {
	ctx := context.Background()
	store, err := OpenMemory(ctx, MemoryOptions{Identity: "items", Vertices: []Vertex{
		{ID: 1, Properties: map[string]Value{"name": Text("one")}},
		{ID: 2, Properties: map[string]Value{"name": Text("two"), "price": Null()}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	plans, err := PrepareIDBatch(ctx, []string{"g.V(1).values('name')", "g.V(1).values('price')"})
	if err != nil {
		t.Fatal(err)
	}
	defer plans.Close()
	view, err := plans.QueryView(ctx, store, []uint64{2, 99, 1, 2}, QueryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	alias := *plans
	if err := alias.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := plans.Query(ctx, store, []uint64{1}, QueryOptions{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("after copy closed: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// The packed result must outlive both the store and the group of plans.
	got, err := view.Materialize()
	if err != nil || len(got.Results) != 8 {
		t.Fatalf("materialize: %+v, %v", got, err)
	}
	one := func(v Value) []Row { return []Row{{Kind: "Value", Value: v}} }
	want := [][]Row{one(Text("two")), one(Null()), {}, {}, one(Text("one")), {}, one(Text("two")), one(Null())}
	for i, rows := range want {
		if !reflect.DeepEqual(got.Results[i].Rows, rows) {
			t.Fatalf("slot %d: got %#v, want %#v", i, got.Results[i].Rows, rows)
		}
	}
}

func TestPreparedIDBatchRebindsStoreVersionAndTime(t *testing.T) {
	ctx := context.Background()
	plans, err := PrepareIDBatch(ctx, []string{"g.V(1).values('n')"})
	if err != nil {
		t.Fatal(err)
	}
	defer plans.Close()
	path := t.TempDir()
	s, err := OpenTemporal(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	check := func(store *Store, version uint64, at, want int64) {
		t.Helper()
		got, err := plans.Query(ctx, store, []uint64{7}, QueryOptions{Version: &version, ValidTimeMicros: &at})
		if err != nil || got.Version != version || len(got.Results) != 1 ||
			!reflect.DeepEqual(got.Results[0].Rows, []Row{{Kind: "Value", Value: Integer(want)}}) {
			t.Fatalf("version %d time %d: %+v, %v", version, at, got, err)
		}
	}
	put := func(store *Store, version uint64, at, n int64) {
		t.Helper()
		m := PutVertex(Vertex{ID: 7, Properties: map[string]Value{"n": Integer(n)}})
		m.Valid = &Interval{From: at}
		if _, err := store.Apply(ctx, WriteBatch{ExpectedVersion: version, Mutations: []Mutation{m}}); err != nil {
			t.Fatal(err)
		}
	}
	put(s, 0, 10, 100)
	check(s, 1, 20, 100)
	put(s, 1, 20, 200)
	check(s, 2, 20, 200)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenTemporal(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	check(reopened, 2, 19, 100)
	check(reopened, 2, 20, 200)
	check(reopened, 1, 20, 100)

	other, err := OpenTemporal(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	put(other, 0, 10, 300)
	check(other, 1, 20, 300)
	check(reopened, 1, 20, 100)
}

func TestPreparedIDBatchLimitsAndRollback(t *testing.T) {
	ctx := context.Background()
	before, err := Stats()
	if err != nil {
		t.Fatal(err)
	}
	const text = "g.V(1)"
	for _, texts := range [][]string{nil, make([]string, MaxQueries+1), {text, "g.V("}} {
		if p, err := PrepareIDBatch(ctx, texts); p != nil || err == nil {
			t.Fatalf("unexpected preparation success: %v, %v", p, err)
		}
	}
	if after, err := Stats(); err != nil || before != after {
		t.Fatalf("partial prepare leaked: %+v -> %+v, %v", before, after, err)
	}
	s, err := OpenMemory(ctx, MemoryOptions{Identity: "limits"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	p, err := PrepareIDBatch(ctx, []string{text, text})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	ids := make([]uint64, MaxQueries/2)
	if got, err := p.Query(ctx, s, ids, QueryOptions{}); err != nil || len(got.Results) != MaxQueries {
		t.Fatalf("at limit: %d, %v", len(got.Results), err)
	}
	for _, invalid := range [][]uint64{nil, append(ids, 1)} {
		_, err := p.Query(ctx, s, invalid, QueryOptions{})
		var e *Error
		if !errors.As(err, &e) || e.Code != CodeLimit {
			t.Fatalf("expected batch limit, got %v", err)
		}
	}
	if view, err := p.QueryView(ctx, s, ids, QueryOptions{Limits: &QueryLimits{MaxQueries: 1}}); view != nil || err == nil {
		t.Fatalf("tighter caller limit ignored: %v, %v", view, err)
	}
	if got, err := p.Query(ctx, s, []uint64{0, math.MaxUint64}, QueryOptions{}); err == nil || len(got.Results) != 0 {
		t.Fatalf("invalid later ID: %+v, %v", got, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := p.Query(cancelled, s, ids, QueryOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
}

func TestPreparedIDBatchConcurrentClose(t *testing.T) {
	ctx := context.Background()
	s, err := OpenMemory(ctx, MemoryOptions{Identity: "close"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	p, err := PrepareIDBatch(ctx, []string{"g.V(1)", "g.V(1).count()"})
	if err != nil {
		t.Fatal(err)
	}
	var ready, wg sync.WaitGroup
	ready.Add(4)
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 32 {
				r, err := p.Query(ctx, s, []uint64{1, 2}, QueryOptions{})
				if i == 0 {
					ready.Done()
				}
				if i > 0 && errors.Is(err, ErrClosed) {
					return
				}
				if err != nil || len(r.Results) != 4 {
					t.Errorf("partial or invalid handle: %+v, %v", r, err)
					return
				}
			}
		}()
	}
	ready.Wait()
	if err := p.Close(); err != nil {
		t.Error(err)
	}
	wg.Wait()
	if _, err := p.Query(ctx, s, []uint64{1}, QueryOptions{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("query after close: %v", err)
	}
}

func TestPreparedIDBatchTemporalLabeledPaths(t *testing.T) {
	ctx := context.Background()
	plans, err := PrepareIDBatch(ctx, []string{
		"g.V(1).out('red').path()", "g.V(1).in('red').path()",
		"g.V(1).out('blue').path()", "g.V(1).in('blue').path()",
		"g.V(1).out('green').path()", "g.V(1).in('green').path()",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer plans.Close()
	dir := t.TempDir()
	s, err := OpenTemporal(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	seed := []Mutation{
		PutVertex(Vertex{ID: 7}), PutVertex(Vertex{ID: 9}),
		PutEdge(Edge{ID: 11, From: 7, To: 9, Label: "red"}),
		PutEdge(Edge{ID: 10, From: 7, To: 9, Label: "red"}),
		PutEdge(Edge{ID: 12, From: 9, To: 7, Label: "blue"}),
		PutEdge(Edge{ID: 13, From: 7, To: 9, Label: "blue"}),
	}
	for i := range seed {
		seed[i].Valid = &Interval{From: 0}
	}
	if v, err := s.Apply(ctx, WriteBatch{Mutations: seed}); err != nil || v != 1 {
		t.Fatal(v, err)
	}
	until := int64(20)
	remove := DeleteEdge(10)
	remove.Valid = &Interval{From: 10, To: &until}
	if v, err := s.Apply(ctx, WriteBatch{ExpectedVersion: 1, Mutations: []Mutation{remove}}); err != nil || v != 2 {
		t.Fatal(v, err)
	}
	paths := func(root, end uint64, edges ...uint64) []Row {
		var rows []Row
		for _, edge := range edges {
			rows = append(rows, Row{Kind: "Path", Path: []PathElement{{"Vertex", root}, {"Edge", edge}, {"Vertex", end}}})
		}
		return rows
	}
	check := func(store *Store, v uint64, at int64, red ...uint64) {
		t.Helper()
		got, err := plans.Query(ctx, store, []uint64{7, 9, 7, 99}, QueryOptions{Version: &v, ValidTimeMicros: &at})
		want := [][]Row{
			paths(7, 9, red...), {}, paths(7, 9, 13), paths(7, 9, 12), {}, {},
			{}, paths(9, 7, red...), paths(9, 7, 12), paths(9, 7, 13), {}, {},
			paths(7, 9, red...), {}, paths(7, 9, 13), paths(7, 9, 12), {}, {},
			{}, {}, {}, {}, {}, {},
		}
		if err != nil || got.Version != v || len(got.Results) != len(want) {
			t.Fatalf("V=%d T=%d: %+v, %v", v, at, got, err)
		}
		for i, rows := range want {
			if !reflect.DeepEqual(got.Results[i].Rows, rows) {
				t.Fatalf("V=%d T=%d slot %d: got %+v, want %+v", v, at, i, got.Results[i].Rows, rows)
			}
		}
	}
	check(s, 2, 10, 11)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenTemporal(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	check(reopened, 1, 10, 10, 11)
	check(reopened, 2, 9, 10, 11)
	check(reopened, 2, 10, 11)
	check(reopened, 2, 20, 10, 11)
}

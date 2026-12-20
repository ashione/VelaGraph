//go:build cgo && velagraph_native

package native

import (
	"context"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestProjectVertexProperties(t *testing.T) {
	ctx := context.Background()
	store, err := OpenTemporal(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	put := func(id uint64, properties map[string]Value, at int64) Mutation {
		m := PutVertex(Vertex{ID: id, Properties: properties})
		m.Valid = &Interval{From: at}
		return m
	}
	props := map[string]Value{"name": Text("A\x00图"), "n": Integer(math.MinInt64), "nil": Null(), "active": Boolean(true), "x": Real(3.5)}
	v1, err := store.Apply(ctx, WriteBatch{Mutations: []Mutation{put(7, props, 0), put(math.MaxUint64, nil, 0)}})
	if err != nil {
		t.Fatal(err)
	}
	v2, err := store.Apply(ctx, WriteBatch{ExpectedVersion: v1, Mutations: []Mutation{put(7, map[string]Value{"name": Text("B")}, 10)}})
	if err != nil {
		t.Fatal(err)
	}
	ids := []uint64{7, 0, math.MaxUint64, 7}
	keys := []string{"name", "absent", "name", "nil", "active", "n", "x"}
	at := int64(10)
	opts := QueryOptions{Version: &v1, ValidTimeMicros: &at}
	got, err := store.ProjectVertexProperties(ctx, ids, keys, opts)
	if err != nil || got.Version != v1 || len(got.Rows) != len(ids) {
		t.Fatal(got, err)
	}
	for i, row := range got.Rows {
		if row.ID != ids[i] {
			t.Fatalf("row %d: wrong ID", i)
		}
		if row.ID == 0 {
			if row.Values != nil {
				t.Fatal("missing vertex has values")
			}
			continue
		}
		if len(row.Values) != len(keys) {
			t.Fatal("invalid column count")
		}
		for j, key := range keys {
			want, ok := props[key]
			if row.ID != 7 || !ok {
				if row.Values[j] != nil {
					t.Fatalf("missing cell at %d/%d", i, j)
				}
			} else if row.Values[j] == nil || *row.Values[j] != want {
				t.Fatalf("wrong value at %d/%d", i, j)
			}
		}
	}
	// One maximum-width batch, including the highest bit of each property mask.
	wide := make([]string, 64)
	wide[63] = "name"
	many := make([]uint64, 64)
	for i := range many {
		many[i] = 7
	}
	full, err := store.ProjectVertexProperties(ctx, many, wide, opts)
	if err != nil || len(full.Rows) != 64 || len(full.Rows[63].Values) != 64 ||
		full.Rows[63].Values[63] == nil || *full.Rows[63].Values[63] != props["name"] {
		t.Fatal("64x64 projection", err)
	}
	for _, tc := range []struct {
		v    uint64
		t    int64
		want Value
	}{{v2, 10, Text("B")}, {v2, 9, props["name"]}, {v1, 10, props["name"]}} {
		r, e := store.ProjectVertexProperties(ctx, []uint64{7}, []string{"name"}, QueryOptions{Version: &tc.v, ValidTimeMicros: &tc.t})
		if e != nil || r.Version != tc.v || len(r.Rows) != 1 || !reflect.DeepEqual(r.Rows[0].Values, []*Value{&tc.want}) {
			t.Fatal(r, e)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	*got.Rows[0].Values[0] = Text("changed")
	if *got.Rows[0].Values[2] != props["name"] || *got.Rows[3].Values[0] != props["name"] {
		t.Fatal("aliased result cells")
	}
}

func TestProjectVertexPropertiesRejectsInvalidBatches(t *testing.T) {
	ctx := context.Background()
	store, err := OpenTemporal(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	at := int64(0)
	v := uint64(1)
	opts := QueryOptions{ValidTimeMicros: &at}
	for _, tc := range []struct {
		ids  []uint64
		keys []string
		opts QueryOptions
		code Code
	}{
		{nil, []string{"a"}, opts, CodeLimit},
		{make([]uint64, 65), []string{"a"}, opts, CodeLimit},
		{[]uint64{1}, nil, opts, CodeLimit},
		{[]uint64{1}, make([]string, 65), opts, CodeLimit},
		{[]uint64{1}, []string{strings.Repeat("a", 16384), "b"}, opts, CodeLimit},
		{[]uint64{1}, []string{"\xff"}, opts, CodeInvalidArgument},
		{[]uint64{1}, []string{"n"}, QueryOptions{}, CodeInvalidArgument},
		{[]uint64{1}, []string{"n"}, QueryOptions{ValidTimeMicros: &at, Version: &v}, CodeConflict},
		{[]uint64{1}, []string{"n"}, QueryOptions{ValidTimeMicros: &at, MaxOutputBytes: 8}, CodeLimit},
		{[]uint64{1}, []string{"a", "b"}, QueryOptions{ValidTimeMicros: &at, Limits: &QueryLimits{MaxRows: 1}}, CodeLimit},
	} {
		r, err := store.ProjectVertexProperties(ctx, tc.ids, tc.keys, tc.opts)
		var e *Error
		if !errors.As(err, &e) || e.Code != tc.code || r.Rows != nil {
			t.Fatalf("want %v, got %+v %v", tc.code, r, err)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := store.ProjectVertexProperties(cancelled, []uint64{1}, []string{"n"}, opts); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestVertexPropertiesCaptureOneHeadDuringWrites(t *testing.T) {
	ctx := context.Background()
	s, err := OpenTemporal(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	write := func(prev uint64) error {
		batch := WriteBatch{ExpectedVersion: prev}
		for _, id := range []uint64{1, 2} {
			m := PutVertex(Vertex{ID: id, Properties: map[string]Value{"revision": Integer(int64(prev + 1))}})
			m.Valid = &Interval{From: 0}
			batch.Mutations = append(batch.Mutations, m)
		}
		_, err := s.Apply(ctx, batch)
		return err
	}
	if err := write(0); err != nil {
		t.Fatal(err)
	}
	at := int64(0)
	for prev := uint64(1); prev <= 8; prev++ {
		done := make(chan error, 1)
		go func() { done <- write(prev) }()
		batch, readErr := s.ProjectVertexProperties(ctx, []uint64{2, 1, 2}, []string{"revision"}, QueryOptions{ValidTimeMicros: &at})
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if readErr != nil || (batch.Version != prev && batch.Version != prev+1) || len(batch.Rows) != 3 {
			t.Fatal(batch, readErr)
		}
		for _, row := range batch.Rows {
			if len(row.Values) != 1 || row.Values[0] == nil || *row.Values[0] != Integer(int64(batch.Version)) {
				t.Fatal("mixed temporal versions")
			}
		}
	}
}

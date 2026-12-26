//go:build cgo && velagraph_native

package native

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"
)

func TestProjectionBatchPointsReopen(t *testing.T) {
	ctx := context.Background()
	path := t.TempDir()
	s, err := OpenOrderedProjections(ctx, path, true)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	rows := []ProjectionChange{
		{ID: 0, Entries: []ProjectionEntry{{9, -1, 1}, {2, -1, 1}, {2, -1, 1}, {1, -1, 1}}},
		{ID: 1, Entries: []ProjectionEntry{}},
	}
	for _, view := range []ProjectionView{FirstView, SecondView} {
		if v, err := s.Publish(ctx, 3, view, 0, rows); err != nil || v != 1 {
			t.Fatal(v, err)
		}
	}
	if v, err := s.Publish(ctx, 3, FirstView, 1, []ProjectionChange{{ID: 0}}); err != nil || v != 2 {
		t.Fatal(v, err)
	}
	zero, one := uint64(0), uint64(1)
	points := []ProjectionPointRequest{
		{Pair: 3, View: SecondView, ID: 0},
		{Pair: 3, View: FirstView, ID: 0},
		{Pair: 3, View: FirstView, ID: 1},
		{Pair: 4, View: FirstView, ID: 0, Version: &zero},
		{Pair: 3, View: SecondView, ID: 0, Version: &one},
	}
	check := func(store *ProjectionStore, at int64, visible []uint64) {
		t.Helper()
		got, err := store.BatchPoints(ctx, at, points)
		want := []ProjectionPoint{{1, visible}, {2, nil}, {2, []uint64{}}, {0, nil}, {1, visible}}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("time %d: got %#v, %v, want %#v", at, got, err, want)
		}
		if len(visible) != 0 {
			got[0].IDs[0] = 42
			if got[4].IDs[0] != visible[0] {
				t.Fatal("duplicate results share mutable storage")
			}
		}
	}
	check(s, -1, []uint64{9, 2, 2, 1})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := s.BatchPoints(ctx, 0, points); got != nil || !errors.Is(err, ErrClosed) {
		t.Fatalf("closed store: %+v, %v", got, err)
	}
	reopened, err := OpenOrderedProjections(ctx, path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	check(reopened, 0, []uint64{9, 2, 2, 1})
	check(reopened, 1, []uint64{})
	history, err := reopened.BatchPoints(ctx, 0, []ProjectionPointRequest{{Pair: 3, View: FirstView, ID: 0, Version: &one}})
	if err != nil || !reflect.DeepEqual(history, []ProjectionPoint{{1, []uint64{9, 2, 2, 1}}}) {
		t.Fatalf("historical row: %+v, %v", history, err)
	}
}

func TestProjectionBatchPointsLimitsAndErrors(t *testing.T) {
	ctx := context.Background()
	s, err := OpenOrderedProjections(ctx, t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	entries := make([]ProjectionEntry, 4096)
	for i := range entries {
		entries[i] = ProjectionEntry{ID: math.MaxUint64, From: 0, To: 1}
	}
	if _, err := s.Publish(ctx, 0, FirstView, 0, []ProjectionChange{{ID: 0, Entries: entries}, {ID: 1, Entries: entries[:1]}}); err != nil {
		t.Fatal(err)
	}
	p := ProjectionPointRequest{View: FirstView}
	points := make([]ProjectionPointRequest, MaxProjectionPoints)
	for i := range points {
		points[i] = p
	}
	// All entries filtered out. The output budget counts visible IDs.
	if got, err := s.BatchPoints(ctx, 1, points); err != nil || len(got) != MaxProjectionPoints {
		t.Fatalf("point limit: %d, %v", len(got), err)
	}
	got, err := s.BatchPoints(ctx, 0, points[:4])
	if err != nil || len(got) != 4 {
		t.Fatalf("visible ID limit: %d, %v", len(got), err)
	}
	for _, row := range got {
		if len(row.IDs) != 4096 || row.IDs[4095] != math.MaxUint64 {
			t.Fatal("truncated or lossy batch")
		}
	}
	zero, future := uint64(0), uint64(2)
	for _, tc := range []struct {
		name string
		in   []ProjectionPointRequest
		code Code
	}{
		{"empty", nil, CodeInvalidArgument},
		{"invalid view", []ProjectionPointRequest{p, {View: "third"}}, CodeInvalidArgument},
		{"too many points", append(points, p), CodeLimit},
		{"too many IDs", []ProjectionPointRequest{p, p, p, p, {View: FirstView, ID: 1}}, CodeLimit},
		{"future", []ProjectionPointRequest{p, {View: FirstView, Version: &future}}, CodeConflict},
		{"different versions", []ProjectionPointRequest{p, {View: FirstView, Version: &zero, ID: 1}}, CodeConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := s.BatchPoints(ctx, 0, tc.in)
			var e *Error
			if got != nil || !errors.As(err, &e) || e.Code != tc.code {
				t.Fatalf("expected no results and code %d, got %d rows, %v", tc.code, len(got), err)
			}
		})
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if got, err := s.BatchPoints(cancelled, 0, points[:1]); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: %d rows, %v", len(got), err)
	}
}

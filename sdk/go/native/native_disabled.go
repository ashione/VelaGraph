//go:build !cgo || !velagraph_native

package native

import "context"

func Available() bool                                                    { return false }
func OpenMemory(context.Context, MemoryOptions) (*Store, error)          { return nil, ErrUnavailable }
func OpenTemporal(context.Context, string) (*Store, error)               { return nil, ErrUnavailable }
func Prepare(context.Context, string, PrepareOptions) (*Prepared, error) { return nil, ErrUnavailable }
func (*Store) Close() error                                              { return nil }
func (*Prepared) Close() error                                           { return nil }
func (*Store) Info(context.Context) (Info, error)                        { return Info{}, ErrUnavailable }
func (*Store) Apply(context.Context, WriteBatch) (uint64, error)         { return 0, ErrUnavailable }
func (*Store) Query(context.Context, []Query, QueryOptions) (BatchResult, error) {
	return BatchResult{}, ErrUnavailable
}
func (*Store) Checkpoint(context.Context, string) error { return ErrUnavailable }
func Stats() (RuntimeStats, error)                      { return RuntimeStats{}, ErrUnavailable }

func (*Store) QueryView(context.Context, []Query, QueryOptions) (*BatchView, error) {
	return nil, ErrUnavailable
}

func (*Store) ProjectVertexProperties(context.Context, []uint64, []string, QueryOptions) (VertexPropertyBatch, error) {
	return VertexPropertyBatch{}, ErrUnavailable
}

func OpenOrderedProjections(context.Context, string, bool) (*ProjectionStore, error) {
	return nil, ErrUnavailable
}
func (*ProjectionStore) Close() error { return nil }
func (*ProjectionStore) Publish(context.Context, uint64, ProjectionView, uint64, []ProjectionChange) (uint64, error) {
	return 0, ErrUnavailable
}
func (*ProjectionStore) Point(context.Context, uint64, ProjectionView, *uint64, int64, uint64) (ProjectionPoint, error) {
	return ProjectionPoint{}, ErrUnavailable
}
func (*ProjectionStore) BatchPoints(context.Context, int64, []ProjectionPointRequest) ([]ProjectionPoint, error) {
	return nil, ErrUnavailable
}
func (*ProjectionStore) ScanRowIDs(context.Context, uint64, ProjectionView, *uint64, *ProjectionRowCursor, uint32) (ProjectionRowPage, error) {
	return ProjectionRowPage{}, ErrUnavailable
}
func (*ProjectionStore) ContainsRows(context.Context, uint64, ProjectionView, *uint64, []uint64) (ProjectionMembership, error) {
	return ProjectionMembership{}, ErrUnavailable
}

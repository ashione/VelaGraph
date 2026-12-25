package native

// ProjectionStore owns a pair-indexed collection of independently versioned
// ordered rows. All methods may be used concurrently with Close.
type ProjectionStore struct{ store Store }

type ProjectionView string

const (
	FirstView  ProjectionView = "first"
	SecondView ProjectionView = "second"
)

// ProjectionEntry is visible from From (inclusive) to To (exclusive).
type ProjectionEntry struct {
	ID   uint64 `json:"id"`
	From int64  `json:"from"`
	To   int64  `json:"to"`
}

// A nil Entries slice removes the row. A non-nil empty slice publishes a
// point-queryable row with no entries.
type ProjectionChange struct {
	ID      uint64
	Entries []ProjectionEntry
}

// IDs is nil for a missing row and non-nil for a present row.
type ProjectionPoint struct {
	Version uint64   `json:"version"`
	IDs     []uint64 `json:"ids"`
}

// MaxProjectionPoints bounds the number of row lookups per BatchPoints call.
const MaxProjectionPoints = 256

// ProjectionPointRequest selects a row. A nil Version selects the view head
// at the batch snapshot. An explicit zero selects the empty initial version.
type ProjectionPointRequest struct {
	Pair    uint64         `json:"pair"`
	View    ProjectionView `json:"view"`
	Version *uint64        `json:"version,omitempty"`
	ID      uint64         `json:"id"`
}

// ProjectionRowCursor pins the scope and publication across ScanRowIDs calls.
type ProjectionRowCursor struct {
	Pair    uint64         `json:"pair"`
	View    ProjectionView `json:"view"`
	Version uint64         `json:"version"`
	After   uint64         `json:"after"`
}
type ProjectionRowPage struct {
	Version uint64               `json:"version"`
	IDs     []uint64             `json:"ids"`
	Next    *ProjectionRowCursor `json:"next"`
}
type ProjectionMembership struct {
	Version uint64 `json:"version"`
	Present []bool `json:"present"`
}

package native

import "math/bits"

// VertexPropertyBatch holds one temporal read version and one row per input ID.
type VertexPropertyBatch struct {
	Version uint64
	Rows    []VertexPropertyRow
}

// VertexPropertyRow has nil Values for an absent vertex. Otherwise Values has
// one entry per requested key. A nil entry means missing, a non-nil Null is
// an explicitly stored null. All values are owned independently of the store.
type VertexPropertyRow struct {
	ID     uint64
	Values []*Value
}

// Validate the operation-specific layout after the common packed frame checks.
func (v *BatchView) vertexProperties(ids []uint64, width int, expected *uint64) (VertexPropertyBatch, error) {
	o, err := v.lock()
	if err != nil {
		return VertexPropertyBatch{}, err
	}
	defer o.mu.RUnlock()
	data := o.data
	version := packedWord(data, 8)
	if width < 1 || width > 64 || (expected != nil && version != *expected) ||
		packedWord(data, 16) != uint64(len(ids)) || packedWord(data, 40) != uint64(8*len(ids)) ||
		packedWord(data, 48) != 1 {
		return VertexPropertyBatch{}, corruptPacked()
	}
	result := VertexPropertyBatch{Version: version, Rows: make([]VertexPropertyRow, len(ids))}
	// Reserve one backing array for all present scalars, avoiding one allocation per cell.
	values := make([]Value, 0, packedWord(data, 24))
	for i, id := range ids {
		result.Rows[i].ID = id
		mask := packedWord(data, packedWord(data, 32)+8*uint64(i))
		first, n, err := resultRange(o, i)
		if err != nil {
			return VertexPropertyBatch{}, err
		}
		if n == 0 && mask == 0 {
			continue
		}
		at := o.rowStart + first*packedRow
		if mask>>width != 0 || n != 1+uint64(bits.OnesCount64(mask)) ||
			RowKind(packedWord(data, at)) != KindVertex || packedWord(data, at+8) != id {
			return VertexPropertyBatch{}, corruptPacked()
		}
		cells := make([]*Value, width)
		for mask != 0 {
			at += packedRow
			if kind := RowKind(packedWord(data, at)); kind < KindInteger || kind > KindText {
				return VertexPropertyBatch{}, corruptPacked()
			}
			values = append(values, rowOwned(data, at).Value)
			cells[bits.TrailingZeros64(mask)] = &values[len(values)-1]
			mask &= mask - 1
		}
		result.Rows[i].Values = cells
	}
	return result, nil
}

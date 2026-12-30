package velagraph

import (
	"bytes"
	"math"

	"github.com/ashione/VelaGraph/sdk/go/native"
)

// temporalWire recognizes a subset of serde_json::to_writer(ReadResult).
// Only exact ASCII literals and decimal integers can advance the cursor.
// Unrecognized input is retried from the beginning with the full decoder.
type temporalWire []byte

func (w *temporalWire) take(s string) bool {
	if len(*w) < len(s) || string((*w)[:len(s)]) != s {
		return false
	}
	*w = (*w)[len(s):]
	return true
}

func (w *temporalWire) unsigned() (uint64, bool) {
	b := *w
	if len(b) == 0 || b[0] < '0' || b[0] > '9' {
		return 0, false
	}
	n := uint64(b[0] - '0')
	i := 1
	// A zero must be followed immediately by the caller's delimiter.
	if n != 0 {
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			d := uint64(b[i] - '0')
			if n > math.MaxUint64/10 || n == math.MaxUint64/10 && d > math.MaxUint64%10 {
				return 0, false
			}
			n = n*10 + d
			i++
		}
	}
	*w = b[i:]
	return n, true
}

func (w *temporalWire) signed() (int64, bool) {
	negative := w.take("-")
	n, ok := w.unsigned()
	if negative {
		return -int64(n), ok && n > 0 && n <= 1<<63
	}
	return int64(n), ok && n <= math.MaxInt64
}

// Returned row slices and non-missing cells own their storage. Bound each
// allocation independently of untrusted lengths and allocate no scalar storage
// for missing cells. A full slice expression prevents appending into another row.
type temporalCells struct {
	refs   []*native.Value
	values []native.Value
	chunk  int
}

func (c *temporalCells) row(w *temporalWire, keys int) ([]*native.Value, bool) {
	if keys == 0 {
		return []*native.Value{}, true
	}
	if len(c.refs) < keys {
		c.refs = make([]*native.Value, c.chunk)
	}
	row := c.refs[:keys:keys]
	c.refs = c.refs[keys:]
	for i := range row {
		if i > 0 && !w.take(",") {
			return nil, false
		}
		if w.take("null") {
			continue
		}
		var x native.Value
		switch {
		case w.take(`{"Integer":`):
			n, ok := w.signed()
			if !ok || !w.take("}") {
				return nil, false
			}
			x = native.Integer(n)
		case w.take(`"Null"`):
			x = native.Null()
		case w.take(`{"Boolean":true}`):
			x = native.Boolean(true)
		case w.take(`{"Boolean":false}`):
			x = native.Boolean(false)
		default:
			return nil, false
		}
		if len(c.values) == 0 {
			c.values = make([]native.Value, c.chunk)
		}
		c.values[0] = x
		row[i] = &c.values[0]
		c.values = c.values[1:]
	}
	return row, true
}

const temporalRowPrefix = `{"start_index":`

func (w *temporalWire) neighbor(cells *temporalCells, keys int) (TemporalNeighbor, bool) {
	if !w.take(temporalRowPrefix) {
		return TemporalNeighbor{}, false
	}
	start, ok := w.unsigned()
	if !ok || start > math.MaxInt || !w.take(`,"depth":`) {
		return TemporalNeighbor{}, false
	}
	depth, ok := w.unsigned()
	if !ok || depth > math.MaxUint8 || !w.take(`,"id":`) {
		return TemporalNeighbor{}, false
	}
	id, ok := w.unsigned()
	if !ok || !w.take(`,"values":[`) {
		return TemporalNeighbor{}, false
	}
	values, ok := cells.row(w, keys)
	if !ok || !w.take("]}") {
		return TemporalNeighbor{}, false
	}
	return TemporalNeighbor{StartIndex: int(start), Depth: uint8(depth), ID: id, Values: values}, true
}

// decodeTemporalRead handles only a complete compact response. The caller
// still validates request identity, snapshot, start positions and hop bounds.
func decodeTemporalRead(body []byte, rowsCapacity int, keys int) (TemporalResult, bool) {
	w := temporalWire(body)
	if keys < 0 || keys > 64 || len(body) > temporalResponseLimit || !w.take(`{"request_id":`) {
		return TemporalResult{}, false
	}
	request, ok := w.unsigned()
	if !ok || !w.take(`,"version":`) {
		return TemporalResult{}, false
	}
	version, ok := w.unsigned()
	if !ok || !w.take(`,"valid_time":`) {
		return TemporalResult{}, false
	}
	valid, ok := w.signed()
	if !ok || !w.take(`,"rust_ns":`) {
		return TemporalResult{}, false
	}
	ns, ok := w.unsigned()
	if !ok || ns > math.MaxInt64 || !w.take(`,"rows":[`) {
		return TemporalResult{}, false
	}
	const maxRows = 10_000
	// A hint affects allocation only. Cap it using a lower bound on the
	// wire size of a row, including at least four bytes per projected key.
	if rowsCapacity <= 0 {
		rowsCapacity = bytes.Count(w, []byte(temporalRowPrefix))
	}
	const emptyRow = `{"start_index":0,"depth":0,"id":0,"values":[]}`
	n := min(rowsCapacity, maxRows, len(w)/(len(emptyRow)+4*keys))
	rows := make([]TemporalNeighbor, 0, n)
	cells := temporalCells{chunk: min(max(1, n)*keys, 512)}
	if !w.take("]}") {
		for {
			if len(rows) >= maxRows {
				return TemporalResult{}, false
			}
			row, ok := w.neighbor(&cells, keys)
			if !ok {
				return TemporalResult{}, false
			}
			rows = append(rows, row)
			if !w.take(",") {
				break
			}
		}
		if !w.take("]}") {
			return TemporalResult{}, false
		}
	}
	if len(w) != 0 {
		return TemporalResult{}, false
	}
	return TemporalResult{RequestID: request, Version: version, ValidTime: valid, RustNS: int64(ns), Rows: rows}, true
}

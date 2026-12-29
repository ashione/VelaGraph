// All state is synthetic. The reference model uses only the seed and the
// returned system version, never a second service read or a racing head value.
package main

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	vg "github.com/ashione/VelaGraph/sdk/go"
	"github.com/ashione/VelaGraph/sdk/go/native"
)

const effective = 10

type graph struct {
	config
	keep []bool
	base uint64
}

func fixture(c config) *graph {
	g := &graph{config: c, keep: make([]bool, c.Fanout)}
	order := rand.New(rand.NewSource(c.Seed)).Perm(c.Fanout)
	for _, i := range order[:c.matches()] {
		g.keep[i] = true
	}
	return g
}

// Each root reserves a spare leaf. Its first edge alternates between the
// original and spare target on each update. Other ranks never move.
func (g *graph) leaf(root, rank int, epoch uint64) uint64 {
	slot := rank
	if rank == 0 && epoch > 0 && ((epoch-1)/uint64(g.Roots))%2 == 0 {
		slot = g.Fanout
	}
	return uint64(g.Roots + 1 + root*(g.Fanout+1) + slot)
}

func (g *graph) branch(root, rank int, epoch uint64) []native.Mutation {
	id := g.leaf(root, rank, epoch)
	valid := &native.Interval{}
	if epoch > 0 {
		valid.From = effective
	}
	vertex := native.PutVertex(native.Vertex{ID: id, Properties: map[string]native.Value{
		"rank": native.Integer(int64(rank)), "keep": native.Boolean(g.keep[rank]), "epoch": native.Integer(int64(epoch)),
	}})
	edge := native.PutEdge(native.Edge{ID: uint64(1 + root*g.Fanout + rank), From: uint64(root + 1), To: id, Label: "link"})
	vertex.Valid, edge.Valid = valid, valid
	return []native.Mutation{vertex, edge}
}

func (g *graph) ingest(client *vg.TemporalClient) error {
	batch := native.WriteBatch{}
	flush := func() error {
		if len(batch.Mutations) == 0 {
			return nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		version, err := client.Commit(ctx, batch)
		if err != nil {
			return err
		}
		batch = native.WriteBatch{ExpectedVersion: version}
		return nil
	}
	for root := 0; root < g.Roots; root++ {
		v := native.PutVertex(native.Vertex{ID: uint64(root + 1)})
		v.Valid = &native.Interval{}
		batch.Mutations = append(batch.Mutations, v)
		for rank := 0; rank < g.Fanout; rank++ {
			if len(batch.Mutations) > 254 {
				if err := flush(); err != nil {
					return err
				}
			}
			batch.Mutations = append(batch.Mutations, g.branch(root, rank, 0)...)
		}
		if len(batch.Mutations) == 256 {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := flush(); err != nil {
		return err
	}
	g.base = batch.ExpectedVersion
	return nil
}

func (g *graph) query(random *rand.Rand, id uint64) vg.TemporalRead {
	label := "link"
	q := vg.TemporalRead{RequestID: id, ValidTime: effective, Starts: []uint64{uint64(1 + random.Intn(g.Roots))},
		Direction: "out", EdgeLabel: &label, MinHops: 1, MaxHops: 1, Keys: []string{"rank", "epoch"}}
	if random.Intn(100) < g.FilteredPct {
		q.Filter = &vg.TemporalFilter{Key: "keep", Value: native.Boolean(true)}
	}
	if random.Intn(100) < g.HistoricalPct {
		q.ValidTime = effective - 1
	}
	return q
}

func integer(cell *native.Value, want uint64) bool {
	if cell == nil {
		return false
	}
	v, ok := cell.Int64()
	return ok && v >= 0 && uint64(v) == want
}

func (g *graph) verify(q vg.TemporalRead, r vg.TemporalResult, floor, ceiling uint64) error {
	if r.Version < floor || r.Version > ceiling || r.RequestID != q.RequestID || r.ValidTime != q.ValidTime {
		return fmt.Errorf("read %d returned unexpected version or identity", q.RequestID)
	}
	root := int(q.Starts[0]) - 1
	updates := r.Version - g.base
	n := 0
	for rank := 0; rank < g.Fanout; rank++ {
		if q.Filter != nil && !g.keep[rank] {
			continue
		}
		epoch := uint64(0)
		if rank == 0 && q.ValidTime >= effective && updates > uint64(root) {
			epoch = updates - (updates-1-uint64(root))%uint64(g.Roots)
		}
		if n >= len(r.Rows) {
			return fmt.Errorf("read %d missing row %d", q.RequestID, n)
		}
		row := r.Rows[n]
		if row.StartIndex != 0 || row.Depth != 1 || row.ID != g.leaf(root, rank, epoch) ||
			len(row.Values) != 2 || !integer(row.Values[0], uint64(rank)) || !integer(row.Values[1], epoch) {
			return fmt.Errorf("read %d incorrect ordered row %d at version %d", q.RequestID, n, r.Version)
		}
		n++
	}
	if n != len(r.Rows) {
		return fmt.Errorf("read %d extra rows", q.RequestID)
	}
	return nil
}

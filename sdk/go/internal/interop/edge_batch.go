package main

import (
	"bytes"
	"context"
	"fmt"

	pb "github.com/ashione/VelaGraph/sdk/go/gen/managedv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Withhold one successful SDK response from the caller. The actual gRPC
// transport succeeded. Only the test oracle gets to see the original receipt.
type dropBatchAck struct {
	pb.WriteServiceClient
	receipt *pb.WriteResponse
}

func (d *dropBatchAck) Submit(ctx context.Context, req *pb.WriteRequest, opts ...grpc.CallOption) (*pb.WriteResponse, error) {
	check(d.receipt == nil, "second attempt through the one-shot adapter")
	reply, err := d.WriteServiceClient.Submit(ctx, req, opts...)
	check(err == nil && reply.GetCommitted().GetVisible(), "expected real visible batch commit: %v", err)
	identity(req.Context.Identity, reply.Identity)
	d.receipt = reply
	return nil, status.Error(codes.Unavailable, "test withheld the committed response")
}

func (c *client) edgeBatchChecks(partition uint32, first uint64) {
	entity := func(id uint64) *pb.Entity { return &pb.Entity{Partition: partition, Id: id} }
	from, to := entity(first+1), entity(first)
	// Avoid the two reports edges, including with a small custom -first-id.
	base := uint64(1)
	if first <= 4 {
		base = 10
	}
	amount := func(n int64) *pb.Property {
		return &pb.Property{Key: "amount", Value: &pb.Scalar{Kind: &pb.Scalar_Integer{Integer: n}}}
	}
	missing := &pb.Condition{Kind: &pb.Condition_Missing{Missing: &pb.Empty{}}}
	null := &pb.Scalar{Kind: &pb.Scalar_Null{Null: &pb.Empty{}}}
	batch := new(pb.ConditionalEdgeBatch)
	for i := range 4 {
		edge := &pb.Edge{Id: base + uint64(i), From: from, To: to, Label: "link", Properties: []*pb.Property{amount(10 + int64(i))}}
		condition := missing
		if i == 3 {
			edge.Properties = append(edge.Properties, &pb.Property{Key: "marker", Value: null})
			condition = &pb.Condition{Kind: &pb.Condition_Value{Value: null}}
		}
		c.commit("GoLink01", edge.Id, &pb.Mutation{Kind: &pb.Mutation_CreateEdge{CreateEdge: &pb.CreateEdge{Edge: edge}}})
		batch.Rows = append(batch.Rows, &pb.ConditionalPatch{
			Entity: entity(edge.Id),
			Conditions: []*pb.PropertyCondition{
				{Key: "marker", Condition: condition},
				{Key: "amount", Condition: &pb.Condition{Kind: &pb.Condition_Value{Value: amount(10 + int64(i)).Value}}},
			},
			Patch: &pb.Patch{Set: []*pb.Property{amount(110 + int64(i))}},
		})
	}
	validID := func(id []byte, size int) bool {
		return len(id) == size && !bytes.Equal(id, make([]byte, size))
	}
	open := func() *pb.FixedSession {
		req := &pb.FixedOpenRequest{Context: c.envelope(), TtlMillis: 60000}
		r, err := c.fixed.Open(c.ctx, req)
		check(err == nil && r.GetSession().GetVersion() > 0, "open latest batch view: %v", err)
		identity(req.Context.Identity, r.Identity)
		check(validID(r.Session.Incarnation, 16) && validID(r.Session.Token, 32), "invalid fixed session identity")
		return r.Session
	}
	verify := func(stage string, s *pb.FixedSession, version uint64, start int64) {
		check(s.Version == version, "expected V%d, got V%d", version, s.Version)
		query := func(id uint64, suffix string, traverse bool) []*pb.Row {
			q := &pb.Query{Partition: partition, Text: fmt.Sprintf("g.V(%d).%s", id, suffix)}
			req := &pb.FixedQueryRequest{Context: c.envelope(), Session: s, Query: q}
			call := c.fixed.Read
			if traverse {
				call = c.fixed.Traverse
			}
			r, err := call(c.ctx, req)
			check(err == nil && proto.Equal(r.GetSession(), s) && proto.Equal(r.GetQuery(), q), "batch read %s: %v", q.Text, err)
			identity(req.Context.Identity, r.Identity)
			check(r.Data != nil && r.Data.Completeness == pb.Completeness_UNVERIFIED && len(r.Data.Rows) == 4, "expected four rows for %s", q.Text)
			return r.Data.Rows
		}
		values := query(from.Id, "outE().values('amount')", false)
		out := query(from.Id, "out('link').path()", true)
		in := query(to.Id, "in('link').path()", true)
		var amounts [4]int64
		for i, row := range values {
			edge := entity(base + uint64(i))
			v := row.GetValue()
			amounts[i] = v.GetValue().GetInteger()
			check(proto.Equal(v.GetSource().GetEdge(), edge) && proto.Equal(v.GetValue(), amount(start+int64(i)).Value), "V%d edge %d: %v", version, edge.Id, v)
			forward, reverse := out[i].GetPath().GetElements(), in[i].GetPath().GetElements()
			check(len(forward) == 3 && proto.Equal(forward[0].GetVertex(), from) && proto.Equal(forward[1].GetEdge(), edge) && proto.Equal(forward[2].GetVertex(), to), "V%d outgoing path %d", version, i)
			check(len(reverse) == 3 && proto.Equal(reverse[0].GetVertex(), to) && proto.Equal(reverse[1].GetEdge(), edge) && proto.Equal(reverse[2].GetVertex(), from), "V%d incoming path %d", version, i)
		}
		fmt.Printf("Go edge batch %s V%d amounts=%v edges=%d..%d out=%d in=%d\n", stage, s.Version, amounts, base, base+3, len(out), len(in))
	}
	closeView := func(s *pb.FixedSession) {
		req := &pb.FixedCloseRequest{Context: c.envelope(), Session: s}
		r, err := c.fixed.Close(c.ctx, req)
		check(err == nil && proto.Equal(r.GetSession(), s), "close batch view: %v", err)
		identity(req.Context.Identity, r.Identity)
	}
	old := open()
	verify("before", old, old.Version, 10)
	id := []byte("GoBatch-00000001")
	command := &pb.Mutation{Kind: &pb.Mutation_PatchEdgesIf{PatchEdgesIf: batch}}
	request := func(m *pb.Mutation) *pb.WriteRequest {
		return &pb.WriteRequest{Context: c.envelope(), ExternalId: id, Mutation: m}
	}
	reject := func(req *pb.WriteRequest, reply *pb.WriteResponse, err error, reason pb.ErrorDetail_Reason) {
		check(reply == nil, "rejected batch returned a receipt")
		expectError(err, codes.FailedPrecondition, reason)
		identity(req.Context.Identity, status.Convert(err).Details()[0].(*pb.ErrorDetail).Identity)
	}
	wrong := proto.Clone(command).(*pb.Mutation)
	wrong.GetPatchEdgesIf().Rows[3].Conditions[0].Condition = missing
	req := request(wrong)
	r, err := c.write.Submit(c.ctx, req)
	reject(req, r, err, pb.ErrorDetail_PRECONDITION_FAILED)
	absent := c.status(id, wrong)
	check(absent.GetAbsent() != nil && absent.TransactionId == nil, "failed last condition registered a write")
	unchanged := open()
	verify("after-rejection", unchanged, old.Version, 10)
	closeView(unchanged)

	adapter := &dropBatchAck{WriteServiceClient: c.write}
	r, err = adapter.Submit(c.ctx, request(command))
	check(r == nil && status.Code(err) == codes.Unavailable, "unexpected application acknowledgment")
	found := c.status(id, command)
	check(found.GetCommitted().GetVisible() && found.GetCommitted().Ordinal == old.Version+1 && validID(found.TransactionId, 16), "unexpected recovered receipt: %v", found)
	same := func(r *pb.WriteResponse) bool {
		return bytes.Equal(r.ExternalId, id) && bytes.Equal(r.TransactionId, found.TransactionId) && proto.Equal(r.GetCommitted(), found.GetCommitted())
	}
	check(same(adapter.receipt), "status disagrees with withheld commit")
	// Prove the first write is already readable before replaying its now-stale conditions.
	recovered := open()
	verify("before-replay", recovered, old.Version+1, 110)
	closeView(recovered)
	req = request(command)
	r, err = c.write.Submit(c.ctx, req)
	check(err == nil && same(r), "confirmed batch replay: %v", err)
	identity(req.Context.Identity, r.Identity)
	changed := proto.Clone(command).(*pb.Mutation)
	changed.GetPatchEdgesIf().Rows[3].Patch.Set[0] = amount(999)
	reordered := proto.Clone(command).(*pb.Mutation)
	rows := reordered.GetPatchEdgesIf().Rows
	rows[0], rows[1] = rows[1], rows[0]
	for _, m := range []*pb.Mutation{changed, reordered} {
		req = request(m)
		r, err = c.write.Status(c.ctx, req)
		reject(req, r, err, pb.ErrorDetail_IDENTITY_MISMATCH)
		req = request(m)
		r, err = c.write.Submit(c.ctx, req)
		reject(req, r, err, pb.ErrorDetail_IDENTITY_MISMATCH)
	}
	check(same(c.status(id, command)), "batch decision changed after conflicts")
	latest := open()
	verify("after-replay", latest, old.Version+1, 110)
	verify("pinned", old, old.Version, 10)
	closeView(latest)
	closeView(old)
	fmt.Printf("Go edge batch: id=%s txn=%x ordinal=%d visible=%t withheld=1 status-matches-replay=true rejected-status=absent changed/reordered=rejected\n",
		id, found.TransactionId, found.GetCommitted().Ordinal, found.GetCommitted().Visible)
}

package velagraph

import (
	"context"
	"math"
	"testing"

	pb "github.com/ashione/VelaGraph/sdk/go/gen/projectionv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type batchStub struct {
	pb.ProjectionServiceClient
	calls  int
	header metadata.MD
	reply  *pb.ObserveBatchResponse
	err    error
}

func (s *batchStub) ObserveBatch(_ context.Context, _ *pb.ObserveBatchRequest, opts ...grpc.CallOption) (*pb.ObserveBatchResponse, error) {
	s.calls++
	for _, opt := range opts {
		if h, ok := opt.(grpc.HeaderCallOption); ok {
			*h.HeaderAddr = s.header
		}
	}
	return s.reply, s.err
}

func batchPair() (*pb.ObserveBatchRequest, *pb.ObserveBatchResponse) {
	target := &pb.Target{GraphId: 7, Generation: 4, Lineage: []byte("build"), Source: make([]byte, 16), Pair: proto.Uint64(0), View: pb.View_FIRST}
	req := &pb.ObserveBatchRequest{Target: target, MinimumOffset: proto.Uint64(41), Time: proto.Int64(0), RowIds: []uint64{0, 99, 0}, TimeoutMillis: 3000}
	empty := &pb.ObservedRow{Value: &pb.ObservedRow_Present{Present: &pb.ProjectionRow{}}}
	missing := &pb.ObservedRow{Value: &pb.ObservedRow_Missing{Missing: &pb.Empty{}}}
	rows := &pb.ObservedRows{Rows: []*pb.ObservedRow{empty, missing, empty}}
	return req, &pb.ObserveBatchResponse{Target: proto.Clone(target).(*pb.Target), AppliedOffset: 41, PartitionVersion: 2, Outcome: &pb.ObserveBatchResponse_Ready{Ready: rows}}
}

func TestObservePublishedBatchUsesOnlyItsOwnCall(t *testing.T) {
	req, reply := batchPair()
	s := &batchStub{reply: reply}
	observe := func() *uint64 {
		t.Helper()
		before := s.calls
		got, version, err := ObservePublishedBatch(context.Background(), s, req)
		if s.calls != before+1 || err != s.err || got != s.reply {
			t.Fatal("unexpected call count, response or error")
		}
		return version
	}
	for raw, want := range map[string]uint64{"0": 0, "3": 3, "18446744073709551615": math.MaxUint64} {
		s.header = metadata.Pairs(publishedVersionHeader, raw)
		if v := observe(); v == nil || *v != want {
			t.Errorf("version %q not recognized", raw)
		}
	}
	for _, values := range [][]string{nil, {""}, {"3", "3"}, {"3", "4"}, {"3,4"}, {"03"}, {"+3"}, {"-1"}, {" 3"}, {"3 "}, {"3.0"}, {"0x3"}, {"18446744073709551616"}} {
		s.header = metadata.MD{publishedVersionHeader: values}
		if observe() != nil {
			t.Errorf("accepted %q", values)
		}
	}
	// Ordinary fixed reads and replay beyond a witnessed cut have no version header.
	s.header = nil
	s.reply.AppliedOffset++
	s.reply.PartitionVersion++
	if observe() != nil {
		t.Fatal("borrowed a previous version")
	}
	s.reply = nil
	s.header = metadata.Pairs(publishedVersionHeader, "3")
	s.err = status.Error(codes.Unavailable, "not visible")
	if observe() != nil {
		t.Fatal("used headers from a failed RPC")
	}
}

func TestPublishedBatchRequiresMatchingReadyRows(t *testing.T) {
	header := metadata.Pairs(publishedVersionHeader, "3")
	for name, change := range map[string]func(*pb.ObserveBatchResponse){
		"target":      func(r *pb.ObserveBatchResponse) { r.Target = nil },
		"graph":       func(r *pb.ObserveBatchResponse) { r.Target.GraphId++ },
		"generation":  func(r *pb.ObserveBatchResponse) { r.Target.Generation++ },
		"lineage":     func(r *pb.ObserveBatchResponse) { r.Target.Lineage[0]++ },
		"source":      func(r *pb.ObserveBatchResponse) { r.Target.Source[0]++ },
		"pair":        func(r *pb.ObserveBatchResponse) { r.Target.Pair = nil },
		"view":        func(r *pb.ObserveBatchResponse) { r.Target.View = pb.View_SECOND },
		"behind":      func(r *pb.ObserveBatchResponse) { r.AppliedOffset-- },
		"pending":     func(r *pb.ObserveBatchResponse) { r.Outcome = &pb.ObserveBatchResponse_Pending{Pending: &pb.Empty{}} },
		"absent":      func(r *pb.ObserveBatchResponse) { r.Outcome = nil },
		"short":       func(r *pb.ObserveBatchResponse) { r.GetReady().Rows = r.GetReady().Rows[:2] },
		"nil row":     func(r *pb.ObserveBatchResponse) { r.GetReady().Rows[1] = nil },
		"no value":    func(r *pb.ObserveBatchResponse) { r.GetReady().Rows[1].Value = nil },
		"nil present": func(r *pb.ObserveBatchResponse) { r.GetReady().Rows[1].Value = &pb.ObservedRow_Present{} },
		"nil missing": func(r *pb.ObserveBatchResponse) { r.GetReady().Rows[1].Value = &pb.ObservedRow_Missing{} },
	} {
		t.Run(name, func(t *testing.T) {
			req, reply := batchPair()
			change(reply)
			if publishedBatchGraphVersion(req, reply, header) != nil {
				t.Fatal("unexpected publication")
			}
		})
	}
	req, reply := batchPair()
	req.MinimumOffset = nil
	if publishedBatchGraphVersion(req, reply, header) != nil {
		t.Fatal("missing floor")
	}
	req.MinimumOffset = proto.Uint64(0)
	if v := publishedBatchGraphVersion(req, reply, header); v == nil || *v != 3 {
		t.Fatal("covered zero floor")
	}
	if publishedBatchGraphVersion(req, nil, header) != nil {
		t.Fatal("missing response")
	}
	req.Target = nil
	if publishedBatchGraphVersion(req, reply, header) != nil {
		t.Fatal("missing request target")
	}
	req, reply = batchPair()
	req.RowIds = nil
	reply.GetReady().Rows = nil
	if publishedBatchGraphVersion(req, reply, header) != nil {
		t.Fatal("empty request")
	}
}

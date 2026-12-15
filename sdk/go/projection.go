package velagraph

import (
	"context"
	"errors"
	"strconv"

	pb "github.com/ashione/VelaGraph/sdk/go/gen/projectionv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

const publishedVersionHeader = "velagraph-published-graph-version"

// ObservePublishedBatch calls ObserveBatch once on a trusted projection listener.
// The caller supplies the exact target and inclusive source floor. Keep the
// returned graph version with this response only. A nil version leaves publication
// unconfirmed, even if ordinary rows are ready. RPC errors are returned unchanged.
func ObservePublishedBatch(ctx context.Context, client pb.ProjectionServiceClient, req *pb.ObserveBatchRequest) (*pb.ObserveBatchResponse, *uint64, error) {
	if client == nil || req == nil {
		return nil, nil, errors.New("missing projection client or batch request")
	}
	var header metadata.MD
	reply, err := client.ObserveBatch(ctx, req, grpc.Header(&header))
	if err != nil {
		return nil, nil, err
	}
	return reply, publishedBatchGraphVersion(req, reply, header), nil
}

func publishedBatchGraphVersion(req *pb.ObserveBatchRequest, reply *pb.ObserveBatchResponse, header metadata.MD) *uint64 {
	if req.GetTarget() == nil || !proto.Equal(req.Target, reply.GetTarget()) ||
		req.MinimumOffset == nil || reply.AppliedOffset < *req.MinimumOffset || len(req.RowIds) == 0 {
		return nil
	}
	ready, ok := reply.Outcome.(*pb.ObserveBatchResponse_Ready)
	if !ok || ready == nil || len(ready.Ready.GetRows()) != len(req.RowIds) {
		return nil
	}
	for _, row := range ready.Ready.Rows {
		switch v := row.GetValue().(type) {
		case *pb.ObservedRow_Missing:
			if v == nil || v.Missing == nil {
				return nil
			}
		case *pb.ObservedRow_Present:
			if v == nil || v.Present == nil {
				return nil
			}
		default:
			return nil
		}
	}
	values := header.Get(publishedVersionHeader)
	if len(values) != 1 {
		return nil
	}
	version, err := strconv.ParseUint(values[0], 10, 64)
	if err != nil || strconv.FormatUint(version, 10) != values[0] {
		return nil
	}
	return &version
}

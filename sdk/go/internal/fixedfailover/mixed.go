package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/ashione/VelaGraph/sdk/go"
	pb "github.com/ashione/VelaGraph/sdk/go/gen/managedv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// The SDK owns nonce generation. Capture the exact outgoing unary request without
// changing it or manufacturing a reply. Calls in this probe are sequential.
func mixedLinks(endpoint string, version uint64, minority bool) error {
	var sent *pb.GraphExecuteRequest
	calls := 0
	intercept := func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		r, ok := req.(*pb.GraphExecuteRequest)
		if !ok || method != pb.GraphService_Execute_FullMethodName {
			return fmt.Errorf("unexpected method %s", method)
		}
		sent = proto.Clone(r).(*pb.GraphExecuteRequest)
		calls++
		return invoke(ctx, method, req, reply, conn, opts...)
	}
	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithUnaryInterceptor(intercept))
	if err != nil {
		return err
	}
	defer conn.Close()
	binding := fixtureBinding()
	client, err := velagraph.NewClient(conn, binding)
	if err != nil {
		return err
	}
	previous := []byte(nil)
	for i := 0; i < 2; i++ {
		start := time.Now()
		result, callErr := client.At(version).V(8, 1).Out("links").Path().Execute(context.Background())
		elapsed := time.Since(start)
		identity := sent.GetContext().GetIdentity()
		nonce := identity.GetRequestId()
		if calls != i+1 || len(nonce) != 16 || bytes.Equal(nonce, previous) || !proto.Equal(identity.GetBinding(), binding) || sent.GetRead().GetExact() != version {
			return fmt.Errorf("missing, repeated, or mismatched outgoing request identity")
		}
		previous = bytes.Clone(nonce)
		want := [][]string{{"v8/1", "e8/11", "v8/2"}, {"v8/1", "e8/12", "v7/1"}}
		receipt := map[string]any{"rpc": pb.GraphService_Execute_FullMethodName, "version": version, "label": "links", "sent_nonce": hex.EncodeToString(nonce), "go_rpc_us": elapsed.Microseconds(), "expected": want}
		if minority {
			detail, err := mixedRejection(result, callErr, identity)
			if err != nil {
				return err
			}
			receipt["returned_nonce"] = hex.EncodeToString(detail.Identity.RequestId)
			receipt["status"] = status.Code(callErr).String()
			receipt["error"] = detail.Reason.String()
			receipt["response"] = nil
		} else {
			if callErr != nil {
				return callErr
			}
			if result.GetVersion() != version || !proto.Equal(result.GetIdentity(), identity) || len(result.GetData().GetRows()) != len(want) {
				return fmt.Errorf("wrong mixed-path version, identity or row count: %v", result)
			}
			var paths [][]string
			for j, row := range result.Data.Rows {
				var path []string
				for _, e := range row.GetPath().GetElements() {
					path = append(path, element(e))
				}
				if !slices.Equal(path, want[j]) {
					return fmt.Errorf("row %d got %v want %v", j, path, want[j])
				}
				paths = append(paths, path)
			}
			receipt["returned_nonce"] = hex.EncodeToString(result.Identity.RequestId)
			receipt["paths"] = paths
		}
		if err := json.NewEncoder(os.Stdout).Encode(receipt); err != nil {
			return err
		}
	}
	return nil
}

func mixedRejection(result *pb.GraphExecuteResponse, err error, sent *pb.CallIdentity) (*pb.ErrorDetail, error) {
	if err == nil || result != nil {
		return nil, fmt.Errorf("minority returned data or success: %v", result)
	}
	if _, checkErr := reject(err, sent.GetBinding()); checkErr != nil {
		return nil, checkErr
	}
	details := status.Convert(err).Details()
	if len(details) != 1 {
		return nil, fmt.Errorf("expected one identified error detail")
	}
	detail, ok := details[0].(*pb.ErrorDetail)
	if !ok || !proto.Equal(detail.GetIdentity(), sent) {
		return nil, fmt.Errorf("error identity differs from outgoing request")
	}
	return detail, nil
}

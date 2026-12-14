// Command fixedfailover checks the public Go SDK against the fixed_read.py fixture.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"slices"

	"github.com/ashione/VelaGraph/sdk/go"
	pb "github.com/ashione/VelaGraph/sdk/go/gen/managedv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func fixtureBinding() *pb.Binding {
	return &pb.Binding{AuthorityShard: 9, AuthorityMode: bytes.Repeat([]byte{9}, 16), CoordinatorShard: 9, CoordinatorEpoch: 1,
		CapacityProfile: pb.CapacityProfile_LEGACY_COUNT_V1, Mapping: pb.Mapping_PARTITION_EQUALS_SHARD_V1,
		Members: []*pb.BindingMember{{Shard: 7, Epoch: 1, Mode: bytes.Repeat([]byte{7}, 16)}, {Shard: 8, Epoch: 1, Mode: bytes.Repeat([]byte{8}, 16)}}}
}

func element(e *pb.QualifiedElement) string {
	if v := e.GetVertex(); v != nil {
		return fmt.Sprintf("v%d/%d", v.Partition, v.Id)
	}
	if edge := e.GetEdge(); edge != nil {
		return fmt.Sprintf("e%d/%d", edge.Partition, edge.Id)
	}
	return "missing"
}

func reject(err error, binding *pb.Binding) (string, error) {
	s := status.Convert(err)
	for _, detail := range s.Details() {
		d, ok := detail.(*pb.ErrorDetail)
		if !ok || !proto.Equal(d.GetIdentity().GetBinding(), binding) || len(d.GetIdentity().GetRequestId()) != 16 {
			continue
		}
		if (s.Code() == codes.Unavailable && (d.Reason == pb.ErrorDetail_OUTCOME_UNKNOWN || d.Reason == pb.ErrorDetail_QUERY_UNAVAILABLE)) || (s.Code() == codes.DeadlineExceeded && d.Reason == pb.ErrorDetail_QUERY_DEADLINE) {
			return d.Reason.String(), nil
		}
	}
	return "", fmt.Errorf("expected identified quorum failure, got %v", err)
}

func run(endpoint string, minority bool) error {
	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	binding := fixtureBinding()
	client, err := velagraph.NewClient(conn, binding)
	if err != nil {
		return err
	}
	fixed := client.At(8)
	for _, tc := range []struct {
		first, second string
		firstID       int
		secondIDs     []int
	}{
		{"knows", "mentors", 10, []int{10, 14}}, {"ignores", "ignores", 11, []int{15}},
	} {
		for _, reverse := range []bool{false, true} {
			q := fixed.V(7, 1).Out(tc.first).Out(tc.second)
			if reverse {
				q = fixed.V(7, 2).In(tc.second).In(tc.first)
			}
			result, err := q.Path().Execute(context.Background())
			receipt := map[string]any{"labels": []string{tc.first, tc.second}, "reverse": reverse, "requested_version": 8}
			if minority {
				if result != nil || err == nil {
					return fmt.Errorf("minority returned a response: %v", result)
				}
				reason, e := reject(err, binding)
				if e != nil {
					return e
				}
				receipt["error"] = reason
			} else {
				if err != nil {
					return err
				}
				rows := result.GetData().GetRows()
				if len(rows) != len(tc.secondIDs) {
					return fmt.Errorf("unexpected path count: %v", rows)
				}
				actual := make([][]string, 0, len(rows))
				for i, row := range rows {
					want := []string{"v7/1", fmt.Sprintf("e7/%d", tc.firstID), "v8/1", fmt.Sprintf("e8/%d", tc.secondIDs[i]), "v7/2"}
					if reverse {
						slices.Reverse(want)
					}
					var got []string
					for _, e := range row.GetPath().GetElements() {
						got = append(got, element(e))
					}
					if !slices.Equal(got, want) {
						return fmt.Errorf("got %v, want %v", got, want)
					}
					actual = append(actual, got)
				}
				receipt["version"] = result.GetVersion()
				receipt["paths"] = actual
			}
			if err := json.NewEncoder(os.Stdout).Encode(receipt); err != nil {
				return err
			}
		}
	}
	return nil
}

func main() {
	endpoint := flag.String("endpoint", "", "public gRPC endpoint")
	minority := flag.Bool("minority", false, "expect identified query rejection")
	mixed := flag.Uint64("mixed-version", 0, "check the mixed links fixture at this exact committed version")
	flag.Parse()
	if *endpoint == "" {
		log.Fatal("missing endpoint")
	}
	if *mixed != 0 {
		if err := mixedLinks(*endpoint, *mixed, *minority); err != nil {
			log.Fatal(err)
		}
		return
	}
	if err := run(*endpoint, *minority); err != nil {
		log.Fatal(err)
	}
}

package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/ashione/VelaGraph/sdk/go"
	pb "github.com/ashione/VelaGraph/sdk/go/gen/projectionv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

// The Rust fixture supplies its admitted G4 target and independently pinned graph version.
func checkProjection(endpoint, path string, version uint64) {
	data, err := os.ReadFile(path)
	check(err == nil, "projection target file: %v", err)
	target := new(pb.Target)
	err = proto.Unmarshal(data, target)
	check(err == nil && target.GraphId == 7 && target.Generation == 4 && len(target.Lineage) > 0 &&
		bytes.Equal(target.Source, bytes.Repeat([]byte{21}, 16)) && target.Pair != nil &&
		*target.Pair == 0 && target.View == pb.View_FIRST, "unexpected projection target: %v", err)
	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	check(err == nil, "projection client: %v", err)
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client := pb.NewProjectionServiceClient(conn)
	for _, floor := range []uint64{90, 41} {
		req := &pb.ObserveBatchRequest{Target: target, MinimumOffset: &floor, Time: proto.Int64(0), RowIds: []uint64{0, 0, 99}, TimeoutMillis: 3000}
		reply, graph, err := velagraph.ObservePublishedBatch(ctx, client, req)
		check(err == nil && proto.Equal(reply.GetTarget(), target) && reply.AppliedOffset == 41 && reply.PartitionVersion == 2, "wrong projection observation at floor %d: %v", floor, err)
		if floor == 90 {
			check(reply.GetPending() != nil && graph == nil, "retired source floor was satisfied")
			fmt.Println("Go projection G4 floor=90 offset=41 native=2 pending graph=unknown")
			continue
		}
		rows := reply.GetReady().GetRows()
		check(graph != nil && *graph == version && len(rows) == 3 && rows[2].GetMissing() != nil &&
			slices.Equal(rows[0].GetPresent().GetIds(), []uint64{200}) &&
			slices.Equal(rows[1].GetPresent().GetIds(), []uint64{200}), "wrong version or ordered rows at graph V%d", version)
		fmt.Printf("Go projection G4 floor=41 offset=41 native=2 graph=%d rows=[200,200,missing]\n", *graph)
	}
}

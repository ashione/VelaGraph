package main

import (
	"bytes"
	"testing"

	pb "github.com/ashione/VelaGraph/sdk/go/gen/managedv1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMixedRejectionRequiresExactIdentityAndNoData(t *testing.T) {
	sent := &pb.CallIdentity{Binding: fixtureBinding(), RequestId: bytes.Repeat([]byte{1}, 16)}
	other := &pb.CallIdentity{Binding: fixtureBinding(), RequestId: bytes.Repeat([]byte{2}, 16)}
	withID := func(id *pb.CallIdentity) error {
		s, err := status.New(codes.Unavailable, "unavailable").WithDetails(&pb.ErrorDetail{Identity: id, Reason: pb.ErrorDetail_OUTCOME_UNKNOWN})
		if err != nil {
			t.Fatal(err)
		}
		return s.Err()
	}
	for _, tc := range []struct {
		name   string
		result *pb.GraphExecuteResponse
		err    error
		wantOK bool
	}{
		{"matched", nil, withID(sent), true}, {"other request", nil, withID(other), false},
		{"unidentified transport error", nil, status.Error(codes.Unavailable, "unavailable"), false},
		{"empty success", &pb.GraphExecuteResponse{}, nil, false}, {"response alongside error", &pb.GraphExecuteResponse{}, withID(sent), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := mixedRejection(tc.result, tc.err, sent)
			if (err == nil) != tc.wantOK {
				t.Fatalf("unexpected verdict: %v", err)
			}
		})
	}
}

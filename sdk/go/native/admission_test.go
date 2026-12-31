package native

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
)

func TestCheckJSONInput(t *testing.T) {
	const limit = 2 << 20
	vertex := PutVertex(Vertex{Labels: []string{"A"}, Properties: map[string]Value{"k": Text(strings.Repeat("v", limit/2))}})
	edge := PutEdge(Edge{Label: "link", Properties: map[string]Value{"key": Text("x")}})
	for _, tc := range []struct {
		name  string
		batch WriteBatch
		code  Code
	}{
		{"aggregate", WriteBatch{Mutations: []Mutation{vertex, vertex}}, CodeLimit},
		{"invalid key", WriteBatch{Mutations: []Mutation{PutVertex(Vertex{Properties: map[string]Value{"\xfe": Null()}})}}, CodeInvalidArgument},
		{"nonfinite", WriteBatch{Mutations: []Mutation{PutEdge(Edge{Label: "link", Properties: map[string]Value{"key": Real(math.Inf(1))}})}}, CodeInvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var e *Error
			if err := tc.batch.CheckJSONInput(limit); !errors.As(err, &e) || e.Code != tc.code {
				t.Fatalf("want %d, got %v", tc.code, err)
			}
		})
	}
	b := WriteBatch{Metadata: Bytes{0, 255}, Mutations: []Mutation{vertex, edge, DeleteVertex(1), DeleteEdge(1)}}
	data, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.CheckJSONInput(len(data)); err != nil {
		t.Fatalf("valid exact-size JSON rejected: %v", err)
	}
	// Native admission still reserves worst-case escapes for each occurrence.
	b.Mutations = make([]Mutation, 11)
	for i := range b.Mutations {
		b.Mutations[i] = vertex
	}
	var e *Error
	if err := checkBatch(b); !errors.As(err, &e) || e.Code != CodeLimit {
		t.Fatalf("native wire ceiling: %v", err)
	}
}

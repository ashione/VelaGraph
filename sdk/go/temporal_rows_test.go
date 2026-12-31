package velagraph

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/ashione/VelaGraph/sdk/go/native"
)

// Replay a complete HTTP body in memory. This isolates SDK work from socket
// latency and server execution without changing Read or its decoding rules.
type temporalReplay string

func (body temporalReplay) RoundTrip(r *http.Request) (*http.Response, error) {
	defer r.Body.Close()
	if _, err := io.Copy(io.Discard, r.Body); err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: http.StatusOK, ContentLength: -1,
		Body: io.NopCloser(strings.NewReader(string(body)))}, nil
}

func (body temporalReplay) client() *TemporalClient {
	return &TemporalClient{endpoint: "http://127.0.0.1:1", client: &http.Client{Transport: body}}
}

func TestTemporalReadRetainsOwnedRows(t *testing.T) {
	const envelope = `{"request_id":0,"version":1,"valid_time":0,"rust_ns":1,"rows":[%s]}`
	const row = `{"start_index":0,"depth":0,"id":7,"values":[{"Text":"original"},null,"Null"]}`
	q := TemporalRead{Starts: []uint64{7}, Direction: "out", Keys: []string{"a", "b", "c"}}
	read := func(body string) (TemporalResult, error) {
		return temporalReplay(body).client().Read(context.Background(), q)
	}
	first, err := read(fmt.Sprintf(envelope, row))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := read(fmt.Sprintf(envelope, strings.Replace(row, "original", "modified", 1))); err != nil {
		t.Fatal(err)
	}
	if _, err := read(fmt.Sprintf(envelope, "")); err != nil {
		t.Fatal(err)
	}
	values := first.Rows[0].Values
	if *values[0] != native.Text("original") || values[1] != nil || *values[2] != native.Null() {
		t.Fatalf("retained values changed: %v", values)
	}
	for _, bad := range []string{
		fmt.Sprintf(envelope, row) + "{}",
		fmt.Sprintf(envelope, strings.Replace(row, `"id"`, `"extra":1,"id"`, 1)),
		fmt.Sprintf(envelope, row) + strings.Repeat(" ", temporalResponseLimit),
	} {
		if _, err := read(bad); err == nil {
			t.Fatal("accepted invalid or oversized response")
		}
	}
}

func BenchmarkTemporalReadReplay(b *testing.B) {
	for _, n := range []int{32, 64} {
		b.Run(fmt.Sprintf("%dRows", n), func(b *testing.B) {
			rows := make([]string, n)
			for i := range rows {
				rows[i] = fmt.Sprintf(`{"start_index":0,"depth":1,"id":%d,"values":[{"Integer":%d},{"Integer":123}]}`, i+2, i)
			}
			body := temporalReplay(`{"request_id":1,"version":42,"valid_time":10,"rust_ns":1,"rows":[` +
				strings.Join(rows, ",") + `]}`)
			client := body.client()
			q := TemporalRead{RequestID: 1, Starts: []uint64{1}, Direction: "out", ValidTime: 10,
				MinHops: 1, MaxHops: 1, Keys: []string{"rank", "epoch"}}
			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				result, err := client.Read(context.Background(), q)
				if err != nil || len(result.Rows) != n {
					b.Fatalf("unexpected replay: rows=%d err=%v", len(result.Rows), err)
				}
			}
		})
	}
}

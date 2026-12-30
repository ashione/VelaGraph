package velagraph

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
)

const compactEnvelope = `{"request_id":18446744073709551615,"version":9007199254740993,"valid_time":-9223372036854775808,"rust_ns":9223372036854775807,"rows":[%s]}`
const compactRow = `{"start_index":0,"depth":0,"id":18446744073709551615,"values":[{"Integer":-9223372036854775808},{"Boolean":true},"Null",null]}`
const secondCompactRow = `{"start_index":3,"depth":255,"id":0,"values":[null,"Null",{"Boolean":false},{"Integer":9223372036854775807}]}`

func compactBody(n int, row string) []byte {
	return []byte(fmt.Sprintf(compactEnvelope, strings.TrimSuffix(strings.Repeat(row+",", n), ",")))
}

// Every accepted body must agree with the full native scalar decoder and
// reproduce the canonical response byte for byte, including null vs "Null".
func checkCompactRead(t *testing.T, body []byte, keys, hint int, got TemporalResult) {
	t.Helper()
	var want TemporalResult
	d := json.NewDecoder(bytes.NewReader(body))
	d.DisallowUnknownFields()
	if err := d.Decode(&want); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("decode disagrees with encoding/json: %v, rows=%d, hint=%d", err, len(got.Rows), hint)
	}
	wire, err := json.Marshal(got)
	if err != nil || !bytes.Equal(body, wire) {
		t.Fatalf("noncanonical fast-path result: %v", err)
	}
	for i, row := range got.Rows {
		if len(row.Values) != keys || row.Values == nil || cap(row.Values) != keys {
			t.Fatalf("row %d: invalid or shared projection bounds", i)
		}
	}
}

func TestTemporalDecodeCanonical(t *testing.T) {
	for _, tc := range []struct {
		body []byte
		keys int
	}{
		{compactBody(0, ""), 64},
		{compactBody(1, `{"start_index":0,"depth":0,"id":0,"values":[]}`), 0},
		{compactBody(1, compactRow+","+secondCompactRow), 4},
		{compactBody(257, compactRow), 4},
		{compactBody(10, `{"start_index":1,"depth":1,"id":1,"values":[`+strings.Repeat("null,", 63)+`"Null"]}`), 64},
	} {
		for _, hint := range []int{0, 1, -1, math.MaxInt} {
			got, ok := decodeTemporalRead(tc.body, hint, tc.keys)
			if !ok {
				t.Fatalf("missed compact response of %d bytes with hint %d", len(tc.body), hint)
			}
			checkCompactRead(t, tc.body, tc.keys, hint, got)
		}
	}
}

func TestTemporalDecodeOwned(t *testing.T) {
	body := compactBody(2, compactRow)
	got, ok := decodeTemporalRead(body, 0, 4)
	if !ok || len(got.Rows) != 2 {
		t.Fatal("missed repeated row")
	}
	clear(body)
	first, second := got.Rows[0].Values, got.Rows[1].Values
	want := *second[0]
	*first[0] = *first[1]
	first[1] = nil
	if *second[0] != want || second[1] == nil || second[2] == nil || second[3] != nil {
		t.Fatal("row storage reused across walk occurrences")
	}
}

func TestTemporalDecodeFallback(t *testing.T) {
	reject := func(body []byte, keys int) {
		t.Helper()
		before := bytes.Clone(body)
		if got, ok := decodeTemporalRead(body, 0, keys); ok || !reflect.DeepEqual(got, TemporalResult{}) || !bytes.Equal(body, before) {
			t.Fatalf("accepted, modified or returned partial data for %q", body[:min(200, len(body))])
		}
	}
	body := compactBody(1, compactRow+","+secondCompactRow)
	for i := range body {
		reject(body[:i], 4)
	}
	for _, k := range []int{-1, 3, 5, 65} {
		reject(body, k)
	}
	for _, extra := range []string{" ", "\n", "{}", "\x00"} {
		reject(append(bytes.Clone(body), extra...), 4)
	}
	for _, change := range [][2]string{
		{`"version":`, `"version":0,"version":`},
		{`"version":`, `"unknown":0,"version":`},
		{`"version":`, `"version": `},
		{`18446744073709551615`, `18446744073709551616`},
		{`"valid_time":-9223372036854775808`, `"valid_time":-9223372036854775809`},
		{`"rust_ns":9223372036854775807`, `"rust_ns":9223372036854775808`},
		{`"rust_ns":9223372036854775807`, `"rust_ns":-1`},
		{`"start_index":0`, `"start_index":9223372036854775808`},
		{`"start_index":0,"depth":0`, `"depth":0,"start_index":0`},
		{`"depth":255`, `"depth":256`},
		{`"id":0`, `"id":-1`},
		{`{"Boolean":false}`, `{"Boolean":0}`},
		{`{"Boolean":false}`, `{"Text":"valid fallback"}`},
		{`{"Boolean":false}`, `{"Real":1.25}`},
		{`"Null"`, `"null"`},
		{`null`, `null,`},
	} {
		reject(bytes.Replace(body, []byte(change[0]), []byte(change[1]), 1), 4)
	}
	for _, n := range []string{"", "0.0", "1e2", "+1", "01", "-0", "-01", "null", "9223372036854775808", "-9223372036854775809"} {
		reject(bytes.Replace(body, []byte(`"Integer":-9223372036854775808`), []byte(`"Integer":`+n), 1), 4)
	}
	const empty = `{"start_index":0,"depth":0,"id":0,"values":[]}`
	if got, ok := decodeTemporalRead(compactBody(10_000, empty), 0, 0); !ok || len(got.Rows) != 10_000 {
		t.Fatal("missed maximum row count")
	}
	reject(compactBody(10_001, empty), 0)
}

func FuzzTemporalDecode(f *testing.F) {
	f.Add(compactBody(1, compactRow+","+secondCompactRow), 4, 0)
	f.Add(compactBody(0, ""), 0, 1)
	f.Add([]byte(`{"request_id":0,"version":0,"valid_time":0,"rust_ns":0,"rows":[{"start_index":0,"depth":0,"id":0,"values":[{"Integer":0}]}]}`), 1, 0)
	f.Fuzz(func(t *testing.T, body []byte, keys, hint int) {
		if got, ok := decodeTemporalRead(body, hint, keys); ok {
			checkCompactRead(t, body, keys, hint, got)
		}
	})
}

func BenchmarkTemporalDecode(b *testing.B) {
	for _, n := range []int{32, 64} {
		body := compactBody(n, compactRow)
		b.Run(fmt.Sprintf("%dRows/Compact", n), func(b *testing.B) {
			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				got, ok := decodeTemporalRead(body, 0, 4)
				if !ok || len(got.Rows) != n {
					b.Fatal("compact decode failed")
				}
			}
		})
		b.Run(fmt.Sprintf("%dRows/JSON", n), func(b *testing.B) {
			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var got TemporalResult
				dec := json.NewDecoder(bytes.NewReader(body))
				dec.DisallowUnknownFields()
				if err := dec.Decode(&got); err != nil || len(got.Rows) != n {
					b.Fatalf("JSON decode: %v", err)
				}
			}
		})
	}
}

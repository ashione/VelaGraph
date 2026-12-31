package native

import (
	"encoding/json"
	"reflect"
	"testing"
)

// Compare compact and malformed encodings with the original strict tag
// decoder. Exercise direct UnmarshalJSON calls as well as json.Unmarshal.
func FuzzValueIntegerDecode(f *testing.F) {
	for _, payload := range []string{
		"0", "-0", "-1", "9007199254740993", "-9223372036854775808", "9223372036854775807",
		"-9223372036854775809", "9223372036854775808", " 12 ", "+1", "00", "-01", "1.0", "1e3",
		"", "null", "true", `"7"`, `0,"Integer":1`, `0,"Text":"x"`, "0}{}", "0\x00",
	} {
		f.Add(payload)
	}
	f.Fuzz(func(t *testing.T, payload string) {
		b := []byte(`{"Integer":` + payload + `}`)
		before := Text("untouched")
		got, want := before, before
		err := got.UnmarshalJSON(b)
		_, data, refErr := decodeVariant(b)
		if refErr == nil {
			var n int64
			if refErr = json.Unmarshal(data, &n); refErr == nil {
				want = Integer(n)
			}
		}
		if got != want || reflect.TypeOf(err) != reflect.TypeOf(refErr) {
			t.Fatalf("%q: got %+v, %v; want %+v, %v", b, got, err, want, refErr)
		}
	})
}

func TestValueDecodeMixed(t *testing.T) {
	const data = `[{"Integer":-9223372036854775808},{"Integer":9223372036854775807},
		{"Integer":-0},{"\u0049nteger": 42},{"Boolean":true},{"Boolean":false},
		{"Boolean": true},"Null",{"Real":1.5},{"Text":"a\"b"}]`
	want := []Value{Integer(-1 << 63), Integer(1<<63 - 1), Integer(0), Integer(42),
		Boolean(true), Boolean(false), Boolean(true), Null(), Real(1.5), Text(`a"b`)}
	var got []Value
	if err := json.Unmarshal([]byte(data), &got); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("mixed scalar decode: %+v, %v", got, err)
	}
	for _, raw := range []string{`{"Boolean":1}`, `{"Boolean":null}`, `{"Boolean":false,"Boolean":true}`, `{"Boolean":true}{}`} {
		v := Integer(5)
		if err := v.UnmarshalJSON([]byte(raw)); err == nil || v != Integer(5) {
			t.Fatalf("accepted or partially applied %q", raw)
		}
	}
}

// Both cases include the standard library's JSON validation and a fresh
// result slice. Copy this test file unchanged to a baseline for comparison.
func BenchmarkValueDecode(b *testing.B) {
	for _, tc := range []struct {
		name   string
		values []Value
	}{
		{"Integers", []Value{Integer(0), Integer(-1), Integer(123456789), Integer(1<<63 - 1)}},
		{"Mixed", []Value{Integer(-1 << 63), Real(1.5), Text("synthetic"), Boolean(true), Null()}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			values := make([]Value, 128)
			for i := range values {
				values[i] = tc.values[i%len(tc.values)]
			}
			wire, err := json.Marshal(values)
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(wire)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var result []Value
				if err := json.Unmarshal(wire, &result); err != nil || len(result) != len(values) {
					b.Fatalf("decode: %v, len = %d", err, len(result))
				}
			}
		})
	}
}

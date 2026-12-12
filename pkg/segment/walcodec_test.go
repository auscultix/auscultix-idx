package segment

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestWALCodec(t *testing.T) {
	docs := []Document{
		{ID: 1},
		{ID: 2, Key: "k", Fields: map[string]string{}, Payload: []byte{}},
		{ID: 1 << 60, Key: "ключ", Fields: map[string]string{"a": "", "b": "x\x00y"}, Payload: []byte{0, 1, 2, 255}},
	}
	for _, d := range docs {
		got, err := DecodeWALBody(AppendWALBody(nil, d))
		if err != nil || !reflect.DeepEqual(got, d) {
			t.Fatalf("binary round trip %+v -> %+v (%v)", d, got, err)
		}
		js, _ := json.Marshal(d)
		if got, err := DecodeWALBody(js); err != nil || got.ID != d.ID || got.Key != d.Key || len(got.Payload) != len(d.Payload) {
			t.Fatalf("json body %+v -> %+v (%v)", d, got, err)
		}
		body := AppendWALBody(nil, d)
		for cut := 1; cut < len(body); cut++ {
			if _, err := DecodeWALBody(body[:cut]); err == nil {
				t.Fatalf("truncated body accepted at %d", cut)
			}
		}
	}
}

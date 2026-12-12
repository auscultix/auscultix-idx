package dsl

import (
	"encoding/json"
	"testing"
)

func TestResultJSONKeepsReals(t *testing.T) {
	r := &Result{Command: "SELECT", Columns: []string{"a", "b", "c", "d"},
		Rows: []map[string]any{{"a": 2.0, "b": int64(2), "c": 2.5, "d": 1e21}}}
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	var back struct {
		Rows []map[string]json.RawMessage `json:"rows"`
	}
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	got := back.Rows[0]
	if string(got["a"]) != "2.0" || string(got["b"]) != "2" || string(got["c"]) != "2.5" || string(got["d"]) != "1e+21" {
		t.Fatalf("%s", b)
	}
	if r.Rows[0]["a"] != 2.0 { // the result itself is unchanged
		t.Fatal("rows changed")
	}
}

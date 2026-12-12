package dsl

import (
	"bytes"
	"encoding/json"
	"math"
)

// MarshalJSON writes real numbers so they read back as real numbers: a whole REAL value is
// written 2.0, not 2 (encoding/json drops the fraction, and clients such as Python would read
// an integer where SQLite gives a float).
func (r Result) MarshalJSON() ([]byte, error) {
	type plain Result
	p := plain(r)
	if hasFloat(r.Rows) {
		p.Rows = make([]map[string]any, len(r.Rows))
		for i, row := range r.Rows {
			m := make(map[string]any, len(row))
			for k, v := range row {
				if f, ok := v.(float64); ok {
					m[k] = jsonReal(f)
				} else {
					m[k] = v
				}
			}
			p.Rows[i] = m
		}
	}
	return json.Marshal(p)
}

func hasFloat(rows []map[string]any) bool {
	for _, row := range rows {
		for _, v := range row {
			if _, ok := v.(float64); ok {
				return true
			}
		}
	}
	return false
}

type jsonReal float64

func (f jsonReal) MarshalJSON() ([]byte, error) {
	v := float64(f)
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return []byte("null"), nil
	}
	b, err := json.Marshal(v)
	if err == nil && !bytes.ContainsAny(b, ".eE") {
		b = append(b, '.', '0')
	}
	return b, err
}

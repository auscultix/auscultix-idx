package streamstore

import (
	"encoding/hex"
	"strconv"
	"strings"
)

// A column no definition names gets its type from its values, and those may differ from row to row (20 then 20.5, or
// a number then a word). The column then takes a type that can hold them all, so no value is lost.

// widen is the type that can hold values of both types.
func widen(a, b byte) byte {
	switch {
	case a == b:
		return a
	case (a == 'i' && b == 'f') || (a == 'f' && b == 'i'):
		return 'f'
	case (a == 'i' && b == 't') || (a == 't' && b == 'i'):
		return 'i'
	}
	return 's'
}

// as gives the value as a value of type t, which must be what widen gave for the column.
func (v Val) as(t byte) Val {
	if v.Type == t || v.Null {
		return v
	}
	out := Val{Name: v.Name, Type: t}
	switch {
	case t == 'f' && v.Type == 'i':
		out.F = float64(v.I)
	case t == 'i' && v.Type == 't':
		out.I = v.I
	case t == 's':
		out.S = v.text()
	default:
		out.Null = true
	}
	return out
}

func (v *Val) text() string {
	switch v.Type {
	case 'i', 't':
		return strconv.FormatInt(v.I, 10)
	case 'f':
		return strconv.FormatFloat(v.F, 'f', -1, 64)
	case 'b':
		return strconv.FormatBool(v.I != 0)
	case 'x':
		return strings.ToUpper(hex.EncodeToString([]byte(v.S)))
	}
	return v.S
}

package streamstore

import (
	"encoding/binary"
	"math"
	"sort"

	"github.com/klauspost/compress/zstd"
)

// encodeTables writes the typed values of the table rows, one section per column of each table. A column holds,
// for each row of its table in order, a byte 0 (no value) or 1 followed by the value. Columns are the names seen in
// the table's rows of this part; a name with values of two types gets a type that holds both (see widen).
func encodeTables(h *partHead, rows []Row, enc *zstd.Encoder, body []byte) []byte {
	type col struct {
		typ byte // 0 = no value yet
		b   []byte
	}
	tabs := map[string]map[string]*col{}
	order := map[string][]string{}
	h.TableN = map[string]int{}
	for i := range rows {
		r := &rows[i]
		if r.Table == "" {
			continue
		}
		h.TableN[r.Table]++
		cs := tabs[r.Table]
		if cs == nil {
			cs = map[string]*col{}
			tabs[r.Table] = cs
		}
		for _, v := range r.Vals {
			if !validType(v.Type) {
				continue
			}
			c := cs[v.Name]
			if c == nil {
				c = &col{}
				cs[v.Name] = c
				order[r.Table] = append(order[r.Table], v.Name)
			}
			switch {
			case v.Null || c.typ == v.Type: // an empty value says nothing of the type
			case c.typ == 0:
				c.typ = v.Type
			default:
				c.typ = widen(c.typ, v.Type)
			}
		}
	}
	h.TableCols = map[string][]tableCol{}
	names := make([]string, 0, len(tabs))
	for n := range tabs {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, tn := range names {
		cs := tabs[tn]
		for _, c := range cs {
			if c.typ == 0 {
				c.typ = 's'
			}
		}
		at := map[string]int{}
		for i := range rows {
			r := &rows[i]
			if r.Table != tn {
				continue
			}
			for k := range at {
				delete(at, k)
			}
			for j, v := range r.Vals {
				if _, dup := at[v.Name]; !dup {
					at[v.Name] = j
				}
			}
			for _, cn := range order[tn] {
				c := cs[cn]
				j, ok := at[cn]
				if !ok || r.Vals[j].Null {
					c.b = append(c.b, 0)
					continue
				}
				v := &r.Vals[j]
				if v.Type != c.typ {
					w := v.as(c.typ)
					v = &w
				}
				c.b = appendVal(append(c.b, 1), v)
			}
		}
		for _, cn := range order[tn] {
			off := len(body)
			body = enc.EncodeAll(cs[cn].b, body)
			h.TableCols[tn] = append(h.TableCols[tn], tableCol{cn, string(cs[cn].typ), off, len(body) - off})
		}
	}
	return body
}

func validType(t byte) bool {
	for i := 0; i < len(ValTypes); i++ {
		if ValTypes[i] == t {
			return true
		}
	}
	return false
}

func appendVal(b []byte, v *Val) []byte {
	switch v.Type {
	case 'i', 't':
		return binary.AppendVarint(b, v.I)
	case 'f':
		return binary.LittleEndian.AppendUint64(b, math.Float64bits(v.F))
	case 'b':
		if v.I != 0 {
			return append(b, 1)
		}
		return append(b, 0)
	default: // s, x
		return append(binary.AppendUvarint(b, uint64(len(v.S))), v.S...)
	}
}

// decodeTables gives the table rows their Vals.
func decodeTables(h *partHead, rows []Row, body []byte, dec *zstd.Decoder) error {
	for tn, cols := range h.TableCols {
		idx := make([]int, 0, h.TableN[tn])
		for i := range rows {
			if rows[i].Table == tn {
				idx = append(idx, i)
			}
		}
		for _, i := range idx {
			rows[i].Vals = make([]Val, 0, len(cols))
		}
		for _, c := range cols {
			if c.Off < 0 || c.Off+c.Len > len(body) || len(c.Type) != 1 || !validType(c.Type[0]) {
				return errPart
			}
			b, err := dec.DecodeAll(body[c.Off:c.Off+c.Len], nil)
			if err != nil {
				return errPart
			}
			typ := c.Type[0]
			for _, i := range idx {
				if len(b) == 0 {
					return errPart
				}
				v := Val{Name: c.Name, Type: typ}
				has := b[0] == 1
				b = b[1:]
				if !has {
					v.Null = true
					rows[i].Vals = append(rows[i].Vals, v)
					continue
				}
				switch typ {
				case 'i', 't':
					x, n := binary.Varint(b)
					if n <= 0 {
						return errPart
					}
					v.I, b = x, b[n:]
				case 'f':
					if len(b) < 8 {
						return errPart
					}
					v.F, b = math.Float64frombits(binary.LittleEndian.Uint64(b)), b[8:]
				case 'b':
					if len(b) < 1 {
						return errPart
					}
					v.I, b = int64(b[0]), b[1:]
				default:
					n, k := binary.Uvarint(b)
					if k <= 0 || uint64(len(b)-k) < n {
						return errPart
					}
					v.S, b = string(b[k:k+int(n)]), b[k+int(n):]
				}
				rows[i].Vals = append(rows[i].Vals, v)
			}
		}
	}
	return nil
}

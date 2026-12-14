package streamstore

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/klauspost/compress/zstd"
)

// Row is one parsed message.
type Row struct {
	ID             int64 // given by the writer, increasing
	Conn           int64
	Dir            uint8
	T              int64 // µs
	RawFrom, RawTo int64 // the raw records it was made of
	Proto, Name    string
	State          string
	Size           int
	Fields, Units  []byte // JSON objects (Units may be empty)
	// Table is the table a parser sent the row to; "" for a plain row. A table row has its values twice: as JSON in
	// Fields (for showing and text search) and typed in Vals (stored by column, for counting and sums).
	Table string
	Vals  []Val
}

// Val is one typed value of a table row.
type Val struct {
	Name string
	Type byte // 'i' integer, 'f' float, 'b' bool (I 0/1), 's' text, 't' time in µs (I), 'x' bytes (S)
	I    int64
	F    float64
	S    string
	Null bool
}

// ValTypes are the types a Val can have.
const ValTypes = "ifbstx"

// Checkpoint is how far parsing got. It is stored with the rows it produced.
type Checkpoint struct {
	Upto   int64           `json:"upto"`   // raw records up to here have been read
	States json.RawMessage `json:"states"` // the parser's own record of each open connection
}

const partMagic = "AXP1"

// partHead is the start of a part file: enough to skip the part without reading its columns.
type partHead struct {
	Count      int                   `json:"count"`
	First      int64                 `json:"first"` // id of the first row; ids follow without gaps
	TMin       int64                 `json:"tmin"`
	TMax       int64                 `json:"tmax"`
	RawMin     int64                 `json:"raw_min"`  // smallest RawFrom
	RawMax     int64                 `json:"raw_max"`  // largest RawFrom
	TSorted    bool                  `json:"t_sorted"` // times never go down, so a time range can be found by halving
	Protos     []string              `json:"protos"`
	Names      []string              `json:"names"`
	States     []string              `json:"states"`
	Cols       []colAt               `json:"cols"`
	Grams      *colAt                `json:"grams,omitempty"`      // text filters, one per gramRows rows (see grams.go); none in older parts
	Tables     []string              `json:"tables,omitempty"`     // dictionary of the table column; "" is a plain row
	TableN     map[string]int        `json:"table_n,omitempty"`    // rows of each table
	TableCols  map[string][]tableCol `json:"table_cols,omitempty"` // the typed columns of each table
	Checkpoint Checkpoint            `json:"checkpoint"`
	body       int                   // where the columns start in the file
}

func (h *partHead) last() int64 { return h.First + int64(h.Count) - 1 }

// hasTable tells whether the part may have rows of a table ("" = plain rows). Older parts have only plain rows.
func (h *partHead) hasTable(t string) bool {
	if len(h.Tables) == 0 {
		return t == ""
	}
	return has(h.Tables, t)
}

type tableCol struct {
	Name string `json:"name"`
	Type string `json:"type"`
	Off  int    `json:"off"`
	Len  int    `json:"len"`
}

type colAt struct {
	Name string `json:"name"`
	Off  int    `json:"off"` // after the header
	Len  int    `json:"len"`
}

var colNames = []string{"conn", "dir", "t", "raw", "proto", "name", "state", "size", "fields", "units", "table"}

const oldCols = 10 // parts written before tables had no table column

func partName(first, last int64) string { return fmt.Sprintf("rows-%016d-%016d.part", first, last) }

// encodePart makes the bytes of a part.
func encodePart(rows []Row, cp Checkpoint, enc *zstd.Encoder) []byte {
	h := partHead{Count: len(rows), First: rows[0].ID, TMin: rows[0].T, TMax: rows[0].T, RawMin: rows[0].RawFrom, RawMax: rows[0].RawFrom, Checkpoint: cp}
	dict := func(list *[]string, at map[string]int, s string) uint64 {
		i, ok := at[s]
		if !ok {
			i = len(*list)
			at[s] = i
			*list = append(*list, s)
		}
		return uint64(i)
	}
	pa, na, sa, ta := map[string]int{}, map[string]int{}, map[string]int{}, map[string]int{}
	cols := make([][]byte, len(colNames))
	var pt, praw int64
	h.TSorted = true
	for i := range rows {
		if i > 0 && rows[i].T < rows[i-1].T {
			h.TSorted = false
		}
		r := &rows[i]
		h.TMin, h.TMax = min(h.TMin, r.T), max(h.TMax, r.T)
		h.RawMin, h.RawMax = min(h.RawMin, r.RawFrom), max(h.RawMax, r.RawFrom)
		cols[0] = binary.AppendUvarint(cols[0], uint64(r.Conn))
		cols[1] = append(cols[1], r.Dir)
		cols[2] = binary.AppendVarint(cols[2], r.T-pt)
		cols[3] = binary.AppendUvarint(binary.AppendVarint(cols[3], r.RawFrom-praw), uint64(r.RawTo-r.RawFrom))
		cols[4] = binary.AppendUvarint(cols[4], dict(&h.Protos, pa, r.Proto))
		cols[5] = binary.AppendUvarint(cols[5], dict(&h.Names, na, r.Name))
		cols[6] = binary.AppendUvarint(cols[6], dict(&h.States, sa, r.State))
		cols[7] = binary.AppendUvarint(cols[7], uint64(r.Size))
		cols[8] = append(binary.AppendUvarint(cols[8], uint64(len(r.Fields))), r.Fields...)
		cols[9] = append(binary.AppendUvarint(cols[9], uint64(len(r.Units))), r.Units...)
		cols[10] = binary.AppendUvarint(cols[10], dict(&h.Tables, ta, r.Table))
		pt, praw = r.T, r.RawFrom
	}
	var body []byte
	for i, c := range cols {
		off := len(body)
		body = enc.EncodeAll(c, body)
		h.Cols = append(h.Cols, colAt{colNames[i], off, len(body) - off})
	}
	off := len(body)
	body = enc.EncodeAll(encodeGrams(rows), body)
	h.Grams = &colAt{"grams", off, len(body) - off}
	if len(h.Tables) > 1 || len(h.Tables) == 1 && h.Tables[0] != "" {
		body = encodeTables(&h, rows, enc, body)
	}
	hj, _ := json.Marshal(h)
	out := make([]byte, 0, 8+len(hj)+len(body))
	out = append(out, partMagic...)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(hj)))
	out = append(out, hj...)
	return append(out, body...)
}

var errPart = errors.New("streamstore: damaged part")

func readPartHead(b []byte) (*partHead, []byte, error) {
	if len(b) < 8 || string(b[:4]) != partMagic {
		return nil, nil, errPart
	}
	n := int(binary.LittleEndian.Uint32(b[4:]))
	if len(b) < 8+n {
		return nil, nil, errPart
	}
	h := &partHead{body: 8 + n}
	if err := json.Unmarshal(b[8:8+n], h); err != nil {
		return nil, nil, errPart
	}
	return h, b[8+n:], nil
}

// part is a part in memory with its columns decoded.
type part struct {
	head *partHead
	rows []Row
}

func decodePart(b []byte, dec *zstd.Decoder) (*part, error) {
	h, body, err := readPartHead(b)
	if err != nil {
		return nil, err
	}
	if len(h.Cols) != len(colNames) && len(h.Cols) != oldCols {
		return nil, errPart
	}
	cols := make([][]byte, len(h.Cols))
	for i, c := range h.Cols {
		if c.Off < 0 || c.Off+c.Len > len(body) {
			return nil, errPart
		}
		if cols[i], err = dec.DecodeAll(body[c.Off:c.Off+c.Len], nil); err != nil {
			return nil, errPart
		}
	}
	rows := make([]Row, h.Count)
	uv := func(i int) uint64 {
		v, n := binary.Uvarint(cols[i])
		if n <= 0 {
			err = errPart
			return 0
		}
		cols[i] = cols[i][n:]
		return v
	}
	sv := func(i int) int64 {
		v, n := binary.Varint(cols[i])
		if n <= 0 {
			err = errPart
			return 0
		}
		cols[i] = cols[i][n:]
		return v
	}
	bs := func(i int) []byte {
		n := uv(i)
		if err != nil || uint64(len(cols[i])) < n {
			err = errPart
			return nil
		}
		v := cols[i][:n:n]
		cols[i] = cols[i][n:]
		return v
	}
	pick := func(list []string, i uint64) string {
		if i >= uint64(len(list)) {
			err = errPart
			return ""
		}
		return list[i]
	}
	var t, raw int64
	for k := range rows {
		r := &rows[k]
		r.ID = h.First + int64(k)
		r.Conn = int64(uv(0))
		if len(cols[1]) == 0 {
			return nil, errPart
		}
		r.Dir, cols[1] = cols[1][0], cols[1][1:]
		t += sv(2)
		r.T = t
		raw += sv(3)
		r.RawFrom, r.RawTo = raw, raw+int64(uv(3))
		r.Proto, r.Name, r.State = pick(h.Protos, uv(4)), pick(h.Names, uv(5)), pick(h.States, uv(6))
		r.Size = int(uv(7))
		r.Fields, r.Units = bs(8), bs(9)
		if len(cols) > oldCols {
			r.Table = pick(h.Tables, uv(10))
		}
		if err != nil {
			return nil, err
		}
	}
	if len(h.TableCols) > 0 {
		if err := decodeTables(h, rows, body, dec); err != nil {
			return nil, err
		}
	}
	return &part{h, rows}, nil
}

// partFile is a part as found in the folder.
type partFile struct {
	path        string
	first, last int64
}

// listParts finds the parts in order. A part that lies inside another (left over while small parts were joined)
// is not listed.
func listParts(dir string) ([]partFile, error) {
	es, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var out []partFile
	for _, e := range es {
		n := e.Name()
		if !strings.HasPrefix(n, "rows-") || !strings.HasSuffix(n, ".part") {
			continue
		}
		f := strings.Split(strings.TrimSuffix(strings.TrimPrefix(n, "rows-"), ".part"), "-")
		if len(f) != 2 {
			continue
		}
		a, err1 := strconv.ParseInt(f[0], 10, 64)
		b, err2 := strconv.ParseInt(f[1], 10, 64)
		if err1 != nil || err2 != nil || b < a {
			continue
		}
		out = append(out, partFile{filepath.Join(dir, n), a, b})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].first != out[j].first {
			return out[i].first < out[j].first
		}
		return out[i].last > out[j].last
	})
	kept := out[:0]
	for _, p := range out {
		if len(kept) > 0 && p.last <= kept[len(kept)-1].last {
			continue
		}
		kept = append(kept, p)
	}
	return kept, nil
}

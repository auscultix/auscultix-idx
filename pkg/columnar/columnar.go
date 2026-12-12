// Package columnar stores a segment's fields column by column, in the manner of Parquet and ORC:
//
//   - each column chunk is split into pages of PageRows rows (ORC's row index stride);
//   - every page carries statistics (row and null counts, numeric or text min/max) so a reader
//     can skip pages that cannot match, and decodes only the pages it needs;
//   - values are encoded by kind before zstd: integers as zig-zag deltas, repetitive text through
//     a sorted per-column dictionary with bit-packed ids, other text as length-prefixed strings;
//   - NULLs are a per-page bitmap, so an empty string stays distinct from NULL;
//   - every column has a bloom filter over its (lower-cased) values for skipping whole segments
//     on equality, loaded on first use.
//
// Files: colmeta.json (footer: version, pages and statistics) and columns.zst (column chunks,
// dictionaries and bloom filters). Version 1 segments (one zstd frame per column) are still read.
package columnar

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"auscultix-idx/pkg/bloom"

	"github.com/klauspost/compress/zstd"
)

const (
	formatVersion = 2
	// PageRows is the number of rows per page.
	PageRows = 4096
	// MaxColumns caps the number of columns kept per segment.
	MaxColumns = 48

	kindInt   = "int"
	kindDict  = "dict"
	kindPlain = "plain"

	maxDict       = 1 << 16
	cacheDictSize = 4096
)

// ZoneMap is the column-wide statistic (kept from version 1).
type ZoneMap struct {
	IsNumeric bool    `json:"isNumeric"`
	Min       float64 `json:"min"`
	Max       float64 `json:"max"`
	NonNull   int     `json:"nonNull"`
}

// PageStat describes one page of a column chunk.
type PageStat struct {
	Off   uint64 `json:"o"`
	Len   uint32 `json:"l"`
	Rows  int    `json:"r"`
	Nulls int    `json:"n,omitempty"`
	// Num: every value in the page parses as a number; NMin/NMax are its range.
	Num  bool    `json:"num,omitempty"`
	NMin float64 `json:"nmin,omitempty"`
	NMax float64 `json:"nmax,omitempty"`
	// Text: no value in the page parses as a number; SMin/SMax are the lower-cased range.
	Text bool   `json:"txt,omitempty"`
	SMin string `json:"smin,omitempty"`
	SMax string `json:"smax,omitempty"`
}

type colMetaV2 struct {
	Name     string     `json:"name"`
	Kind     string     `json:"kind"`
	Zone     ZoneMap    `json:"zone"`
	DictOff  uint64     `json:"dictOff,omitempty"`
	DictLen  uint32     `json:"dictLen,omitempty"`
	DictN    int        `json:"dictN,omitempty"`
	BloomOff uint64     `json:"bloomOff,omitempty"`
	BloomLen uint32     `json:"bloomLen,omitempty"`
	Pages    []PageStat `json:"pages"`
	// FromPayload: some values came from the JSON payload rather than the row's fields.
	FromPayload bool `json:"fromPayload,omitempty"`
}

type metaV2 struct {
	Version  int                   `json:"version"`
	RowCount int                   `json:"rowCount"`
	PageRows int                   `json:"pageRows"`
	Columns  map[string]*colMetaV2 `json:"columns"`
	// Capped: some fields were left out because the segment reached MaxColumns.
	Capped bool `json:"capped,omitempty"`
}

// RowInput provides aligned docID + fields/JSON payload for columnar extraction.
type RowInput struct {
	DocID   uint64
	Key     string
	Fields  map[string]string
	Payload []byte
}

// ColumnData holds the decoded values of one column (all pages, or only the pages asked for:
// rows of other pages read as NULL).
type ColumnData struct {
	Name string
	Dict []string // values; IDs[row]-1 indexes it
	IDs  []uint32 // one per row; 0 = NULL
	Zone ZoneMap
	ints []int64 // integer columns: the value when IDs[row] != 0
}

// ValueAt returns the row's value as text and whether it is non-NULL.
func (c *ColumnData) ValueAt(row int) (string, bool) {
	if c == nil || row < 0 || row >= len(c.IDs) {
		return "", false
	}
	id := c.IDs[row]
	if id == 0 {
		return "", false
	}
	if c.ints != nil {
		return strconv.FormatInt(c.ints[row], 10), true
	}
	if int(id) > len(c.Dict) {
		return "", false
	}
	return c.Dict[id-1], true
}

// Float returns the row's value as a number, if it is non-NULL and numeric.
func (c *ColumnData) Float(row int) (float64, bool) {
	if c == nil || row < 0 || row >= len(c.IDs) || c.IDs[row] == 0 {
		return 0, false
	}
	if c.ints != nil {
		return float64(c.ints[row]), true
	}
	v, _ := c.ValueAt(row)
	f, err := strconv.ParseFloat(v, 64)
	return f, err == nil
}

type colBuild struct {
	vals        []string
	present     []bool
	fromPayload bool
}

// WriteVersion1 makes Write produce the version 1 format. Only tests set it, to check that
// segments written by earlier builds still read correctly.
var WriteVersion1 bool

// Write extracts scalar fields and JSON top-level attributes and writes them column by column
// (colmeta.json + columns.zst). It returns the bytes written.
func Write(dir string, rows []RowInput) (int64, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	if WriteVersion1 {
		return writeV1(dir, rows)
	}
	cols := map[string]*colBuild{}
	capped := false
	ensure := func(name string) *colBuild {
		c, ok := cols[name]
		if !ok {
			if len(cols) >= MaxColumns {
				capped = true
				return nil
			}
			c = &colBuild{vals: make([]string, len(rows)), present: make([]bool, len(rows))}
			cols[name] = c
		}
		return c
	}
	for rIdx, row := range rows {
		for k, v := range row.Fields {
			kl := strings.ToLower(strings.TrimSpace(k))
			if kl == "" {
				continue
			}
			if c := ensure(kl); c != nil {
				c.vals[rIdx], c.present[rIdx] = v, true
				if kl != k {
					c.fromPayload = true // looked up by another spelling: not exact
				}
			}
		}
		if len(row.Payload) > 1 && row.Payload[0] == '{' {
			var obj map[string]any
			if json.Unmarshal(row.Payload, &obj) == nil {
				for k, v := range obj {
					var s string
					switch tv := v.(type) {
					case string:
						s = tv
					case float64:
						s = strconv.FormatFloat(tv, 'f', -1, 64)
					case bool:
						s = strconv.FormatBool(tv)
					default:
						// nested value: not stored, but the row's field lookup would find it
						if c := ensure(strings.ToLower(k)); c != nil && !c.present[rIdx] {
							c.fromPayload = true
						}
						continue
					}
					if c := ensure(strings.ToLower(k)); c != nil && !c.present[rIdx] {
						c.vals[rIdx], c.present[rIdx], c.fromPayload = s, true, true
					}
				}
			}
		}
	}

	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedBetterCompression))
	if err != nil {
		return 0, err
	}
	defer enc.Close()
	f, err := os.Create(filepath.Join(dir, "columns.zst"))
	if err != nil {
		return 0, err
	}
	defer f.Close()

	names := make([]string, 0, len(cols))
	for k := range cols {
		names = append(names, k)
	}
	sort.Strings(names)
	meta := metaV2{Version: formatVersion, RowCount: len(rows), PageRows: PageRows, Columns: map[string]*colMetaV2{}, Capped: capped}
	var off uint64
	put := func(b []byte) (uint64, uint32, error) {
		if _, err := f.Write(b); err != nil {
			return 0, 0, err
		}
		o := off
		off += uint64(len(b))
		return o, uint32(len(b)), nil
	}
	for _, name := range names {
		cm, err := writeColumn(name, cols[name], enc, put)
		if err != nil {
			return 0, err
		}
		meta.Columns[name] = cm
	}
	mb, err := json.Marshal(meta)
	if err != nil {
		return 0, err
	}
	if err := f.Sync(); err != nil {
		return 0, err
	}
	if err := os.WriteFile(filepath.Join(dir, "colmeta.json"), mb, 0644); err != nil {
		return 0, err
	}
	return int64(off) + int64(len(mb)), nil
}

func isCanonicalInt(v string) (int64, bool) {
	n, err := strconv.ParseInt(v, 10, 64)
	return n, err == nil && strconv.FormatInt(n, 10) == v
}

func writeColumn(name string, c *colBuild, enc *zstd.Encoder, put func([]byte) (uint64, uint32, error)) (*colMetaV2, error) {
	cm := &colMetaV2{Name: name, FromPayload: c.fromPayload}
	n := len(c.vals)
	allInt := true
	distinct := map[string]struct{}{}
	numCount := 0
	for i, v := range c.vals {
		if !c.present[i] {
			continue
		}
		cm.Zone.NonNull++
		if allInt {
			if _, ok := isCanonicalInt(v); !ok {
				allInt = false
			}
		}
		if len(distinct) <= maxDict {
			distinct[v] = struct{}{}
		}
		if fv, err := strconv.ParseFloat(v, 64); err == nil {
			if numCount == 0 || fv < cm.Zone.Min {
				cm.Zone.Min = fv
			}
			if numCount == 0 || fv > cm.Zone.Max {
				cm.Zone.Max = fv
			}
			numCount++
		}
	}
	cm.Zone.IsNumeric = cm.Zone.NonNull > 0 && numCount == cm.Zone.NonNull

	var dictIdx map[string]uint32
	switch {
	case cm.Zone.NonNull > 0 && allInt:
		cm.Kind = kindInt
	case len(distinct) <= maxDict && (len(distinct) <= 256 || len(distinct)*2 <= cm.Zone.NonNull):
		cm.Kind = kindDict
		dict := make([]string, 0, len(distinct))
		for v := range distinct {
			dict = append(dict, v)
		}
		sort.Strings(dict)
		dictIdx = make(map[string]uint32, len(dict))
		var raw []byte
		raw = binary.AppendUvarint(raw, uint64(len(dict)))
		for i, v := range dict {
			dictIdx[v] = uint32(i)
			raw = binary.AppendUvarint(raw, uint64(len(v)))
			raw = append(raw, v...)
		}
		o, l, err := put(enc.EncodeAll(raw, nil))
		if err != nil {
			return nil, err
		}
		cm.DictOff, cm.DictLen, cm.DictN = o, l, len(dict)
	default:
		cm.Kind = kindPlain
	}

	bf := bloom.New(len(distinct))
	for i, v := range c.vals {
		if c.present[i] {
			bf.Add([]byte(strings.ToLower(v)))
		}
	}

	width := 0
	if cm.Kind == kindDict && cm.DictN > 1 {
		width = bits.Len32(uint32(cm.DictN - 1))
	}
	for start := 0; start < n; start += PageRows {
		end := min(start+PageRows, n)
		st := PageStat{Rows: end - start}
		raw := []byte{0}
		for i := start; i < end; i++ {
			if !c.present[i] {
				st.Nulls++
			}
		}
		if st.Nulls > 0 {
			raw[0] = 1
			bm := make([]byte, (st.Rows+7)/8)
			for i := start; i < end; i++ {
				if c.present[i] {
					bm[(i-start)/8] |= 1 << ((i - start) % 8)
				}
			}
			raw = append(raw, bm...)
		}
		var prev int64
		var bw bitWriter
		nums, texts := 0, 0
		for i := start; i < end; i++ {
			if !c.present[i] {
				continue
			}
			v := c.vals[i]
			if fv, err := strconv.ParseFloat(v, 64); err == nil {
				if nums == 0 || fv < st.NMin {
					st.NMin = fv
				}
				if nums == 0 || fv > st.NMax {
					st.NMax = fv
				}
				nums++
			} else {
				lv := strings.ToLower(v)
				if texts == 0 || lv < st.SMin {
					st.SMin = lv
				}
				if texts == 0 || lv > st.SMax {
					st.SMax = lv
				}
				texts++
			}
			switch cm.Kind {
			case kindInt:
				x, _ := isCanonicalInt(v)
				d := x - prev
				prev = x
				raw = binary.AppendUvarint(raw, uint64((d<<1)^(d>>63)))
			case kindDict:
				bw.write(dictIdx[v], width)
			default:
				raw = binary.AppendUvarint(raw, uint64(len(v)))
				raw = append(raw, v...)
			}
		}
		if cm.Kind == kindDict {
			raw = append(raw, bw.bytes()...)
		}
		present := st.Rows - st.Nulls
		st.Num = present > 0 && nums == present
		st.Text = present > 0 && texts == present
		if !st.Num {
			st.NMin, st.NMax = 0, 0
		}
		if !st.Text {
			st.SMin, st.SMax = "", ""
		}
		page := append([]byte{1}, enc.EncodeAll(raw, nil)...)
		if len(page) >= len(raw)+1 {
			page = append([]byte{0}, raw...)
		}
		o, l, err := put(page)
		if err != nil {
			return nil, err
		}
		st.Off, st.Len = o, l
		cm.Pages = append(cm.Pages, st)
	}
	o, l, err := put(bf.MarshalBinary())
	if err != nil {
		return nil, err
	}
	cm.BloomOff, cm.BloomLen = o, l
	return cm, nil
}

type bitWriter struct {
	buf  []byte
	acc  uint64
	nacc int
}

func (w *bitWriter) write(v uint32, width int) {
	if width == 0 {
		return
	}
	w.acc |= uint64(v) << w.nacc
	w.nacc += width
	for w.nacc >= 8 {
		w.buf = append(w.buf, byte(w.acc))
		w.acc >>= 8
		w.nacc -= 8
	}
}

func (w *bitWriter) bytes() []byte {
	if w.nacc > 0 {
		w.buf = append(w.buf, byte(w.acc))
		w.acc, w.nacc = 0, 0
	}
	return w.buf
}

// Reader reads one segment's columns. It is safe for concurrent use.
type Reader struct {
	v1   TableMeta
	v2   *metaV2
	colF *os.File
	dec  *zstd.Decoder

	mu     sync.Mutex
	dicts  map[string][]string
	blooms map[string]*bloom.Filter
}

func Open(dir string) (*Reader, error) {
	metaRaw, err := os.ReadFile(filepath.Join(dir, "colmeta.json"))
	if err != nil {
		return nil, err
	}
	var ver struct {
		Version int `json:"version"`
	}
	_ = json.Unmarshal(metaRaw, &ver)
	r := &Reader{dicts: map[string][]string{}, blooms: map[string]*bloom.Filter{}}
	switch ver.Version {
	case 0, 1:
		if err := json.Unmarshal(metaRaw, &r.v1); err != nil {
			return nil, err
		}
	case formatVersion:
		r.v2 = &metaV2{}
		if err := json.Unmarshal(metaRaw, r.v2); err != nil {
			return nil, err
		}
		if r.v2.PageRows <= 0 {
			return nil, fmt.Errorf("columnar: bad page size")
		}
	default:
		return nil, fmt.Errorf("columnar: unsupported format version %d", ver.Version)
	}
	f, err := os.Open(filepath.Join(dir, "columns.zst"))
	if err != nil {
		return nil, err
	}
	dec, err := zstd.NewReader(nil)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	r.colF, r.dec = f, dec
	return r, nil
}

func (r *Reader) Close() {
	if r.colF != nil {
		_ = r.colF.Close()
	}
	if r.dec != nil {
		r.dec.Close()
	}
}

func (r *Reader) col(name string) *colMetaV2 {
	if r == nil || r.v2 == nil {
		return nil
	}
	return r.v2.Columns[strings.ToLower(name)]
}

func (r *Reader) HasColumn(name string) bool {
	if r == nil {
		return false
	}
	if r.v2 != nil {
		return r.col(name) != nil
	}
	_, ok := r.v1.Columns[strings.ToLower(name)]
	return ok
}

func (r *Reader) Zone(name string) (ZoneMap, bool) {
	if r == nil {
		return ZoneMap{}, false
	}
	if r.v2 != nil {
		if cm := r.col(name); cm != nil {
			return cm.Zone, true
		}
		return ZoneMap{}, false
	}
	cm, ok := r.v1.Columns[strings.ToLower(name)]
	return cm.Zone, ok
}

// ColumnNames returns all column names stored in this columnar reader.
func (r *Reader) ColumnNames() []string {
	if r == nil {
		return nil
	}
	var names []string
	if r.v2 != nil {
		for name := range r.v2.Columns {
			names = append(names, name)
		}
	} else {
		for name := range r.v1.Columns {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

// Exact reports whether the column holds every row's value exactly as the row's field
// (version 2, NULL kept apart from empty text, and no value taken from the JSON payload),
// so rows can be rebuilt from it.
func (r *Reader) Exact(name string) bool {
	cm := r.col(name)
	return cm != nil && !cm.FromPayload
}

// Complete reports whether every field of every row was kept (version 2 and not capped), so a
// column missing from the segment means NULL in every row.
func (r *Reader) Complete() bool {
	return r != nil && r.v2 != nil && !r.v2.Capped
}

// Pages returns the page statistics of a version 2 column (nil for version 1).
func (r *Reader) Pages(name string) []PageStat {
	if cm := r.col(name); cm != nil {
		return cm.Pages
	}
	return nil
}

// PageSize is the number of rows per page (0 for version 1, which has one page per column).
func (r *Reader) PageSize() int {
	if r == nil || r.v2 == nil {
		return 0
	}
	return r.v2.PageRows
}

// MayContain reports whether the column may hold a value equal to v, ignoring case
// (false only when the bloom filter rules it out).
func (r *Reader) MayContain(name, v string) bool {
	cm := r.col(name)
	if cm == nil || cm.BloomLen == 0 {
		return true
	}
	r.mu.Lock()
	bf, ok := r.blooms[cm.Name]
	r.mu.Unlock()
	if !ok {
		buf := make([]byte, cm.BloomLen)
		if _, err := r.colF.ReadAt(buf, int64(cm.BloomOff)); err != nil {
			return true
		}
		var err error
		if bf, err = bloom.UnmarshalBinary(buf); err != nil {
			return true
		}
		r.mu.Lock()
		r.blooms[cm.Name] = bf
		r.mu.Unlock()
	}
	return bf.MayContain([]byte(strings.ToLower(v)))
}

// ReadColumn decodes every page of one column.
func (r *Reader) ReadColumn(name string) (*ColumnData, error) {
	return r.ReadPages(name, nil)
}

// ReadPages decodes the pages for which want returns true (all pages when want is nil).
// Rows of other pages read as NULL.
func (r *Reader) ReadPages(name string, want func(page int) bool) (*ColumnData, error) {
	if r == nil {
		return nil, nil
	}
	if r.v2 == nil {
		return r.readColumnV1(name)
	}
	cm := r.col(name)
	if cm == nil {
		return nil, nil
	}
	cd := &ColumnData{Name: cm.Name, Zone: cm.Zone, IDs: make([]uint32, r.v2.RowCount)}
	var dict []string
	switch cm.Kind {
	case kindInt:
		cd.ints = make([]int64, r.v2.RowCount)
	case kindDict:
		var err error
		if dict, err = r.dict(cm); err != nil {
			return nil, err
		}
		cd.Dict = dict
	}
	width := 0
	if cm.Kind == kindDict && cm.DictN > 1 {
		width = bits.Len32(uint32(cm.DictN - 1))
	}
	for p, st := range cm.Pages {
		if want != nil && !want(p) {
			continue
		}
		raw, err := r.readPage(st)
		if err != nil {
			return nil, err
		}
		if err := decodePage(cd, cm.Kind, raw, p*r.v2.PageRows, st.Rows, width, len(dict)); err != nil {
			return nil, fmt.Errorf("columnar: column %s page %d: %w", cm.Name, p, err)
		}
	}
	return cd, nil
}

func (r *Reader) readPage(st PageStat) ([]byte, error) {
	buf := make([]byte, st.Len)
	if _, err := r.colF.ReadAt(buf, int64(st.Off)); err != nil {
		return nil, err
	}
	if len(buf) == 0 {
		return nil, fmt.Errorf("empty page")
	}
	if buf[0] == 0 {
		return buf[1:], nil
	}
	return r.dec.DecodeAll(buf[1:], nil)
}

func (r *Reader) dict(cm *colMetaV2) ([]string, error) {
	r.mu.Lock()
	d, ok := r.dicts[cm.Name]
	r.mu.Unlock()
	if ok {
		return d, nil
	}
	buf := make([]byte, cm.DictLen)
	if _, err := r.colF.ReadAt(buf, int64(cm.DictOff)); err != nil {
		return nil, err
	}
	raw, err := r.dec.DecodeAll(buf, nil)
	if err != nil {
		return nil, err
	}
	cnt, n := binary.Uvarint(raw)
	if n <= 0 || cnt != uint64(cm.DictN) {
		return nil, fmt.Errorf("columnar: bad dictionary for %s", cm.Name)
	}
	pos := n
	d = make([]string, cnt)
	for i := range d {
		l, n := binary.Uvarint(raw[pos:])
		if n <= 0 || pos+n+int(l) > len(raw) {
			return nil, fmt.Errorf("columnar: bad dictionary for %s", cm.Name)
		}
		pos += n
		d[i] = string(raw[pos : pos+int(l)])
		pos += int(l)
	}
	if len(d) <= cacheDictSize {
		r.mu.Lock()
		r.dicts[cm.Name] = d
		r.mu.Unlock()
	}
	return d, nil
}

func decodePage(cd *ColumnData, kind string, raw []byte, base, rows, width, dictN int) error {
	if len(raw) == 0 {
		return fmt.Errorf("short page")
	}
	pos := 1
	var bm []byte
	if raw[0]&1 != 0 {
		nb := (rows + 7) / 8
		if len(raw) < pos+nb {
			return fmt.Errorf("short null bitmap")
		}
		bm, pos = raw[pos:pos+nb], pos+nb
	}
	present := func(i int) bool { return bm == nil || bm[i/8]&(1<<(i%8)) != 0 }
	var prev int64
	var br bitReader
	if kind == kindDict {
		br = bitReader{buf: raw[pos:]}
	}
	for i := 0; i < rows; i++ {
		if !present(i) {
			continue
		}
		row := base + i
		switch kind {
		case kindInt:
			u, n := binary.Uvarint(raw[pos:])
			if n <= 0 {
				return fmt.Errorf("bad integer")
			}
			pos += n
			prev += int64(u>>1) ^ -int64(u&1)
			cd.ints[row], cd.IDs[row] = prev, 1
		case kindDict:
			id, ok := br.read(width)
			if !ok || int(id) >= dictN {
				return fmt.Errorf("bad dictionary id")
			}
			cd.IDs[row] = id + 1
		default:
			l, n := binary.Uvarint(raw[pos:])
			if n <= 0 || pos+n+int(l) > len(raw) {
				return fmt.Errorf("bad text value")
			}
			pos += n
			cd.Dict = append(cd.Dict, string(raw[pos:pos+int(l)]))
			pos += int(l)
			cd.IDs[row] = uint32(len(cd.Dict))
		}
	}
	return nil
}

type bitReader struct {
	buf  []byte
	pos  int
	acc  uint64
	nacc int
}

func (b *bitReader) read(width int) (uint32, bool) {
	if width == 0 {
		return 0, true
	}
	for b.nacc < width {
		if b.pos >= len(b.buf) {
			return 0, false
		}
		b.acc |= uint64(b.buf[b.pos]) << b.nacc
		b.pos++
		b.nacc += 8
	}
	v := uint32(b.acc & (1<<width - 1))
	b.acc >>= width
	b.nacc -= width
	return v, true
}

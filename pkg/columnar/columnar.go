// Package columnar implements Zstd-compressed, dictionary-encoded columnar storage
// with per-segment ZoneMaps (Min/Max) for zero-payload analytical aggregations.
package columnar

import (
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/klauspost/compress/zstd"
)

type ZoneMap struct {
	IsNumeric bool    `json:"isNumeric"`
	Min       float64 `json:"min"`
	Max       float64 `json:"max"`
	NonNull   int     `json:"nonNull"`
}

type ColMeta struct {
	Name    string  `json:"name"`
	Offset  uint64  `json:"offset"`
	Length  uint32  `json:"length"`
	Zone    ZoneMap `json:"zone"`
}

type TableMeta struct {
	RowCount int                `json:"rowCount"`
	Columns  map[string]ColMeta `json:"columns"`
}

type ColumnData struct {
	Name string
	Dict []string // index 0 unused; 1..N are string values
	IDs  []uint32 // length == RowCount; 0 == NULL
	Zone ZoneMap
}

func (c *ColumnData) ValueAt(row int) (string, bool) {
	if row < 0 || row >= len(c.IDs) {
		return "", false
	}
	id := c.IDs[row]
	if id == 0 || int(id) > len(c.Dict) {
		return "", false
	}
	return c.Dict[id-1], true
}

// RowInput provides aligned docID + fields/JSON payload for columnar extraction.
type RowInput struct {
	DocID   uint64
	Key     string
	Fields  map[string]string
	Payload []byte
}

// Write extracts scalar fields and JSON top-level attributes into per-column Zstd blocks
// with dictionary encoding and Min/Max ZoneMaps, writing colmeta.json and columns.zst.
func Write(dir string, rows []RowInput) (int64, error) {
	if len(rows) == 0 {
		return 0, nil
	}

	// Collect column names across rows (capped at 48 columns)
	colVals := map[string][]string{}
	ensureCol := func(name string) []string {
		s, ok := colVals[name]
		if !ok {
			if len(colVals) >= 48 {
				return nil
			}
			s = make([]string, len(rows))
			colVals[name] = s
		}
		return s
	}

	for rIdx, row := range rows {
		for k, v := range row.Fields {
			kl := strings.ToLower(strings.TrimSpace(k))
			if kl == "" {
				continue
			}
			if arr := ensureCol(kl); arr != nil {
				arr[rIdx] = v
			}
		}
		if len(row.Payload) > 1 && row.Payload[0] == '{' {
			var obj map[string]any
			if json.Unmarshal(row.Payload, &obj) == nil {
				for k, v := range obj {
					switch tv := v.(type) {
					case string:
						if arr := ensureCol(strings.ToLower(k)); arr != nil && arr[rIdx] == "" {
							arr[rIdx] = tv
						}
					case float64:
						if arr := ensureCol(strings.ToLower(k)); arr != nil && arr[rIdx] == "" {
							arr[rIdx] = strconv.FormatFloat(tv, 'f', -1, 64)
						}
					case bool:
						if arr := ensureCol(strings.ToLower(k)); arr != nil && arr[rIdx] == "" {
							arr[rIdx] = strconv.FormatBool(tv)
						}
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

	colF, err := os.Create(filepath.Join(dir, "columns.zst"))
	if err != nil {
		return 0, err
	}
	defer colF.Close()

	colNames := make([]string, 0, len(colVals))
	for k := range colVals {
		colNames = append(colNames, k)
	}
	sort.Strings(colNames)

	tMeta := TableMeta{
		RowCount: len(rows),
		Columns:  make(map[string]ColMeta, len(colNames)),
	}

	var offset uint64
	var tmp [binary.MaxVarintLen64]byte
	for _, name := range colNames {
		vals := colVals[name]
		dictIdx := map[string]uint32{}
		var dict []string
		ids := make([]uint32, len(rows))

		var zone ZoneMap
		numCount := 0
		firstNum := true

		for i, v := range vals {
			if v == "" {
				continue
			}
			zone.NonNull++
			id, ok := dictIdx[v]
			if !ok {
				dict = append(dict, v)
				id = uint32(len(dict))
				dictIdx[v] = id
			}
			ids[i] = id

			if f, err := strconv.ParseFloat(v, 64); err == nil {
				numCount++
				if firstNum {
					zone.Min, zone.Max = f, f
					firstNum = false
				} else {
					if f < zone.Min {
						zone.Min = f
					}
					if f > zone.Max {
						zone.Max = f
					}
				}
			}
		}
		if zone.NonNull > 0 && numCount == zone.NonNull {
			zone.IsNumeric = true
		}

		// Encode [dictCount (uvarint)] [len+str ...] [id0, id1, ... (uvarint)]
		var raw []byte
		n := binary.PutUvarint(tmp[:], uint64(len(dict)))
		raw = append(raw, tmp[:n]...)
		for _, s := range dict {
			n = binary.PutUvarint(tmp[:], uint64(len(s)))
			raw = append(raw, tmp[:n]...)
			raw = append(raw, s...)
		}
		for _, id := range ids {
			n = binary.PutUvarint(tmp[:], uint64(id))
			raw = append(raw, tmp[:n]...)
		}

		comp := enc.EncodeAll(raw, nil)
		if _, err := colF.Write(comp); err != nil {
			return 0, err
		}
		tMeta.Columns[name] = ColMeta{
			Name:   name,
			Offset: offset,
			Length: uint32(len(comp)),
			Zone:   zone,
		}
		offset += uint64(len(comp))
	}

	metaBytes, _ := json.MarshalIndent(tMeta, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "colmeta.json"), metaBytes, 0644); err != nil {
		return 0, err
	}
	return int64(offset) + int64(len(metaBytes)), nil
}

type Reader struct {
	meta TableMeta
	colF *os.File
	dec  *zstd.Decoder
}

func Open(dir string) (*Reader, error) {
	metaRaw, err := os.ReadFile(filepath.Join(dir, "colmeta.json"))
	if err != nil {
		return nil, err
	}
	var tm TableMeta
	if err := json.Unmarshal(metaRaw, &tm); err != nil {
		return nil, err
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
	return &Reader{meta: tm, colF: f, dec: dec}, nil
}

func (r *Reader) Close() {
	if r.colF != nil {
		_ = r.colF.Close()
	}
	if r.dec != nil {
		r.dec.Close()
	}
}

func (r *Reader) HasColumn(name string) bool {
	if r == nil {
		return false
	}
	_, ok := r.meta.Columns[strings.ToLower(name)]
	return ok
}

func (r *Reader) Zone(name string) (ZoneMap, bool) {
	if r == nil {
		return ZoneMap{}, false
	}
	cm, ok := r.meta.Columns[strings.ToLower(name)]
	return cm.Zone, ok
}

// ReadColumn decompresses only the single requested column from columns.zst.
func (r *Reader) ReadColumn(name string) (*ColumnData, error) {
	cm, ok := r.meta.Columns[strings.ToLower(name)]
	if !ok {
		return nil, nil
	}
	comp := make([]byte, cm.Length)
	if _, err := r.colF.ReadAt(comp, int64(cm.Offset)); err != nil {
		return nil, err
	}
	raw, err := r.dec.DecodeAll(comp, nil)
	if err != nil {
		return nil, err
	}

	pos := 0
	dictCount, n := binary.Uvarint(raw[pos:])
	pos += n
	dict := make([]string, dictCount)
	for i := 0; i < int(dictCount); i++ {
		sLen, n1 := binary.Uvarint(raw[pos:])
		pos += n1
		dict[i] = string(raw[pos : pos+int(sLen)])
		pos += int(sLen)
	}
	ids := make([]uint32, r.meta.RowCount)
	for i := 0; i < r.meta.RowCount && pos < len(raw); i++ {
		id, n2 := binary.Uvarint(raw[pos:])
		pos += n2
		ids[i] = uint32(id)
	}
	return &ColumnData{
		Name: cm.Name,
		Dict: dict,
		IDs:  ids,
		Zone: cm.Zone,
	}, nil
}

// ColumnNames returns all column names stored in this columnar reader.
func (r *Reader) ColumnNames() []string {
	if r == nil {
		return nil
	}
	names := make([]string, 0, len(r.meta.Columns))
	for name := range r.meta.Columns {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

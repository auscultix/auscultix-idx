package columnar

// Version 1 format: one zstd frame per column, kept for reading segments written before version 2
// (and for tests that need such a segment).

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

type ColMeta struct {
	Name   string  `json:"name"`
	Offset uint64  `json:"offset"`
	Length uint32  `json:"length"`
	Zone   ZoneMap `json:"zone"`
}

type TableMeta struct {
	RowCount int                `json:"rowCount"`
	Columns  map[string]ColMeta `json:"columns"`
}

// writeV1 writes the version 1 format (one zstd frame per column).
func writeV1(dir string, rows []RowInput) (int64, error) {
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

// readColumnV1 decompresses one version 1 column.
func (r *Reader) readColumnV1(name string) (*ColumnData, error) {
	cm, ok := r.v1.Columns[strings.ToLower(name)]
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
	ids := make([]uint32, r.v1.RowCount)
	for i := 0; i < r.v1.RowCount && pos < len(raw); i++ {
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

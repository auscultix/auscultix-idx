package dsl

// Formats: how to read raw bytes. Rows keep their payload exactly as received, in any format;
// a format turns it into a tree (objects, arrays, text, numbers) only when it is read:
// parse(payload, 'name') in SQL, or a pipeline that parses each new row into another table.
//
// Built in: json, kv, csv, text, hex. More are added as data, with no code:
//
//	CREATE FORMAT name WITH (kind='regex',  pattern='(?P<src>\S+) -> (?P<dst>\S+)')
//	CREATE FORMAT name WITH (kind='kv',     pairs=';', sep=':')
//	CREATE FORMAT name WITH (kind='csv',    delim='|', columns='t,dev,msg')
//	CREATE FORMAT name WITH (kind='binary', fields='ver:u8@0>>4, len:u16@2, body:hex@4:len')
//	CREATE FORMAT name WITH (kind='json')
//
// Binary fields are name:type@offset[:length][&mask][>>shift]. Types: u8 i8 u16 i16 u32 i32
// u64 i64 f32 f64 (big-endian; add le for little-endian, e.g. u16le), hex, ascii, bytes (= hex).
// The offset is a number or + (right after the previous field); the length of hex/ascii is a
// number, * (to the end) or the name of an earlier numeric field.

import (
	"bytes"
	"encoding/binary"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"auscultix-idx/pkg/segment"
)

// FormatSpec is a stored format definition.
type FormatSpec struct {
	Name    string            `json:"name"`
	Kind    string            `json:"kind"`
	Options map[string]string `json:"options,omitempty"`
}

type rawFormat struct {
	spec   FormatSpec
	decode func([]byte) (any, error)
}

type formatEntry struct {
	f      *rawFormat
	owners map[*Catalog]bool
}

var (
	formatsMu sync.RWMutex
	formats   = map[string]*formatEntry{}
)

var builtinFormats = map[string]FormatSpec{
	"json": {Name: "json", Kind: "json"},
	"kv":   {Name: "kv", Kind: "kv"},
	"csv":  {Name: "csv", Kind: "csv"},
	"text": {Name: "text", Kind: "text"},
	"hex":  {Name: "hex", Kind: "hex"},
}

var builtinCompiled sync.Map

func lookupFormat(name string) (*rawFormat, error) {
	name = strings.ToLower(strings.TrimSpace(name))
	formatsMu.RLock()
	e := formats[name]
	formatsMu.RUnlock()
	if e != nil {
		return e.f, nil
	}
	if spec, ok := builtinFormats[name]; ok {
		if f, ok := builtinCompiled.Load(name); ok {
			return f.(*rawFormat), nil
		}
		f, err := compileFormat(spec)
		if err != nil {
			return nil, err
		}
		builtinCompiled.Store(name, f)
		return f, nil
	}
	return nil, fmt.Errorf("unknown format %q", name)
}

func sameSpec(a, b FormatSpec) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return bytes.Equal(x, y)
}

// registerFormat makes a catalog's format visible to parse(); a name may be shared by several
// open catalogs only with the same definition.
func registerFormat(c *Catalog, spec FormatSpec) error {
	if _, ok := builtinFormats[spec.Name]; ok {
		return fmt.Errorf("format %q is built in", spec.Name)
	}
	f, err := compileFormat(spec)
	if err != nil {
		return err
	}
	formatsMu.Lock()
	defer formatsMu.Unlock()
	if e := formats[spec.Name]; e != nil {
		if !sameSpec(e.f.spec, spec) {
			others := len(e.owners)
			if e.owners[c] {
				others--
			}
			if others > 0 {
				return fmt.Errorf("format %q is defined differently in another open database", spec.Name)
			}
		}
		e.f = f
		e.owners[c] = true
		return nil
	}
	formats[spec.Name] = &formatEntry{f: f, owners: map[*Catalog]bool{c: true}}
	return nil
}

func unregisterFormat(c *Catalog, name string) {
	formatsMu.Lock()
	defer formatsMu.Unlock()
	if e := formats[name]; e != nil {
		delete(e.owners, c)
		if len(e.owners) == 0 {
			delete(formats, name)
		}
	}
}

func compileFormat(spec FormatSpec) (*rawFormat, error) {
	opt := func(k, def string) string {
		if v, ok := spec.Options[k]; ok && v != "" {
			return v
		}
		return def
	}
	f := &rawFormat{spec: spec}
	switch spec.Kind {
	case "json":
		f.decode = func(b []byte) (any, error) {
			v, ok := decodeJSON(string(b))
			if !ok {
				return nil, fmt.Errorf("not valid JSON")
			}
			return v, nil
		}
	case "text":
		f.decode = func(b []byte) (any, error) {
			return map[string]any{"text": strings.ToValidUTF8(string(b), "�"), "len": json.Number(strconv.Itoa(len(b)))}, nil
		}
	case "hex":
		f.decode = func(b []byte) (any, error) {
			return map[string]any{"hex": hex.EncodeToString(b), "len": json.Number(strconv.Itoa(len(b)))}, nil
		}
	case "kv":
		pairs, sep := opt("pairs", ""), opt("sep", "=")
		f.decode = func(b []byte) (any, error) { return parseKV(string(b), pairs, sep) }
	case "csv":
		delim := opt("delim", ",")
		if utf8.RuneCountInString(delim) != 1 {
			return nil, fmt.Errorf("csv delim must be one character")
		}
		var cols []string
		if c := opt("columns", ""); c != "" {
			for _, s := range strings.Split(c, ",") {
				cols = append(cols, strings.TrimSpace(s))
			}
		}
		d, _ := utf8.DecodeRuneInString(delim)
		f.decode = func(b []byte) (any, error) {
			r := csv.NewReader(bytes.NewReader(b))
			r.Comma, r.LazyQuotes, r.FieldsPerRecord = d, true, -1
			rec, err := r.Read()
			if err != nil {
				return nil, fmt.Errorf("csv: %v", err)
			}
			out := map[string]any{}
			for i, v := range rec {
				name := fmt.Sprintf("c%d", i+1)
				if i < len(cols) && cols[i] != "" {
					name = cols[i]
				}
				out[name] = v
			}
			return out, nil
		}
	case "regex":
		pat := opt("pattern", "")
		if pat == "" {
			return nil, fmt.Errorf("a regex format needs pattern='...'")
		}
		re, err := regexp.Compile(pat)
		if err != nil {
			return nil, fmt.Errorf("pattern: %v", err)
		}
		names := re.SubexpNames()
		named := false
		for _, n := range names {
			named = named || n != ""
		}
		if !named {
			return nil, fmt.Errorf("pattern needs named groups like (?P<name>...)")
		}
		f.decode = func(b []byte) (any, error) {
			m := re.FindSubmatchIndex(b)
			if m == nil {
				return nil, fmt.Errorf("pattern does not match")
			}
			out := map[string]any{}
			for i, n := range names {
				if n == "" || m[2*i] < 0 {
					continue
				}
				out[n] = strings.ToValidUTF8(string(b[m[2*i]:m[2*i+1]]), "�")
			}
			return out, nil
		}
	case "binary":
		fields, err := parseBinaryFields(opt("fields", ""))
		if err != nil {
			return nil, err
		}
		f.decode = func(b []byte) (any, error) { return decodeBinary(b, fields) }
	default:
		return nil, fmt.Errorf("unsupported format kind %q (want json, kv, csv, regex, binary, text or hex)", spec.Kind)
	}
	return f, nil
}

// parseKV reads key<sep>value pairs separated by pairs (default: spaces); values may be
// double-quoted.
func parseKV(s, pairs, sep string) (any, error) {
	out := map[string]any{}
	var items []string
	if pairs == "" {
		var cur strings.Builder
		inQ := false
		for _, r := range s {
			switch {
			case r == '"':
				inQ = !inQ
				cur.WriteRune(r)
			case !inQ && (r == ' ' || r == '\t' || r == '\n' || r == '\r'):
				if cur.Len() > 0 {
					items = append(items, cur.String())
					cur.Reset()
				}
			default:
				cur.WriteRune(r)
			}
		}
		if cur.Len() > 0 {
			items = append(items, cur.String())
		}
	} else {
		items = strings.Split(s, pairs)
	}
	for _, it := range items {
		k, v, ok := strings.Cut(it, sep)
		k = strings.TrimSpace(k)
		if !ok || k == "" {
			continue
		}
		v = strings.TrimSpace(v)
		if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
			v = v[1 : len(v)-1]
		}
		out[k] = strings.ToValidUTF8(v, "�")
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no key%svalue pairs", sep)
	}
	return out, nil
}

type binField struct {
	name, typ string
	off       int // -1: right after the previous field
	n         int // length for hex/ascii; -1: to the end
	nRef      string
	mask      uint64
	shift     uint
	le        bool
}

func parseBinaryFields(spec string) ([]binField, error) {
	if strings.TrimSpace(spec) == "" {
		return nil, fmt.Errorf("a binary format needs fields='name:type@offset, ...'")
	}
	var out []binField
	seen := map[string]bool{}
	for _, raw := range strings.FieldsFunc(spec, func(r rune) bool { return r == ',' || r == ';' }) {
		e := strings.TrimSpace(raw)
		name, rest, ok := strings.Cut(e, ":")
		if !ok {
			return nil, fmt.Errorf("binary field %q: want name:type@offset", e)
		}
		f := binField{name: strings.TrimSpace(name)}
		if i := strings.Index(rest, ">>"); i >= 0 {
			n, err := strconv.ParseUint(strings.TrimSpace(rest[i+2:]), 0, 8)
			if err != nil {
				return nil, fmt.Errorf("binary field %q: bad shift", e)
			}
			f.shift, rest = uint(n), rest[:i]
		}
		if i := strings.IndexByte(rest, '&'); i >= 0 {
			m, err := strconv.ParseUint(strings.TrimSpace(rest[i+1:]), 0, 64)
			if err != nil {
				return nil, fmt.Errorf("binary field %q: bad mask", e)
			}
			f.mask, rest = m, rest[:i]
		}
		typ, where, ok := strings.Cut(rest, "@")
		if !ok {
			return nil, fmt.Errorf("binary field %q: missing @offset", e)
		}
		f.typ = strings.ToLower(strings.TrimSpace(typ))
		if strings.HasSuffix(f.typ, "le") {
			f.typ, f.le = strings.TrimSuffix(f.typ, "le"), true
		} else {
			f.typ = strings.TrimSuffix(f.typ, "be")
		}
		offS, lenS, hasLen := strings.Cut(strings.TrimSpace(where), ":")
		if offS == "+" {
			f.off = -1
		} else {
			n, err := strconv.ParseUint(offS, 0, 31)
			if err != nil {
				return nil, fmt.Errorf("binary field %q: bad offset", e)
			}
			f.off = int(n)
		}
		switch f.typ {
		case "u8", "i8", "u16", "i16", "u32", "i32", "u64", "i64", "f32", "f64":
			if hasLen {
				return nil, fmt.Errorf("binary field %q: numbers have a fixed size", e)
			}
		case "hex", "bytes", "ascii":
			switch {
			case !hasLen || lenS == "*":
				f.n = -1
			default:
				if n, err := strconv.ParseUint(lenS, 0, 31); err == nil {
					f.n = int(n)
				} else if seen[lenS] {
					f.nRef = lenS
				} else {
					return nil, fmt.Errorf("binary field %q: length must be a number, * or an earlier field", e)
				}
			}
		default:
			return nil, fmt.Errorf("binary field %q: unknown type %q", e, f.typ)
		}
		seen[f.name] = true
		out = append(out, f)
	}
	return out, nil
}

func decodeBinary(b []byte, fields []binField) (any, error) {
	out := map[string]any{}
	nums := map[string]uint64{}
	pos := 0
	for _, f := range fields {
		off := f.off
		if off < 0 {
			off = pos
		}
		size := 0
		switch f.typ {
		case "u8", "i8":
			size = 1
		case "u16", "i16":
			size = 2
		case "u32", "i32", "f32":
			size = 4
		case "u64", "i64", "f64":
			size = 8
		default:
			switch {
			case f.nRef != "":
				size = int(nums[f.nRef])
			case f.n < 0:
				size = len(b) - off
			default:
				size = f.n
			}
		}
		if off > len(b) || size < 0 || off+size > len(b) {
			return nil, fmt.Errorf("field %s: needs bytes %d..%d, frame has %d", f.name, off, off+size, len(b))
		}
		chunk := b[off : off+size]
		pos = off + size
		var order binary.ByteOrder = binary.BigEndian
		if f.le {
			order = binary.LittleEndian
		}
		var u uint64
		switch size {
		case 1:
			u = uint64(chunk[0])
		case 2:
			u = uint64(order.Uint16(chunk))
		case 4:
			u = uint64(order.Uint32(chunk))
		case 8:
			u = order.Uint64(chunk)
		}
		switch f.typ {
		case "hex", "bytes":
			out[f.name] = hex.EncodeToString(chunk)
			continue
		case "ascii":
			out[f.name] = strings.ToValidUTF8(strings.TrimRight(string(chunk), "\x00"), "�")
			continue
		case "f32":
			out[f.name] = json.Number(strconv.FormatFloat(float64(math.Float32frombits(uint32(u))), 'g', -1, 32))
			continue
		case "f64":
			out[f.name] = json.Number(strconv.FormatFloat(math.Float64frombits(u), 'g', -1, 64))
			continue
		}
		if f.mask != 0 {
			u &= f.mask
		}
		u >>= f.shift
		nums[f.name] = u
		var s string
		switch f.typ {
		case "i8":
			s = strconv.FormatInt(int64(int8(u)), 10)
		case "i16":
			s = strconv.FormatInt(int64(int16(u)), 10)
		case "i32":
			s = strconv.FormatInt(int64(int32(u)), 10)
		case "i64":
			s = strconv.FormatInt(int64(u), 10)
		default:
			s = strconv.FormatUint(u, 10)
		}
		out[f.name] = json.Number(s)
	}
	return out, nil
}

// parseWith decodes raw bytes with a named format.
func parseWith(name string, raw []byte) (any, error) {
	f, err := lookupFormat(name)
	if err != nil {
		return nil, err
	}
	return f.decode(raw)
}

func evalParse(args []ScalarExpr, d segment.Document) (string, bool, bool) {
	if len(args) != 2 {
		return "", true, true
	}
	raw, isNull := args[0].Eval(d)
	name, nameNull := args[1].Eval(d)
	if isNull || nameNull {
		return "", true, true
	}
	v, err := parseWith(name, []byte(raw))
	if err != nil {
		return "", true, true
	}
	return encodeJSON(v), false, true
}

// flattenParsed turns a parsed tree into row fields: top-level values become columns (lower
// case), nested objects and arrays are kept as JSON text.
func flattenParsed(v any) map[string]string {
	out := map[string]string{}
	m, ok := v.(map[string]any)
	if !ok {
		if s, ok := jsonScalarText(v); ok {
			out["value"] = s
		}
		return out
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		name := strings.ToLower(strings.TrimSpace(k))
		name = strings.Map(func(r rune) rune {
			if r == ' ' || r == '.' || r == '-' {
				return '_'
			}
			return r
		}, name)
		if name == "" || name == "key" || name == "payload" || name == "doc_id" {
			continue
		}
		if s, ok := jsonScalarText(m[k]); ok {
			out[name] = s
		}
	}
	return out
}

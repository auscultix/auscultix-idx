package dsl

// Documents: JSON stored in the payload or in a text column, read by path.
//
//	col->>'$.a.b[0]'  or  json_extract(col, '$.a.b[0]')   value (text, number, true/false, or JSON for objects)
//	col->'$.a'                                            the value as JSON text
//
// A path reference is a virtual column named "<col>-><path>" or "<col>->><path>" (lower case),
// so WHERE, ORDER BY, GROUP BY, SELECT and CREATE INDEX use it like any column. Keys match
// case-insensitively; an exact lower-case key wins. Paths: $, .key, ."quoted key", [n], [#-n].
// UPDATE can change part of a document with json_set / json_insert / json_replace /
// json_remove / json_patch.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"auscultix-idx/pkg/segment"
)

type pathSeg struct {
	key   string
	index int  // array index; negative counts from the end ([#-1])
	isIdx bool // index segment
	end   bool // [#]: one past the last element (insert/set only)
}

var pathCache sync.Map // string -> []pathSeg

// parseJSONPath parses $.a."b c"[0][#-1]; a path without "$" is taken relative to $ ("a.b").
func parseJSONPath(p string) ([]pathSeg, error) {
	if v, ok := pathCache.Load(p); ok {
		return v.([]pathSeg), nil
	}
	s := strings.TrimSpace(p)
	if !strings.HasPrefix(s, "$") {
		s = "$." + s
		if strings.HasPrefix(p, "[") {
			s = "$" + p
		}
	}
	var segs []pathSeg
	i := 1
	for i < len(s) {
		switch s[i] {
		case '.':
			i++
			if i < len(s) && s[i] == '"' {
				j := strings.IndexByte(s[i+1:], '"')
				if j < 0 {
					return nil, fmt.Errorf("bad JSON path %q", p)
				}
				segs = append(segs, pathSeg{key: s[i+1 : i+1+j]})
				i += j + 2
				continue
			}
			j := i
			for j < len(s) && s[j] != '.' && s[j] != '[' {
				j++
			}
			if j == i {
				return nil, fmt.Errorf("bad JSON path %q", p)
			}
			segs = append(segs, pathSeg{key: s[i:j]})
			i = j
		case '[':
			j := strings.IndexByte(s[i:], ']')
			if j < 0 {
				return nil, fmt.Errorf("bad JSON path %q", p)
			}
			in := strings.TrimSpace(s[i+1 : i+j])
			switch {
			case in == "#":
				segs = append(segs, pathSeg{isIdx: true, end: true})
			case strings.HasPrefix(in, "#-"):
				n, err := strconv.Atoi(strings.TrimSpace(in[2:]))
				if err != nil || n <= 0 {
					return nil, fmt.Errorf("bad JSON path %q", p)
				}
				segs = append(segs, pathSeg{isIdx: true, index: -n})
			default:
				n, err := strconv.Atoi(in)
				if err != nil || n < 0 {
					return nil, fmt.Errorf("bad JSON path %q", p)
				}
				segs = append(segs, pathSeg{isIdx: true, index: n})
			}
			i += j + 1
		default:
			return nil, fmt.Errorf("bad JSON path %q", p)
		}
	}
	pathCache.Store(p, segs)
	return segs, nil
}

// jsonPathCol is the virtual column name of a path reference.
func jsonPathCol(base, op, path string) (string, error) {
	if _, err := parseJSONPath(path); err != nil {
		return "", err
	}
	p := strings.TrimSpace(path)
	if !strings.HasPrefix(p, "$") {
		if strings.HasPrefix(p, "[") {
			p = "$" + p
		} else {
			p = "$." + p
		}
	}
	return strings.ToLower(base + op + p), nil
}

func isPathCol(col string) bool { return strings.Contains(col, "->") }

// splitPathCol splits "<base>-><path>" / "<base>->><path>".
func splitPathCol(col string) (base string, asText bool, path string, ok bool) {
	i := strings.Index(col, "->")
	if i <= 0 {
		return "", false, "", false
	}
	base, rest := col[:i], col[i+2:]
	if strings.HasPrefix(rest, ">") {
		return base, true, rest[1:], true
	}
	return base, false, rest, true
}

// jsonScalarText is the SQL value of a JSON value: NULL for null, text for strings, numbers
// as written, true/false, and JSON text for objects and arrays.
func jsonScalarText(v any) (string, bool) {
	switch t := v.(type) {
	case nil:
		return "", false
	case string:
		return t, true
	case json.Number:
		return t.String(), true
	case bool:
		return strconv.FormatBool(t), true
	default:
		return encodeJSON(v), true
	}
}

func decodeJSON(text string) (any, bool) {
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil {
		return nil, false
	}
	if dec.More() {
		return nil, false
	}
	return v, true
}

func encodeJSON(v any) string {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
	return strings.TrimSuffix(b.String(), "\n")
}

func lookupKey(m map[string]any, key string) (any, string, bool) {
	if v, ok := m[key]; ok {
		return v, key, true
	}
	for k, v := range m {
		if strings.EqualFold(k, key) {
			return v, k, true
		}
	}
	return nil, "", false
}

func walkJSON(v any, segs []pathSeg) (any, bool) {
	for _, s := range segs {
		if s.isIdx {
			arr, ok := v.([]any)
			if !ok || s.end {
				return nil, false
			}
			i := s.index
			if i < 0 {
				i += len(arr)
			}
			if i < 0 || i >= len(arr) {
				return nil, false
			}
			v = arr[i]
			continue
		}
		m, ok := v.(map[string]any)
		if !ok {
			return nil, false
		}
		if v, _, ok = lookupKey(m, s.key); !ok {
			return nil, false
		}
	}
	return v, true
}

// jsonPathField resolves a path column for one row.
func jsonPathField(d segment.Document, col string) (string, bool) {
	base, asText, path, ok := splitPathCol(col)
	if !ok {
		return "", false
	}
	var text string
	if base == "payload" {
		if d.Payload == nil {
			return "", false
		}
		text = string(d.Payload)
	} else if text, ok = docField(d, base); !ok {
		return "", false
	}
	root, ok := decodeJSON(text)
	if !ok {
		return "", false
	}
	segs, err := parseJSONPath(path)
	if err != nil {
		return "", false
	}
	v, ok := walkJSON(root, segs)
	if !ok {
		return "", false
	}
	if asText {
		return jsonScalarText(v)
	}
	return encodeJSON(v), true
}

// --- json_* functions ---

var jsonFuncs = map[string]bool{
	"JSON": true, "JSON_EXTRACT": true, "JSON_TYPE": true, "JSON_ARRAY_LENGTH": true, "JSON_VALID": true,
	"JSON_SET": true, "JSON_INSERT": true, "JSON_REPLACE": true, "JSON_REMOVE": true, "JSON_PATCH": true,
	"JSON_OBJECT": true, "JSON_ARRAY": true,
}

// jsonArg converts a function argument to a JSON value: numeric literals become numbers,
// results of JSON-producing functions are embedded as JSON, other text becomes a string.
func jsonArg(a ScalarExpr, d segment.Document) any {
	v, isNull := a.Eval(d)
	if isNull {
		return nil
	}
	switch e := a.(type) {
	case *scalarLit:
		if e.isNum {
			return json.Number(v)
		}
	case *scalarFunc:
		switch e.name {
		case "JSON", "JSON_SET", "JSON_INSERT", "JSON_REPLACE", "JSON_REMOVE", "JSON_PATCH", "JSON_OBJECT", "JSON_ARRAY", "PARSE":
			if j, ok := decodeJSON(v); ok {
				return j
			}
		}
	case *scalarPath:
		if !e.asText {
			if j, ok := decodeJSON(v); ok {
				return j
			}
		}
	case *scalarCol:
		if strings.Contains(e.col, "->") && !strings.Contains(e.col, "->>") {
			if j, ok := decodeJSON(v); ok {
				return j
			}
		}
	}
	return v
}

func jsonTypeName(v any) string {
	switch t := v.(type) {
	case nil:
		return "null"
	case bool:
		if t {
			return "true"
		}
		return "false"
	case json.Number:
		if _, err := t.Int64(); err == nil {
			return "integer"
		}
		return "real"
	case string:
		return "text"
	case []any:
		return "array"
	default:
		return "object"
	}
}

// evalJSONFunc evaluates a json_* function; ok=false when the name is not one.
func evalJSONFunc(name string, args []ScalarExpr, d segment.Document) (val string, isNull bool, ok bool) {
	if name == "PARSE" {
		return evalParse(args, d)
	}
	if name == "ANALYZE" {
		return evalAnalyze(args, d)
	}
	if !jsonFuncs[name] {
		return "", false, false
	}
	null := func() (string, bool, bool) { return "", true, true }
	docArg := func() (any, bool) {
		if len(args) == 0 {
			return nil, false
		}
		t, isNull := args[0].Eval(d)
		if isNull {
			return nil, false
		}
		return decodeJSON(t)
	}
	text := func(i int) (string, bool) {
		if i >= len(args) {
			return "", false
		}
		v, isNull := args[i].Eval(d)
		return v, !isNull
	}
	switch name {
	case "JSON":
		v, ok := docArg()
		if !ok {
			return null()
		}
		return encodeJSON(v), false, true
	case "JSON_VALID":
		if _, ok := docArg(); ok {
			return "1", false, true
		}
		return "0", false, true
	case "JSON_OBJECT":
		m := map[string]any{}
		for i := 0; i+1 < len(args); i += 2 {
			k, ok := text(i)
			if !ok {
				return null()
			}
			m[k] = jsonArg(args[i+1], d)
		}
		return encodeJSON(m), false, true
	case "JSON_ARRAY":
		arr := []any{}
		for _, a := range args {
			arr = append(arr, jsonArg(a, d))
		}
		return encodeJSON(arr), false, true
	}
	root, okDoc := docArg()
	if !okDoc {
		return null()
	}
	at := func(i int) (any, bool) {
		if i >= len(args) {
			return root, true
		}
		p, ok := text(i)
		if !ok {
			return nil, false
		}
		segs, err := parseJSONPath(p)
		if err != nil {
			return nil, false
		}
		return walkJSON(root, segs)
	}
	switch name {
	case "JSON_EXTRACT":
		if len(args) <= 2 {
			v, ok := at(1)
			if !ok {
				return null()
			}
			s, ok := jsonScalarText(v)
			if !ok {
				return null()
			}
			return s, false, true
		}
		var out []any
		for i := 1; i < len(args); i++ {
			v, _ := at(i)
			out = append(out, v)
		}
		return encodeJSON(out), false, true
	case "JSON_TYPE":
		v, ok := at(1)
		if !ok {
			return null()
		}
		return jsonTypeName(v), false, true
	case "JSON_ARRAY_LENGTH":
		v, ok := at(1)
		if !ok {
			return null()
		}
		arr, isArr := v.([]any)
		if !isArr {
			return "0", false, true
		}
		return strconv.Itoa(len(arr)), false, true
	case "JSON_PATCH":
		if len(args) < 2 {
			return null()
		}
		pt, ok := text(1)
		if !ok {
			return null()
		}
		patch, ok := decodeJSON(pt)
		if !ok {
			return null()
		}
		return encodeJSON(mergePatch(root, patch)), false, true
	case "JSON_REMOVE":
		for i := 1; i < len(args); i++ {
			p, ok := text(i)
			if !ok {
				continue
			}
			segs, err := parseJSONPath(p)
			if err != nil {
				return null()
			}
			root = removePath(root, segs)
		}
		return encodeJSON(root), false, true
	case "JSON_SET", "JSON_INSERT", "JSON_REPLACE":
		for i := 1; i+1 < len(args); i += 2 {
			p, ok := text(i)
			if !ok {
				return null()
			}
			segs, err := parseJSONPath(p)
			if err != nil {
				return null()
			}
			root = setPath(root, segs, jsonArg(args[i+1], d), name != "JSON_REPLACE", name != "JSON_INSERT")
		}
		return encodeJSON(root), false, true
	}
	return null()
}

// setPath writes v at segs: create adds missing members (and parent objects), overwrite
// replaces existing ones.
func setPath(root any, segs []pathSeg, v any, create, overwrite bool) any {
	if len(segs) == 0 {
		if overwrite {
			return v
		}
		return root
	}
	s := segs[0]
	if s.isIdx {
		arr, ok := root.([]any)
		if !ok {
			return root
		}
		i := s.index
		if s.end {
			i = len(arr)
		} else if i < 0 {
			i += len(arr)
		}
		switch {
		case i >= 0 && i < len(arr):
			if len(segs) == 1 && !overwrite {
				return arr
			}
			arr[i] = setPath(arr[i], segs[1:], v, create, overwrite)
		case i == len(arr) && create:
			arr = append(arr, setPath(nil, segs[1:], v, create, true))
		}
		return arr
	}
	m, ok := root.(map[string]any)
	if !ok {
		if root != nil || !create {
			return root
		}
		m = map[string]any{}
	}
	if cur, key, found := lookupKey(m, s.key); found {
		if len(segs) == 1 && !overwrite {
			return m
		}
		m[key] = setPath(cur, segs[1:], v, create, overwrite)
	} else if create {
		var child any
		if len(segs) > 1 && !segs[1].isIdx {
			child = map[string]any{}
		}
		m[s.key] = setPath(child, segs[1:], v, create, true)
	}
	return m
}

func removePath(root any, segs []pathSeg) any {
	if len(segs) == 0 {
		return root
	}
	s := segs[0]
	if s.isIdx {
		arr, ok := root.([]any)
		if !ok || s.end {
			return root
		}
		i := s.index
		if i < 0 {
			i += len(arr)
		}
		if i < 0 || i >= len(arr) {
			return root
		}
		if len(segs) == 1 {
			return append(arr[:i:i], arr[i+1:]...)
		}
		arr[i] = removePath(arr[i], segs[1:])
		return arr
	}
	m, ok := root.(map[string]any)
	if !ok {
		return root
	}
	cur, key, found := lookupKey(m, s.key)
	if !found {
		return root
	}
	if len(segs) == 1 {
		delete(m, key)
	} else {
		m[key] = removePath(cur, segs[1:])
	}
	return m
}

// mergePatch applies an RFC 7396 merge patch.
func mergePatch(target, patch any) any {
	pm, ok := patch.(map[string]any)
	if !ok {
		return patch
	}
	tm, ok := target.(map[string]any)
	if !ok {
		tm = map[string]any{}
	}
	for k, v := range pm {
		if v == nil {
			delete(tm, k)
			continue
		}
		tm[k] = mergePatch(tm[k], v)
	}
	return tm
}

// containsFold is CONTAINS: case-insensitive for text; when either side is not valid UTF-8
// (binary data) only ASCII letters fold and other bytes compare exactly.
func containsFold(val, needle string) bool {
	if utf8.ValidString(val) && utf8.ValidString(needle) {
		return strings.Contains(strings.ToLower(val), strings.ToLower(needle))
	}
	return bytes.Contains(asciiFold(val), asciiFold(needle))
}

func asciiFold(s string) []byte {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + 32
		}
	}
	return b
}

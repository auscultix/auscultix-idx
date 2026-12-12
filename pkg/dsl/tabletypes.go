package dsl

// Table types by purpose. CREATE TABLE ... WITH (type='...') picks storage defaults and rules:
//
//	record     rows that are read and changed one by one: mutable, rows plus column chunks (so
//	           GROUP BY and COUNT read columns), no full-text index; look-ups go through the primary
//	           key and CREATE INDEX columns
//	log        evidence and audit trails: append-only, hash-chained parts (VERIFY), batched fsync
//	analytics  wide scans and aggregates: mutable, column layout with zone maps, no full-text index
//	search     free text: mutable, row and full-text index (all text columns, or fulltext='a,b')
//	kv         key-value: exactly one primary-key column, looked up by that key
//	document   JSON documents: mutable, rows plus column chunks; every payload must be a JSON object
//	           or array; read and change parts with payload->>'$.a.b', json_set and json_patch
//	raw        data exactly as received, in any format (bytes, text, frames): append-only, batched
//	           fsync; parse='<format>' names the format pipelines and parse() use
//	timeseries readings over time: append-only, rows plus column chunks (window aggregates read
//	           columns), a required time column (time='col') that is indexed
//
// Tables created without a type keep the original behaviour (hybrid layout, every field in the full-text index).

import (
	"fmt"
	"strings"
	"time"
)

var tableTypes = map[string]struct {
	mode, layout, sync, fulltext string
}{
	"record":     {"mutable", "hybrid", "", "none"},
	"log":        {"append_only", "row", "batch", "none"},
	"analytics":  {"mutable", "columnar", "", "none"},
	"search":     {"mutable", "hybrid", "", "all"},
	"kv":         {"mutable", "row", "", "none"},
	"timeseries": {"append_only", "hybrid", "batch", "none"},
	"document":   {"mutable", "hybrid", "", "none"},
	"raw":        {"append_only", "row", "batch", "none"},
	"stream":     {"append_only", "row", "batch", "none"}, // like log, but old rows can be deleted (retention)
}

// deletable: append-only tables whose old rows can be deleted. Rows are still never changed.
func (s TableSpec) deletable() bool { return s.Type == "stream" }

// applyTableType fills unset storage options from the type and checks the type's rules.
func applyTableType(spec *TableSpec, opts map[string]string) error {
	if spec.Type == "" {
		if spec.FullText == "" {
			spec.FullText = "all"
		}
		return nil
	}
	def, ok := tableTypes[spec.Type]
	if !ok {
		return fmt.Errorf("unsupported table type %q (want record, log, analytics, search, kv, timeseries, document, raw or stream)", spec.Type)
	}
	if opts["mode"] == "" && opts["engine"] == "" {
		spec.Mode = def.mode
	}
	if opts["layout"] == "" && opts["format"] == "" && opts["engine"] == "" {
		spec.Layout = def.layout
	}
	if opts["sync"] == "" && def.sync != "" {
		spec.Sync = def.sync
	}
	if spec.FullText == "" {
		spec.FullText = def.fulltext
	}
	has := func(c string) bool {
		for _, col := range spec.Columns {
			if col.Name == c {
				return true
			}
		}
		return false
	}
	switch spec.Type {
	case "kv":
		if len(spec.PrimaryKey) != 1 {
			return fmt.Errorf("a kv table needs exactly one PRIMARY KEY column")
		}
	case "timeseries":
		if spec.TimeCol == "" {
			return fmt.Errorf("a timeseries table needs WITH (time='<column>')")
		}
		if !has(spec.TimeCol) {
			return fmt.Errorf("time column %q is not in the table", spec.TimeCol)
		}
		for i := range spec.Columns {
			if spec.Columns[i].Name == spec.TimeCol {
				spec.Columns[i].NotNull = true
			}
		}
	case "log":
		if spec.Mode != "append_only" {
			return fmt.Errorf("a log table is append-only")
		}
	}
	if spec.FullText != "all" && spec.FullText != "none" {
		for _, c := range strings.Split(spec.FullText, ",") {
			if c = strings.TrimSpace(c); c != "payload" && !has(c) {
				return fmt.Errorf("fulltext column %q is not in the table", c)
			}
		}
	}
	return nil
}

func defaultValue(v string) string {
	now := time.Now().UTC()
	switch v {
	case "CURRENT_TIMESTAMP":
		return now.Format("2006-01-02 15:04:05")
	case "CURRENT_DATE":
		return now.Format("2006-01-02")
	case "CURRENT_TIME":
		return now.Format("15:04:05")
	}
	return v
}

// applyDefaults fills DEFAULT values for columns the INSERT did not name, then checks NOT NULL.
func (mt *managedTable) applyDefaults(named []string, fields map[string]string) error {
	given := make(map[string]bool, len(named))
	for _, c := range named {
		given[strings.ToLower(c)] = true
	}
	for _, col := range mt.spec.Columns {
		if col.HasDefault && !given[col.Name] {
			if _, ok := fields[col.Name]; !ok {
				fields[col.Name] = defaultValue(col.Default)
			}
		}
	}
	return mt.checkNotNull(fields)
}

func (mt *managedTable) checkNotNull(fields map[string]string) error {
	for _, col := range mt.spec.Columns {
		if !col.NotNull || col.Name == mt.spec.AutoIncCol {
			continue
		}
		if _, ok := fields[col.Name]; !ok {
			return fmt.Errorf("NOT NULL constraint failed: %s.%s", mt.spec.Name, col.Name)
		}
	}
	return nil
}

// checkPayload enforces a document table's rule: the payload is a JSON object or array.
func (mt *managedTable) checkPayload(p []byte) error {
	if mt.spec.Type != "document" || p == nil {
		return nil
	}
	v, ok := decodeJSON(string(p))
	if !ok {
		return fmt.Errorf("a document table needs a JSON payload")
	}
	switch v.(type) {
	case map[string]any, []any:
		return nil
	}
	return fmt.Errorf("a document table needs a JSON object or array as payload")
}

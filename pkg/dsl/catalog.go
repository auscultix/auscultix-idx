package dsl

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"auscultix-idx/pkg/appendlog"
	"auscultix-idx/pkg/fsutil"
	"auscultix-idx/pkg/segment"
	"auscultix-idx/pkg/store"
)

type TableSpec struct {
	Name    string      `json:"name"`
	Mode    string      `json:"mode"`   // "mutable" | "append_only"
	Layout  string      `json:"layout"` // "hybrid" | "row" | "columnar"
	Sync    string      `json:"sync,omitempty"`
	Columns []ColumnDef `json:"columns,omitempty"`
}

type catalogFile struct {
	Version int                  `json:"version"`
	Tables  map[string]TableSpec `json:"tables"`
}

type managedTable struct {
	spec   TableSpec
	target Target
	close  func() error
}

// Catalog manages multiple named tables, each backed by its own DDL-selected
// storage engine (mutable or append_only) and segment layout (row, columnar, or hybrid).
type Catalog struct {
	mu     sync.RWMutex
	dir    string
	lock   *fsutil.Lock
	tables map[string]*managedTable
}

func OpenCatalog(dir string) (*Catalog, error) {
	tablesRoot := filepath.Join(dir, "tables")
	if err := os.MkdirAll(tablesRoot, 0755); err != nil {
		return nil, err
	}
	lock, err := fsutil.AcquireLock(filepath.Join(dir, "CATALOG.LOCK"))
	if err != nil {
		return nil, err
	}
	fsutil.CleanupTempEntries(dir)

	c := &Catalog{
		dir:    dir,
		lock:   lock,
		tables: map[string]*managedTable{},
	}

	catPath := filepath.Join(dir, "catalog.json")
	if raw, err := os.ReadFile(catPath); err == nil {
		var cf catalogFile
		if err := json.Unmarshal(raw, &cf); err != nil {
			_ = lock.Release()
			return nil, fmt.Errorf("corrupt catalog.json: %w", err)
		}
		for name, spec := range cf.Tables {
			mt, err := c.openTableDir(spec)
			if err != nil {
				_ = c.Close()
				return nil, fmt.Errorf("open table %s: %w", name, err)
			}
			c.tables[strings.ToLower(name)] = mt
		}
	} else if !os.IsNotExist(err) {
		_ = lock.Release()
		return nil, err
	}
	return c, nil
}

func (c *Catalog) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, mt := range c.tables {
		if mt.close != nil {
			_ = mt.close()
		}
	}
	c.tables = map[string]*managedTable{}
	if c.lock != nil {
		_ = c.lock.Release()
		c.lock = nil
	}
	return nil
}

func (c *Catalog) openTableDir(spec TableSpec) (*managedTable, error) {
	tblDir := filepath.Join(c.dir, "tables", spec.Name)
	layout := segment.Layout(spec.Layout)
	if layout == "" {
		layout = segment.LayoutHybrid
		spec.Layout = string(layout)
	}
	switch spec.Mode {
	case "", "mutable":
		spec.Mode = "mutable"
		st, err := store.Open(tblDir, store.Options{
			Layout:     layout,
			SyncPolicy: fsutil.SyncPolicy(spec.Sync),
		})
		if err != nil {
			return nil, err
		}
		return &managedTable{
			spec:   spec,
			target: MutableTarget{S: st},
			close:  st.Close,
		}, nil
	case "append_only":
		lg, err := appendlog.Open(tblDir, appendlog.Options{
			Layout:     layout,
			SyncPolicy: fsutil.SyncPolicy(spec.Sync),
		})
		if err != nil {
			return nil, err
		}
		return &managedTable{
			spec:   spec,
			target: AppendTarget{L: lg},
			close:  lg.Close,
		}, nil
	default:
		return nil, fmt.Errorf("unsupported table mode %q", spec.Mode)
	}
}

func (c *Catalog) persistLocked() error {
	cf := catalogFile{
		Version: 1,
		Tables:  make(map[string]TableSpec, len(c.tables)),
	}
	for name, mt := range c.tables {
		cf.Tables[name] = mt.spec
	}
	raw, err := json.MarshalIndent(cf, "", "  ")
	if err != nil {
		return err
	}
	return fsutil.WriteFileAtomic(filepath.Join(c.dir, "catalog.json"), raw, 0644)
}

func (c *Catalog) Target(table string) (Target, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	mt, ok := c.tables[strings.ToLower(table)]
	if !ok {
		return nil, false
	}
	return mt.target, true
}

func (c *Catalog) Exec(sql string) (*Result, error) {
	results, err := c.ExecAll(sql)
	if err != nil {
		return nil, err
	}
	if len(results) == 0 {
		return nil, fmt.Errorf("empty query")
	}
	return results[len(results)-1], nil
}

func (c *Catalog) ExecAll(sql string) ([]*Result, error) {
	stmts, err := parseStatements(sql)
	if err != nil {
		return nil, err
	}
	out := make([]*Result, 0, len(stmts))
	for _, st := range stmts {
		t0 := time.Now()
		var res *Result
		var execErr error
		switch s := st.(type) {
		case *CreateTableStmt:
			res, execErr = c.execCreateTable(s)
		case *DropTableStmt:
			res, execErr = c.execDropTable(s)
		case *ShowTablesStmt:
			res, execErr = c.execShowTables()
		case *DescribeTableStmt:
			res, execErr = c.execDescribeTable(s)
		case *SelectStmt:
			res, execErr = c.execOnTable(s.Table, s)
		case *InsertStmt:
			res, execErr = c.execOnTable(s.Table, s)
		case *UpdateStmt:
			res, execErr = c.execOnTable(s.Table, s)
		case *DeleteStmt:
			res, execErr = c.execOnTable(s.Table, s)
		case *SimpleStmt:
			res, execErr = c.execOnTable(s.Table, s)
		default:
			return nil, fmt.Errorf("unsupported statement type %T", st)
		}
		if execErr != nil {
			return nil, execErr
		}
		res.TookMs = float64(time.Since(t0).Microseconds()) / 1000.0
		out = append(out, res)
	}
	return out, nil
}

func (c *Catalog) execOnTable(table string, st any) (*Result, error) {
	if table == "" {
		return nil, fmt.Errorf("table name is required")
	}
	c.mu.RLock()
	mt, ok := c.tables[strings.ToLower(table)]
	c.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("table %q does not exist", table)
	}
	return execOne(mt.target, st)
}

func (c *Catalog) execCreateTable(s *CreateTableStmt) (*Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	name := strings.ToLower(s.Table)
	if _, exists := c.tables[name]; exists {
		if s.IfNotExists {
			return &Result{Command: "CREATE TABLE", Affected: 0}, nil
		}
		return nil, fmt.Errorf("table %q already exists", name)
	}

	spec := TableSpec{
		Name:    name,
		Mode:    s.Mode,
		Layout:  s.Layout,
		Sync:    s.Sync,
		Columns: s.Columns,
	}
	mt, err := c.openTableDir(spec)
	if err != nil {
		return nil, err
	}
	c.tables[name] = mt
	if err := c.persistLocked(); err != nil {
		delete(c.tables, name)
		_ = mt.close()
		return nil, err
	}
	return &Result{
		Command:  "CREATE TABLE",
		Affected: 1,
		Rows: []map[string]any{{
			"table":  spec.Name,
			"mode":   spec.Mode,
			"layout": spec.Layout,
		}},
	}, nil
}

func (c *Catalog) execDropTable(s *DropTableStmt) (*Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	name := strings.ToLower(s.Table)
	mt, exists := c.tables[name]
	if !exists {
		if s.IfExists {
			return &Result{Command: "DROP TABLE", Affected: 0}, nil
		}
		return nil, fmt.Errorf("table %q does not exist", name)
	}
	delete(c.tables, name)
	if err := c.persistLocked(); err != nil {
		c.tables[name] = mt
		return nil, err
	}
	if mt.close != nil {
		_ = mt.close()
	}
	_ = os.RemoveAll(filepath.Join(c.dir, "tables", name))
	return &Result{Command: "DROP TABLE", Affected: 1}, nil
}

func (c *Catalog) execShowTables() (*Result, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	names := make([]string, 0, len(c.tables))
	for n := range c.tables {
		names = append(names, n)
	}
	sort.Strings(names)

	rows := make([]map[string]any, 0, len(names))
	for _, n := range names {
		mt := c.tables[n]
		st := mt.target.Stats()
		rows = append(rows, map[string]any{
			"table":            mt.spec.Name,
			"mode":             mt.spec.Mode,
			"layout":           mt.spec.Layout,
			"docs":             st.TotalDocs,
			"segments":         st.SegmentCount,
			"compressed_bytes": st.CompressedBytes,
		})
	}
	return &Result{
		Command: "SHOW TABLES",
		Count:   len(rows),
		Rows:    rows,
	}, nil
}

func (c *Catalog) execDescribeTable(s *DescribeTableStmt) (*Result, error) {
	c.mu.RLock()
	mt, ok := c.tables[strings.ToLower(s.Table)]
	c.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("table %q does not exist", s.Table)
	}
	st := mt.target.Stats()
	rows := []map[string]any{{
		"table":            mt.spec.Name,
		"mode":             mt.spec.Mode,
		"layout":           mt.spec.Layout,
		"columns":          mt.spec.Columns,
		"docs":             st.TotalDocs,
		"segments":         st.SegmentCount,
		"raw_bytes":        st.RawBytes,
		"compressed_bytes": st.CompressedBytes,
	}}
	return &Result{
		Command: "DESCRIBE",
		Count:   1,
		Rows:    rows,
		Stats:   &st,
	}, nil
}

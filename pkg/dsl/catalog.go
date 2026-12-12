package dsl

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"auscultix-idx/pkg/appendlog"
	"auscultix-idx/pkg/btree"
	"auscultix-idx/pkg/fsutil"
	"auscultix-idx/pkg/segment"
	"auscultix-idx/pkg/store"
	"auscultix-idx/pkg/tokenizer"
)

type TableSpec struct {
	Name       string      `json:"name"`
	SQL        string      `json:"sql,omitempty"` // CREATE TABLE as written, kept for sqlite_master
	Mode       string      `json:"mode"`          // "mutable" | "append_only"
	Layout     string      `json:"layout"`        // "hybrid" | "row" | "columnar"
	Sync       string      `json:"sync,omitempty"`
	Columns    []ColumnDef `json:"columns,omitempty"`
	AutoIncCol string      `json:"autoIncCol,omitempty"`
	NextSeq    uint64      `json:"nextSeq,omitempty"`
	PrimaryKey []string    `json:"primaryKey,omitempty"`
	UniqueKeys [][]string  `json:"uniqueKeys,omitempty"`
	Indexes    []string    `json:"indexes,omitempty"`
	Type       string      `json:"type,omitempty"`     // purpose: record, log, analytics, search, kv, timeseries, document, raw, stream
	FullText   string      `json:"fulltext,omitempty"` // "all", "none" or a comma list of columns
	TimeCol    string      `json:"timeCol,omitempty"`  // timeseries
	Parse      string      `json:"parse,omitempty"`    // format of the payload, for pipelines (raw)
	// Analyzers are copies of the tokenizing rules of columns with their own (column -> rules)
	Analyzers map[string]tokenizer.Spec `json:"analyzers,omitempty"`
}

type catalogFile struct {
	Version   int                  `json:"version"`
	Tables    map[string]TableSpec `json:"tables"`
	Formats   []FormatSpec         `json:"formats,omitempty"`
	Pipelines []PipelineSpec       `json:"pipelines,omitempty"`
	Matchers  []MatcherSpec        `json:"matchers,omitempty"`
	Analyzers []tokenizer.Spec     `json:"analyzers,omitempty"`
}

// pseudo names the engine's own document part a column refers to ("key", "payload") or returns
// "" when the table declares a column of that name itself, so it is stored as an ordinary column.
func (mt *managedTable) pseudo(col string) string {
	cl := strings.ToLower(col)
	if cl != "key" && cl != "payload" {
		return col
	}
	for _, c := range mt.spec.Columns {
		if strings.EqualFold(c.Name, cl) {
			return ""
		}
	}
	return col
}

type managedTable struct {
	readOnly      bool // the catalog was opened read-only: the index file is read, never written
	fedByPipeline bool // a pipeline writes parsed fields into this table (set by pipeline start)
	spec          TableSpec
	target        Target
	close         func() error
	idxMu         sync.RWMutex
	colTypes      map[string]string
	fieldIdx      map[string]*colIndex
	uniqueIdx     map[string]*uniqueIndex
	idxTree       *btree.Tree
	dir           string // table folder, for the index snapshot
	notifyMu      sync.Mutex
	notify        chan struct{} // closed when rows are written (see changed)
}

// Catalog manages multiple named tables, each backed by its own DDL-selected
// storage engine (mutable or append_only) and segment layout (row, columnar, or hybrid).
type Catalog struct {
	mu           sync.RWMutex
	dir          string
	txLog        *os.File // tx_commit.log (txlog.go)
	readOnly     bool     // OpenCatalogReadOnly
	seqDirty     bool     // a table's next number is newer than catalog.json (written at close)
	lock         *fsutil.Lock
	tables       map[string]*managedTable
	formats      map[string]FormatSpec
	pipes        map[string]*pipeline
	matchers     map[string]*matcher
	monMu        sync.Mutex
	mon          *monitor
	analyzers    map[string]tokenizer.Spec
	txLockMu     sync.Mutex
	activeWriter *TxState
	// BusyTimeout is how long a write waits for another transaction to finish (default 10s).
	BusyTimeout time.Duration
}

func OpenCatalog(dir string) (*Catalog, error) { return openCatalog(dir, false) }

// OpenCatalogReadOnly opens a catalog for reading only, without the lock and without changing
// any file, so several processes can read it at once. Meant for data that is replaced whole
// (built in another folder, then switched to), never written while it is read. Statements
// other than reads are refused. A catalog with a commit still to replay is refused: open it
// once for writing first.
func OpenCatalogReadOnly(dir string) (*Catalog, error) { return openCatalog(dir, true) }

func openCatalog(dir string, readOnly bool) (*Catalog, error) {
	tablesRoot := filepath.Join(dir, "tables")
	var lock *fsutil.Lock
	if readOnly {
		if _, err := os.Stat(filepath.Join(dir, "catalog.json")); err != nil {
			return nil, err
		}
	} else {
		if err := os.MkdirAll(tablesRoot, 0755); err != nil {
			return nil, err
		}
		var err error
		if lock, err = fsutil.AcquireLock(filepath.Join(dir, "CATALOG.LOCK")); err != nil {
			return nil, err
		}
		fsutil.CleanupTempEntries(dir)
	}

	c := &Catalog{
		dir:       dir,
		readOnly:  readOnly,
		lock:      lock,
		tables:    map[string]*managedTable{},
		formats:   map[string]FormatSpec{},
		pipes:     map[string]*pipeline{},
		matchers:  map[string]*matcher{},
		analyzers: map[string]tokenizer.Spec{},
	}
	var pipeSpecs []PipelineSpec
	var matcherSpecs []MatcherSpec

	catPath := filepath.Join(dir, "catalog.json")
	if raw, err := os.ReadFile(catPath); err == nil {
		var cf catalogFile
		if err := json.Unmarshal(raw, &cf); err != nil {
			if lock != nil {
				_ = lock.Release()
			}
			return nil, fmt.Errorf("corrupt catalog.json: %w", err)
		}
		if readOnly && c.commitPending() {
			return nil, fmt.Errorf("%s has a commit still to apply: open it once for writing", dir)
		}
		for name, spec := range cf.Tables {
			mt, err := c.openTableDir(spec)
			if err != nil {
				_ = c.Close()
				return nil, fmt.Errorf("open table %s: %w", name, err)
			}
			c.tables[strings.ToLower(name)] = mt
		}
		for _, a := range cf.Analyzers {
			if err := registerAnalyzer(c, a); err != nil {
				_ = c.Close()
				return nil, fmt.Errorf("analyzer %s: %w", a.Name, err)
			}
			c.analyzers[a.Name] = a
		}
		for _, f := range cf.Formats {
			if err := registerFormat(c, f); err != nil {
				_ = c.Close()
				return nil, fmt.Errorf("format %s: %w", f.Name, err)
			}
			c.formats[f.Name] = f
		}
		pipeSpecs, matcherSpecs = cf.Pipelines, cf.Matchers
	} else if !os.IsNotExist(err) {
		if lock != nil {
			_ = lock.Release()
		}
		return nil, err
	}
	if readOnly {
		return c, nil // no pipelines, matchers or monitor: they write
	}
	if err := c.recoverCommitJournal(); err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("recover commit journal: %w", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, ps := range pipeSpecs {
		if err := c.startPipelineLocked(ps); err != nil {
			// keep the definition; it shows as failed until fixed or dropped
			c.pipes[ps.Name] = &pipeline{spec: ps, c: c, stop: func() {}, status: PipelineStatus{Name: ps.Name, State: "error", LastError: err.Error()}}
		}
	}
	for _, ms := range matcherSpecs {
		if err := c.startMatcherLocked(ms); err != nil {
			c.matchers[ms.Name] = &matcher{spec: ms, c: c, stop: func() {}, status: MatcherStatus{Name: ms.Name, State: "error", LastError: err.Error()}}
		}
	}
	return c, nil
}

func (c *Catalog) Close() error {
	c.stopMonitor()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, pl := range c.pipes {
		pl.stop()
		pl.mu.Lock()
		pl.status.State = "closed"
		pl.mu.Unlock()
	}
	for _, m := range c.matchers {
		m.stop()
	}
	for name := range c.formats {
		unregisterFormat(c, name)
	}
	for name := range c.analyzers {
		unregisterAnalyzer(c, name)
	}
	pending := !c.readOnly && c.commitPending() // a commit still to be replayed: the indexes may not match the rows
	if !pending && c.seqDirty && !c.readOnly {
		_ = c.persistLocked()
	}
	if c.txLog != nil {
		_ = c.txLog.Close()
		c.txLog = nil
	}
	for _, mt := range c.tables {
		if pending {
			mt.abandonIndex() // keep the last index commit; the next open catches up from it
		}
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
			FullText:   spec.FullText,
			Analyzers:  spec.Analyzers,
			ReadOnly:   c.readOnly,
		})
		if err != nil {
			return nil, err
		}
		mt := &managedTable{
			spec:     spec,
			target:   MutableTarget{S: st},
			dir:      tblDir,
			readOnly: c.readOnly,
		}
		mt.close = func() error { _ = mt.closeIndex(); return st.Close() }
		if err := mt.initIndexes(); err != nil {
			_ = st.Close()
			return nil, err
		}
		return mt, nil
	case "append_only":
		if c.readOnly {
			return nil, fmt.Errorf("read-only open: append-only table %s is not supported", spec.Name)
		}
		lg, err := appendlog.Open(tblDir, appendlog.Options{
			Layout:     layout,
			SyncPolicy: fsutil.SyncPolicy(spec.Sync),
			FullText:   spec.FullText,
			Analyzers:  spec.Analyzers,
		})
		if err != nil {
			return nil, err
		}
		mt := &managedTable{
			spec:   spec,
			target: AppendTarget{L: lg},
			dir:    tblDir,
		}
		mt.close = func() error { _ = mt.closeIndex(); return lg.Close() }
		if err := mt.initIndexes(); err != nil {
			_ = lg.Close()
			return nil, err
		}
		return mt, nil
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
	for _, f := range c.formats {
		cf.Formats = append(cf.Formats, f)
	}
	sort.Slice(cf.Formats, func(i, j int) bool { return cf.Formats[i].Name < cf.Formats[j].Name })
	for _, pl := range c.pipes {
		cf.Pipelines = append(cf.Pipelines, pl.spec)
	}
	sort.Slice(cf.Pipelines, func(i, j int) bool { return cf.Pipelines[i].Name < cf.Pipelines[j].Name })
	for _, m := range c.matchers {
		cf.Matchers = append(cf.Matchers, m.spec)
	}
	for _, a := range c.analyzers {
		cf.Analyzers = append(cf.Analyzers, a)
	}
	sort.Slice(cf.Analyzers, func(i, j int) bool { return cf.Analyzers[i].Name < cf.Analyzers[j].Name })
	sort.Slice(cf.Matchers, func(i, j int) bool { return cf.Matchers[i].Name < cf.Matchers[j].Name })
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
	return c.ExecParams(sql)
}

func (c *Catalog) ExecParams(sql string, params ...any) (*Result, error) {
	results, err := c.ExecAllCtxParams(context.Background(), sql, params)
	if err != nil {
		return nil, err
	}
	if len(results) == 0 {
		return nil, fmt.Errorf("empty query")
	}
	return results[len(results)-1], nil
}

func (c *Catalog) ExecAll(sql string) ([]*Result, error) {
	return c.ExecAllCtxParams(context.Background(), sql, nil)
}

func (c *Catalog) ExecAllCtx(ctx context.Context, sql string) ([]*Result, error) {
	return c.ExecAllCtxParams(ctx, sql, nil)
}

func (c *Catalog) ExecAllCtxParams(ctx context.Context, sql string, params []any) ([]*Result, error) {
	return c.ExecAllCtxParamsTx(ctx, sql, params, nil)
}

// ExecAllCtxParamsTx executes SQL statements with bound parameters and an optional persistent TxState.
func (c *Catalog) ExecAllCtxParamsTx(ctx context.Context, sql string, params []any, tx *TxState) ([]*Result, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	localTx := false
	if tx == nil {
		tx = c.NewTxState()
		localTx = true
	}
	stmts, err := parseStatementsParams(sql, params)
	if err == nil && c.readOnly {
		for _, st := range stmts {
			if !stmtReadOnly(st) {
				return nil, fmt.Errorf("catalog opened read-only: only reads are allowed")
			}
		}
	}
	if err != nil {
		if !localTx && tx.IsActive() {
			tx.setAborted(true)
		}
		return nil, err
	}
	out := make([]*Result, 0, len(stmts))

	execSingle := func(st any) (*Result, error) {
		if err := refuseSystemWrite(st, tx); err != nil {
			return nil, err
		}
		t0 := time.Now()
		var res *Result
		var execErr error
		switch s := st.(type) {
		case *CreateTableStmt:
			res, execErr = c.execCreateTable(s)
		case *CreateIndexStmt:
			res, execErr = c.execCreateIndex(s)
		case *AlterTableStmt:
			if s.Drop != "" {
				res, execErr = c.execDropColumn(s, tx)
				break
			}
			res, execErr = c.execAlterTable(s)
			if execErr == nil && s.Column.HasDefault && !strings.HasPrefix(s.Column.Default, "CURRENT_") {
				// rows written before the column existed read its default, as in SQLite
				_, execErr = c.execOnTableTx(s.Table, &UpdateStmt{Table: s.Table,
					Sets: map[string]string{s.Column.Name: s.Column.Default}, SetNulls: map[string]bool{}}, tx)
			}
		case *DropTableStmt:
			res, execErr = c.execDropTable(s)
		case *CreateFormatStmt:
			res, execErr = c.execCreateFormat(s)
		case *CreatePipelineStmt:
			res, execErr = c.execCreatePipeline(s)
		case *CreateMatcherStmt:
			res, execErr = c.execCreateMatcher(s)
		case *CreateAnalyzerStmt:
			res, execErr = c.execCreateAnalyzer(s)
		case *DropObjectStmt:
			res, execErr = c.execDropObject(s)
		case *ShowObjectsStmt:
			res, execErr = c.execShowObjects(s)
		case *ShowTablesStmt:
			res, execErr = c.execShowTables()
		case *DescribeTableStmt:
			res, execErr = c.execDescribeTable(s)
		case *BackupStmt:
			res, execErr = c.execBackup(s)
		case *SelectStmt:
			if s.gen != nil && c.preferGeneral(s) {
				gres, gerr := c.execGenSelect(&GenSelectStmt{sel: s.gen}, tx)
				if gerr == nil {
					res = gres
					break
				}
				if c.missingColumn(s, gerr) {
					return nil, gerr // as SQLite: a column the table does not have
				} // engine-only columns (payload, parsed fields): the fast path knows them
			}
			if err := c.resolveSubqueries(s.Where, tx); err != nil {
				return nil, err
			}
			defer func(s *SelectStmt) {
				if res != nil && res.Columns == nil {
					res.Columns = c.fastColumns(s)
				}
			}(s)
			if len(s.Joins) > 0 || s.Join != nil {
				res, execErr = c.execSelectWithJoinTx(s, tx)
			} else {
				res, execErr = c.execOnTableTx(s.Table, s, tx)
			}
		case *InsertStmt:
			if strings.EqualFold(s.Table, sequenceName) {
				res, execErr = c.execSequenceWrite(s)
				break
			}
			res, execErr = c.execOnTableTx(s.Table, s, tx)
		case *UpdateStmt:
			if strings.EqualFold(s.Table, sequenceName) {
				res, execErr = c.execSequenceWrite(s)
				break
			}
			if err := c.resolveSubqueries(s.Where, tx); err != nil {
				return nil, err
			}
			res, execErr = c.execOnTableTx(s.Table, s, tx)
		case *GenSelectStmt:
			res, execErr = c.execGenSelect(s, tx)
		case *PragmaStmt:
			res, execErr = c.execPragma(s, tx)
		case *GenInsertStmt:
			res, execErr = c.execGenInsert(s, tx)
		case *GenUpdateStmt:
			res, execErr = c.execGenUpdate(s, tx)
		case *GenDeleteStmt, *DeleteStmt:
			var ds *DeleteStmt
			if g, ok := st.(*GenDeleteStmt); ok {
				if ds, execErr = c.genDelete(g, tx); execErr != nil {
					return nil, execErr
				}
				if ds == nil {
					res = &Result{Command: "DELETE"}
					break
				}
			} else {
				ds = st.(*DeleteStmt)
			}
			if err := c.resolveSubqueries(ds.Where, tx); err != nil {
				return nil, err
			}
			if !tx.IsActive() && c.hasReferencing(ds.Table) { // foreign keys: all or nothing
				tx.begin()
				res, execErr = c.execOnTableTx(ds.Table, ds, tx)
				if execErr != nil {
					_ = c.rollbackTx(tx)
				} else if _, err := c.commitTx(tx); err != nil {
					execErr = err
				}
			} else {
				res, execErr = c.execOnTableTx(ds.Table, ds, tx)
			}
		case *SimpleStmt:
			res, execErr = c.execOnTableTx(s.Table, s, tx)
		default:
			return nil, fmt.Errorf("unsupported statement type %T", st)
		}
		if execErr != nil {
			return nil, execErr
		}
		res.TookMs = float64(time.Since(t0).Microseconds()) / 1000.0
		return res, nil
	}

	for _, st := range stmts {
		if err := ctx.Err(); err != nil {
			if localTx && tx.active {
				_ = c.rollbackTx(tx)
			}
			return nil, err
		}
		if txs, ok := st.(*TxStmt); ok {
			switch txs.Action {
			case "BEGIN":
				if tx.IsActive() {
					return nil, fmt.Errorf("transaction already active")
				}
				tx.begin()
				out = append(out, &Result{Command: "BEGIN"})
			case "ROLLBACK":
				if err := c.rollbackTx(tx); err != nil {
					return nil, err
				}
				out = append(out, &Result{Command: "ROLLBACK"})
			case "COMMIT":
				if !tx.IsActive() {
					return nil, fmt.Errorf("no active transaction to COMMIT")
				}
				if tx.isAborted() {
					_ = c.rollbackTx(tx)
					return nil, fmt.Errorf("current transaction is aborted, rolled back instead of COMMIT")
				}
				cnt, err := c.commitTx(tx)
				if err != nil {
					return nil, err
				}
				out = append(out, &Result{Command: "COMMIT", Affected: cnt})
			}
			continue
		}

		if tx.isAborted() {
			return nil, fmt.Errorf("current transaction is aborted, commands ignored until ROLLBACK")
		}

		res, err := execSingle(st)
		if err != nil {
			if tx.IsActive() {
				if localTx {
					_ = c.rollbackTx(tx)
				} else {
					tx.setAborted(true)
				}
			}
			return nil, err
		}
		out = append(out, res)
	}
	if localTx && tx.IsActive() {
		_ = c.rollbackTx(tx)
	}
	return out, nil
}

func normalizeQualCol(col, tblLow, aliasLow string) (string, error) {
	if isExprCol(col) {
		return col, nil
	}
	if base, path, ok := strings.Cut(col, "->"); ok { // path column: only the base can be qualified
		b, err := normalizeQualCol(base, tblLow, aliasLow)
		if err != nil {
			return "", err
		}
		return b + "->" + path, nil
	}
	pfx, rest, hasDot := strings.Cut(strings.ToLower(col), ".")
	if !hasDot {
		return col, nil
	}
	if pfx == tblLow || (aliasLow != "" && pfx == aliasLow) {
		return rest, nil
	}
	return "", fmt.Errorf("unknown table or alias %q in %q", pfx, col)
}

func normalizeExprQuals(ex Expr, tblLow, aliasLow string) error {
	if ex == nil {
		return nil
	}
	switch e := ex.(type) {
	case *BinaryExpr:
		if err := normalizeExprQuals(e.Left, tblLow, aliasLow); err != nil {
			return err
		}
		return normalizeExprQuals(e.Right, tblLow, aliasLow)
	case *NotExpr:
		return normalizeExprQuals(e.Inner, tblLow, aliasLow)
	case *CompareExpr:
		c, err := normalizeQualCol(e.Col, tblLow, aliasLow)
		if err != nil {
			return err
		}
		e.Col = c
		if e.ValCol != "" {
			vc, err := normalizeQualCol(e.ValCol, tblLow, aliasLow)
			if err != nil {
				return err
			}
			e.ValCol = vc
		}
	case *InExpr:
		c, err := normalizeQualCol(e.Col, tblLow, aliasLow)
		if err != nil {
			return err
		}
		e.Col = c
	case *BetweenExpr:
		c, err := normalizeQualCol(e.Col, tblLow, aliasLow)
		if err != nil {
			return err
		}
		e.Col = c
	case *IsNullExpr:
		c, err := normalizeQualCol(e.Col, tblLow, aliasLow)
		if err != nil {
			return err
		}
		e.Col = c
	}
	return nil
}

func normalizeScalarQuals(ex ScalarExpr, tblLow, aliasLow string) error {
	if ex == nil {
		return nil
	}
	switch e := ex.(type) {
	case *scalarCol:
		c, err := normalizeQualCol(e.col, tblLow, aliasLow)
		if err != nil {
			return err
		}
		e.col = c
	case *scalarBin:
		if err := normalizeScalarQuals(e.left, tblLow, aliasLow); err != nil {
			return err
		}
		return normalizeScalarQuals(e.right, tblLow, aliasLow)
	case *scalarFunc:
		for _, a := range e.args {
			if err := normalizeScalarQuals(a, tblLow, aliasLow); err != nil {
				return err
			}
		}
	case *scalarCase:
		if err := normalizeScalarQuals(e.target, tblLow, aliasLow); err != nil {
			return err
		}
		for _, br := range e.branches {
			if err := normalizeExprQuals(br.cond, tblLow, aliasLow); err != nil {
				return err
			}
			if err := normalizeScalarQuals(br.eq, tblLow, aliasLow); err != nil {
				return err
			}
			if err := normalizeScalarQuals(br.then, tblLow, aliasLow); err != nil {
				return err
			}
		}
		return normalizeScalarQuals(e.elseExpr, tblLow, aliasLow)
	}
	return nil
}

func normalizeSingleTableStmt(tbl string, st any) error {
	tblLow := strings.ToLower(tbl)
	switch s := st.(type) {
	case *SelectStmt:
		al := strings.ToLower(s.Alias)
		for i := range s.Items {
			it := &s.Items[i]
			if it.Col != "*" && !strings.Contains(it.Col, "(") {
				c, err := normalizeQualCol(it.Col, tblLow, al)
				if err != nil {
					return err
				}
				if c != it.Col && it.Alias == "" && it.Expr == nil {
					it.Alias = c
				}
				it.Col = c
			}
			if err := normalizeScalarQuals(it.Expr, tblLow, al); err != nil {
				return err
			}
		}
		if err := normalizeExprQuals(s.Where, tblLow, al); err != nil {
			return err
		}
		for i := range s.GroupBy {
			c, err := normalizeQualCol(s.GroupBy[i], tblLow, al)
			if err != nil {
				return err
			}
			s.GroupBy[i] = c
		}
		for i := range s.OrderBy {
			c, err := normalizeQualCol(s.OrderBy[i].Col, tblLow, al)
			if err != nil {
				return err
			}
			s.OrderBy[i].Col = c
		}
	case *UpdateStmt:
		if err := normalizeExprQuals(s.Where, tblLow, ""); err != nil {
			return err
		}
		for _, ex := range s.SetExprs {
			if err := normalizeScalarQuals(ex, tblLow, ""); err != nil {
				return err
			}
		}
	case *DeleteStmt:
		return normalizeExprQuals(s.Where, tblLow, "")
	case *InsertStmt:
		return normalizeExprQuals(s.ConflictWhere, tblLow, strings.ToLower(s.Alias))
	}
	return nil
}

func (c *Catalog) execOnTableTx(table string, st any, tx *TxState) (*Result, error) {
	if table == "" {
		return nil, fmt.Errorf("table name is required")
	}
	c.mu.RLock()
	mt, ok := c.tables[strings.ToLower(table)]
	c.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("table %q does not exist", table)
	}
	if err := normalizeSingleTableStmt(table, st); err != nil {
		return nil, err
	}
	switch s := st.(type) {
	case *InsertStmt:
		return c.execInsertTable(mt, s, tx)
	case *UpdateStmt:
		res, err := c.execUpdateTable(mt, s, tx)
		if err == nil && (tx == nil || !tx.IsActive()) {
			mt.signal()
		}
		return res, err
	case *fkDelete:
		return c.execDeleteTableDepth(mt, s.DeleteStmt, tx, s.depth)
	case *DeleteStmt:
		res, err := c.execDeleteTable(mt, s, tx)
		if err == nil && (tx == nil || !tx.IsActive()) {
			mt.signal()
		}
		return res, err
	case *SelectStmt:
		return c.execSelectTableTx(mt, s, tx)
	default:
		return execOne(mt.target, st)
	}
}

func validateInsertSchema(cols []ColumnDef, s *InsertStmt) error {
	if len(cols) == 0 {
		return nil
	}
	colTypes := make(map[string]string, len(cols))
	for _, col := range cols {
		colTypes[strings.ToLower(col.Name)] = strings.ToUpper(col.Type)
	}
	for rIdx, row := range s.Rows {
		for cIdx, colName := range s.Cols {
			if cIdx >= len(row) {
				continue
			}
			if s.RowNulls != nil && rIdx < len(s.RowNulls) && cIdx < len(s.RowNulls[rIdx]) && s.RowNulls[rIdx][cIdx] {
				continue
			}
			typ, ok := colTypes[strings.ToLower(colName)]
			if !ok {
				continue
			}
			if err := validateColumnValue(colName, typ, row[cIdx]); err != nil {
				return fmt.Errorf("row %d: %w", rIdx+1, err)
			}
		}
	}
	return nil
}

func validateUpdateSchema(cols []ColumnDef, s *UpdateStmt) error {
	if len(cols) == 0 {
		return nil
	}
	colTypes := make(map[string]string, len(cols))
	for _, col := range cols {
		colTypes[strings.ToLower(col.Name)] = strings.ToUpper(col.Type)
	}
	for k, v := range s.Sets {
		if s.SetNulls != nil && s.SetNulls[k] {
			continue
		}
		if s.SetExprs != nil {
			if ex, hasEx := s.SetExprs[k]; hasEx {
				if _, isLit := ex.(*scalarLit); !isLit {
					continue
				}
			}
		}
		if typ, ok := colTypes[strings.ToLower(k)]; ok {
			if err := validateColumnValue(k, typ, v); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateColumnValue(col, typ, val string) error {
	if val == "" {
		return nil
	}
	switch typ {
	case "UINT64", "UINT":
		if _, err := strconv.ParseUint(val, 10, 64); err != nil {
			return fmt.Errorf("column %q expects %s, got %q", col, typ, val)
		}
	case "INT64", "INT", "INTEGER":
		if _, err := strconv.ParseInt(val, 10, 64); err != nil {
			return fmt.Errorf("column %q expects %s, got %q", col, typ, val)
		}
	case "FLOAT64", "FLOAT", "DOUBLE", "REAL":
		if _, err := strconv.ParseFloat(val, 64); err != nil {
			return fmt.Errorf("column %q expects %s, got %q", col, typ, val)
		}
	case "BOOL", "BOOLEAN":
		if _, err := strconv.ParseBool(val); err != nil {
			return fmt.Errorf("column %q expects %s, got %q", col, typ, val)
		}
	}
	return nil
}

func (c *Catalog) execAlterTable(s *AlterTableStmt) (*Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	name := strings.ToLower(s.Table)
	mt, ok := c.tables[name]
	if !ok {
		return nil, fmt.Errorf("table %q does not exist", name)
	}
	for _, existing := range mt.spec.Columns {
		if strings.EqualFold(existing.Name, s.Column.Name) {
			return nil, fmt.Errorf("column %q already exists on table %q", s.Column.Name, name)
		}
	}
	mt.spec.Columns = append(mt.spec.Columns, s.Column)
	mt.idxMu.Lock()
	mt.colTypes[strings.ToLower(s.Column.Name)] = strings.ToUpper(s.Column.Type) // results typed like the other columns
	mt.idxMu.Unlock()
	prevSQL := mt.spec.SQL
	if s.ColSQL != "" {
		mt.spec.SQL = addColumnSQL(prevSQL, s.ColSQL)
	}
	if err := c.persistLocked(); err != nil {
		mt.spec.Columns = mt.spec.Columns[:len(mt.spec.Columns)-1]
		mt.spec.SQL = prevSQL
		return nil, err
	}
	return &Result{
		Command:  "ALTER TABLE",
		Affected: 1,
		Rows: []map[string]any{{
			"table":  name,
			"column": s.Column.Name,
			"type":   s.Column.Type,
		}},
	}, nil
}

func (c *Catalog) resolveSubqueries(ex Expr, tx *TxState) error {
	if ex == nil {
		return nil
	}
	switch e := ex.(type) {
	case *BinaryExpr:
		if err := c.resolveSubqueries(e.Left, tx); err != nil {
			return err
		}
		return c.resolveSubqueries(e.Right, tx)
	case *NotExpr:
		return c.resolveSubqueries(e.Inner, tx)
	case *InExpr:
		if e.Subquery != nil {
			var subRes *Result
			var err error
			if len(e.Subquery.Joins) > 0 || e.Subquery.Join != nil {
				subRes, err = c.execSelectWithJoinTx(e.Subquery, tx)
			} else {
				subRes, err = c.execOnTableTx(e.Subquery.Table, e.Subquery, tx)
			}
			if err != nil {
				return err
			}
			vals := make([]string, 0, len(subRes.Rows))
			for _, r := range subRes.Rows {
				for _, v := range r {
					if v != nil {
						vals = append(vals, fmt.Sprint(v))
					}
					break
				}
			}
			e.Vals = vals
			e.Subquery = nil
		}
	}
	return nil
}

func extractTableFilter(ex Expr, targetAlias, targetTable string, allowUnqualified bool, isUniqueLeftCol func(string) bool) Expr {
	if ex == nil {
		return nil
	}
	aliasPfx := strings.ToLower(targetAlias) + "."
	tblPfx := strings.ToLower(targetTable) + "."
	resolveCol := func(col string) (string, bool) {
		cl := strings.ToLower(col)
		if targetAlias != "" && strings.HasPrefix(cl, aliasPfx) {
			return strings.TrimPrefix(cl, aliasPfx), true
		}
		if strings.HasPrefix(cl, tblPfx) {
			return strings.TrimPrefix(cl, tblPfx), true
		}
		if allowUnqualified && !strings.Contains(cl, ".") && (isUniqueLeftCol == nil || isUniqueLeftCol(cl)) {
			return cl, true
		}
		return "", false
	}

	switch e := ex.(type) {
	case *BinaryExpr:
		if e.Op == "AND" {
			l := extractTableFilter(e.Left, targetAlias, targetTable, allowUnqualified, isUniqueLeftCol)
			r := extractTableFilter(e.Right, targetAlias, targetTable, allowUnqualified, isUniqueLeftCol)
			if l != nil && r != nil {
				return &BinaryExpr{Op: "AND", Left: l, Right: r}
			}
			if l != nil {
				return l
			}
			return r
		}
		return nil
	case *CompareExpr:
		if e.ValCol != "" {
			return nil
		}
		if c, ok := resolveCol(e.Col); ok {
			cp := *e
			cp.Col = c
			return &cp
		}
	case *InExpr:
		if e.Subquery != nil {
			return nil
		}
		if c, ok := resolveCol(e.Col); ok {
			cp := *e
			cp.Col = c
			return &cp
		}
	case *BetweenExpr:
		if c, ok := resolveCol(e.Col); ok {
			cp := *e
			cp.Col = c
			return &cp
		}
	case *IsNullExpr:
		if c, ok := resolveCol(e.Col); ok {
			cp := *e
			cp.Col = c
			return &cp
		}
	}
	return nil
}

func (c *Catalog) execSelectWithJoin(s *SelectStmt) (*Result, error) {
	return c.execSelectWithJoinTx(s, nil)
}

func (c *Catalog) execSelectWithJoinTx(s *SelectStmt, tx *TxState) (*Result, error) {
	joins := s.Joins
	if len(joins) == 0 && s.Join != nil {
		joins = []*JoinClause{s.Join}
	}
	jcols, _ := joinColumns(s, joins) // nil: whole rows
	c.mu.RLock()
	leftMT, okL := c.tables[strings.ToLower(s.Table)]
	rightMTs := make([]*managedTable, len(joins))
	for i, jc := range joins {
		rmt, okR := c.tables[strings.ToLower(jc.Table)]
		if !okR {
			c.mu.RUnlock()
			return nil, fmt.Errorf("table %q does not exist", jc.Table)
		}
		rightMTs[i] = rmt
	}
	c.mu.RUnlock()
	if !okL {
		return nil, fmt.Errorf("table %q does not exist", s.Table)
	}

	leftAlias := s.Alias
	if leftAlias == "" {
		leftAlias = strings.ToLower(s.Table)
	}

	isUniqueLeftCol := func(col string) bool {
		for _, rmt := range rightMTs {
			for _, rc := range rmt.spec.Columns {
				if strings.EqualFold(rc.Name, col) {
					return false
				}
			}
		}
		for _, lc := range leftMT.spec.Columns {
			if strings.EqualFold(lc.Name, col) {
				return true
			}
		}
		return false
	}

	// Push down single-table WHERE predicates (and secondary index lookups) to the left table before joining.
	leftFilter := extractTableFilter(s.Where, leftAlias, s.Table, true, isUniqueLeftCol)
	var leftDocs []segment.Document
	var err error
	if leftFilter != nil {
		cands, cerr := fetchTableCandidatesCols(leftMT, leftFilter, jcols)
		if cerr != nil {
			return nil, cerr
		}
		leftDocs = make([]segment.Document, 0, len(cands))
		for _, ld := range cands {
			if evalExpr(ld, leftFilter) {
				leftDocs = append(leftDocs, ld)
			}
		}
	} else if drove, ok, derr := c.driveLeftFromRight(s, joins, rightMTs, leftMT, leftAlias, jcols); derr != nil {
		return nil, derr
	} else if ok {
		leftDocs = drove
	} else {
		leftDocs, err = leftMT.target.AllDocs()
		if err != nil {
			return nil, err
		}
	}
	leftDocs = tx.overlayDocs(leftMT.spec.Name, leftDocs, leftFilter)

	// Build initial joined documents from the left table with alias-prefixed fields
	joined := make([]segment.Document, len(leftDocs))
	for i, ld := range leftDocs {
		fields := make(map[string]string, len(ld.Fields)*2+4)
		for k, v := range ld.Fields {
			kl := strings.ToLower(k)
			fields[kl] = v
			fields[leftAlias+"."+kl] = v
		}
		if ld.Key != "" {
			fields["key"] = ld.Key
			fields[leftAlias+".key"] = ld.Key
		}
		if len(ld.Payload) > 0 {
			fields["payload"] = string(ld.Payload)
			fields[leftAlias+".payload"] = string(ld.Payload)
		}
		joined[i] = segment.Document{ID: ld.ID, Key: ld.Key, Fields: fields, Payload: ld.Payload}
	}

	stripPrefix := func(col, alias, tbl string) string {
		col = strings.ToLower(col)
		if p := alias + "."; strings.HasPrefix(col, p) {
			return strings.TrimPrefix(col, p)
		}
		if p := strings.ToLower(tbl) + "."; strings.HasPrefix(col, p) {
			return strings.TrimPrefix(col, p)
		}
		if idx := strings.IndexByte(col, '.'); idx >= 0 {
			return col[idx+1:]
		}
		return col
	}

	mergeNext := func(ld segment.Document, rd *segment.Document, rightAlias string) segment.Document {
		fields := make(map[string]string, len(ld.Fields)+16)
		for k, v := range ld.Fields {
			fields[k] = v
		}
		if rd != nil {
			for k, v := range rd.Fields {
				kl := strings.ToLower(k)
				if _, exists := fields[kl]; !exists {
					fields[kl] = v
				}
				fields[rightAlias+"."+kl] = v
			}
			if rd.Key != "" {
				fields[rightAlias+".key"] = rd.Key
			}
			if len(rd.Payload) > 0 {
				fields[rightAlias+".payload"] = string(rd.Payload)
			}
		}
		return segment.Document{ID: ld.ID, Key: ld.Key, Fields: fields, Payload: ld.Payload}
	}

	for jIdx, jc := range joins {
		rightMT := rightMTs[jIdx]
		rightAlias := jc.Alias
		if rightAlias == "" {
			rightAlias = strings.ToLower(jc.Table)
		}

		// Push down single-table ON predicates (and secondary index lookups) to the right table before building hash index.
		rightFilter := extractTableFilter(jc.On, rightAlias, jc.Table, false, nil)
		if jc.Type != "LEFT" {
			// for an inner join a WHERE condition on the right table can be applied before joining
			if w := extractTableFilter(s.Where, rightAlias, jc.Table, false, nil); w != nil {
				if rightFilter == nil {
					rightFilter = w
				} else {
					rightFilter = &BinaryExpr{Op: "AND", Left: rightFilter, Right: w}
				}
			}
		}
		lk, rk := joinKeys(jc, rightAlias)
		var rightDocs []segment.Document
		var probed bool
		if rightFilter == nil && rk != "" && len(joined) <= 50000 {
			// look up only the right rows whose join column matches a left row
			vals := map[string]struct{}{}
			for _, ld := range joined {
				if v := docFieldStr(ld, lk); v != "" {
					vals[v] = struct{}{}
				}
			}
			list := make([]string, 0, len(vals))
			for v := range vals {
				list = append(list, v)
			}
			docs, ok, perr := rightMT.lookupValuesCols(rk, list, jcols)
			if perr != nil {
				return nil, perr
			}
			if ok {
				rightDocs, probed = docs, true
			}
		}
		if probed {
		} else if rightFilter != nil {
			cands, cerr := fetchTableCandidatesCols(rightMT, rightFilter, jcols)
			if cerr != nil {
				return nil, cerr
			}
			rightDocs = make([]segment.Document, 0, len(cands))
			for _, rd := range cands {
				if evalExpr(rd, rightFilter) {
					rightDocs = append(rightDocs, rd)
				}
			}
		} else {
			rightDocs, err = rightMT.target.AllDocs()
			if err != nil {
				return nil, err
			}
		}
		rightDocs = tx.overlayDocs(rightMT.spec.Name, rightDocs, rightFilter)

		// Determine if we can hash-index on one of the equality columns belonging to rightAlias
		var rightKey, leftKey string
		if jc.LeftCol != "" && jc.RightCol != "" {
			if strings.HasPrefix(jc.RightCol, rightAlias+".") || strings.HasPrefix(jc.RightCol, strings.ToLower(jc.Table)+".") {
				rightKey = stripPrefix(jc.RightCol, rightAlias, jc.Table)
				leftKey = jc.LeftCol
			} else if strings.HasPrefix(jc.LeftCol, rightAlias+".") || strings.HasPrefix(jc.LeftCol, strings.ToLower(jc.Table)+".") {
				rightKey = stripPrefix(jc.LeftCol, rightAlias, jc.Table)
				leftKey = jc.RightCol
			} else {
				leftKey = jc.LeftCol
				rightKey = stripPrefix(jc.RightCol, rightAlias, jc.Table)
			}
		}

		var rightIdx map[string][]segment.Document
		if rightKey != "" {
			rightIdx = make(map[string][]segment.Document, len(rightDocs))
			for _, rd := range rightDocs {
				val := docFieldStr(rd, rightKey)
				if val != "" {
					rightIdx[val] = append(rightIdx[val], rd)
				}
			}
		}

		var nextJoined []segment.Document
		for _, ld := range joined {
			var candidates []segment.Document
			if rightIdx != nil {
				kVal := docFieldStr(ld, leftKey)
				candidates = rightIdx[kVal]
			} else {
				candidates = rightDocs
			}
			hitCount := 0
			for i := range candidates {
				md := mergeNext(ld, &candidates[i], rightAlias)
				if jc.On == nil || evalExpr(md, jc.On) {
					nextJoined = append(nextJoined, md)
					hitCount++
				}
			}
			if hitCount == 0 && jc.Type == "LEFT" {
				nextJoined = append(nextJoined, mergeNext(ld, nil, rightAlias))
			}
		}
		joined = nextJoined
	}

	var matched []segment.Document
	for _, md := range joined {
		if s.Where == nil || evalExpr(md, s.Where) {
			matched = append(matched, md)
		}
	}

	hasAgg := len(s.GroupBy) > 0
	for _, it := range s.Items {
		if it.Func != "" {
			hasAgg = true
			break
		}
	}
	if hasAgg {
		rows := aggregateDocs(matched, s)
		if s.Offset > 0 {
			if s.Offset >= len(rows) {
				rows = nil
			} else {
				rows = rows[s.Offset:]
			}
		}
		return &Result{Command: "SELECT", Count: len(rows), Rows: rows}, nil
	}

	if len(s.OrderBy) > 0 {
		sortDocs(matched, s.OrderBy)
	}
	if s.Offset > 0 {
		if s.Offset >= len(matched) {
			matched = nil
		} else {
			matched = matched[s.Offset:]
		}
	}
	if s.Limit >= 0 && len(matched) > s.Limit {
		matched = matched[:s.Limit]
	}

	rows := make([]map[string]any, 0, len(matched))
	for _, d := range matched {
		row := map[string]any{}
		if len(s.Items) == 1 && s.Items[0].Col == "*" && s.Items[0].Func == "" {
			for k, v := range d.Fields {
				row[k] = v
			}
		} else {
			for _, it := range s.Items {
				outKey := it.Alias
				if outKey == "" {
					outKey = it.Col
				}
				if it.Expr != nil {
					v, isNull := it.Expr.Eval(d)
					if isNull {
						row[outKey] = nil
					} else {
						row[outKey] = v
					}
					continue
				}
				if v, ok := docField(d, it.Col); ok {
					row[outKey] = v
				} else {
					row[outKey] = nil
				}
			}
		}
		rows = append(rows, row)
	}
	return &Result{
		Command: "SELECT",
		Count:   len(rows),
		Rows:    rows,
	}, nil
}

// joinKeys returns the left and right columns of the join's equality condition (right one without its alias).
func joinKeys(jc *JoinClause, rightAlias string) (leftKey, rightKey string) {
	if jc.LeftCol == "" || jc.RightCol == "" {
		return "", ""
	}
	strip := func(col string) string {
		col = strings.ToLower(col)
		if i := strings.IndexByte(col, '.'); i >= 0 {
			return col[i+1:]
		}
		return col
	}
	isRight := func(col string) bool {
		cl := strings.ToLower(col)
		return strings.HasPrefix(cl, rightAlias+".") || strings.HasPrefix(cl, strings.ToLower(jc.Table)+".")
	}
	if isRight(jc.RightCol) {
		return jc.LeftCol, strip(jc.RightCol)
	}
	if isRight(jc.LeftCol) {
		return jc.RightCol, strip(jc.LeftCol)
	}
	return jc.LeftCol, strip(jc.RightCol)
}

// driveLeftFromRight: when only the first (inner) joined table is filtered, find its rows first
// and fetch the left rows through the index on the left join column.
func (c *Catalog) driveLeftFromRight(s *SelectStmt, joins []*JoinClause, rightMTs []*managedTable, leftMT *managedTable, leftAlias string, jcols []string) ([]segment.Document, bool, error) {
	if len(joins) == 0 || joins[0].Type == "LEFT" {
		return nil, false, nil
	}
	jc, rmt := joins[0], rightMTs[0]
	rightAlias := jc.Alias
	if rightAlias == "" {
		rightAlias = strings.ToLower(jc.Table)
	}
	lk, rk := joinKeys(jc, rightAlias)
	if lk == "" || rk == "" {
		return nil, false, nil
	}
	lkl := strings.ToLower(lk)
	for _, p := range []string{leftAlias + ".", strings.ToLower(s.Table) + "."} {
		lkl = strings.TrimPrefix(lkl, p)
	}
	if strings.Contains(lkl, ".") {
		return nil, false, nil
	}
	leftMT.idxMu.RLock()
	_, indexed := leftMT.fieldIdx[lkl]
	leftMT.idxMu.RUnlock()
	if !indexed {
		return nil, false, nil
	}
	f := extractTableFilter(s.Where, rightAlias, jc.Table, false, nil)
	if on := extractTableFilter(jc.On, rightAlias, jc.Table, false, nil); on != nil {
		if f == nil {
			f = on
		} else {
			f = &BinaryExpr{Op: "AND", Left: f, Right: on}
		}
	}
	if f == nil {
		return nil, false, nil
	}
	rdocs, ok, err := rmt.indexedCandidatesCols(f, jcols)
	if err != nil || !ok {
		return nil, false, err
	}
	vals := map[string]struct{}{}
	for _, d := range rdocs {
		if evalExpr(d, f) {
			if v := docFieldStr(d, rk); v != "" {
				vals[v] = struct{}{}
			}
		}
	}
	list := make([]string, 0, len(vals))
	for v := range vals {
		list = append(list, v)
	}
	return leftMT.lookupValuesCols(lkl, list, jcols)
}

func docFieldStr(d segment.Document, col string) string {
	cl := strings.ToLower(col)
	switch cl {
	case "doc_id":
		return strconv.FormatUint(d.ID, 10)
	case "key", "payload":
		if v, ok := d.Fields[cl]; ok { // a declared column of that name
			return v
		}
		if cl == "key" {
			return d.Key
		}
		return string(d.Payload)
	}
	if v, ok := d.Fields[cl]; ok {
		return v
	}
	return ""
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
		SQL:        s.SQL,
		Name:       name,
		Mode:       s.Mode,
		Layout:     s.Layout,
		Sync:       s.Sync,
		Columns:    s.Columns,
		AutoIncCol: s.AutoIncCol,
		PrimaryKey: s.PrimaryKey,
		UniqueKeys: s.UniqueKeys,
		Type:       s.Options["type"],
		FullText:   s.Options["fulltext"],
		TimeCol:    s.Options["time"],
		Parse:      s.Options["parse"],
	}
	if an, err := c.resolveTableAnalyzers(s.Options["analyzers"]); err != nil {
		return nil, err
	} else {
		spec.Analyzers = an
	}
	if spec.Parse != "" {
		if _, ok := c.formats[spec.Parse]; !ok {
			if _, ok := builtinFormats[spec.Parse]; !ok {
				return nil, fmt.Errorf("unknown format %q (CREATE FORMAT first)", spec.Parse)
			}
		}
	}
	if err := applyTableType(&spec, s.Options); err != nil {
		return nil, err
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
			"type":   spec.Type,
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
	if by := c.usedByLocked(name); by != "" {
		return nil, fmt.Errorf("table %q is used by %s (drop it first)", name, by)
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
			"type":             mt.spec.Type,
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

func (c *Catalog) execBackup(s *BackupStmt) (*Result, error) {
	if err := c.Backup(s.DestDir); err != nil {
		return nil, err
	}
	return &Result{
		Command: "BACKUP",
		Rows:    []map[string]any{{"dest": s.DestDir}},
		Count:   1,
	}, nil
}

// Backup flushes all tables and atomically writes a crash-consistent snapshot
// of the entire catalog (catalog.json + all tables) to destDir.
func (c *Catalog) Backup(destDir string) error {
	if strings.TrimSpace(destDir) == "" {
		return fmt.Errorf("backup destination directory is required")
	}
	c.mu.RLock()
	defer c.mu.RUnlock()

	if err := os.MkdirAll(filepath.Dir(destDir), 0755); err != nil {
		return err
	}
	tmpDest := fmt.Sprintf("%s.tmp.%d", destDir, os.Getpid())
	_ = os.RemoveAll(tmpDest)
	if err := os.MkdirAll(filepath.Join(tmpDest, "tables"), 0755); err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.RemoveAll(tmpDest)
		}
	}()

	for name, mt := range c.tables {
		if err := mt.target.Flush(); err != nil {
			return fmt.Errorf("flush table %s: %w", name, err)
		}
		srcTbl := filepath.Join(c.dir, "tables", mt.spec.Name)
		dstTbl := filepath.Join(tmpDest, "tables", mt.spec.Name)
		if err := copyTableSnapshotDir(srcTbl, dstTbl); err != nil {
			return fmt.Errorf("copy table %s: %w", name, err)
		}
	}

	catBytes, err := os.ReadFile(filepath.Join(c.dir, "catalog.json"))
	if err == nil {
		if err := fsutil.WriteFileAtomic(filepath.Join(tmpDest, "catalog.json"), catBytes, 0644); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}

	_ = os.RemoveAll(destDir)
	if err := os.Rename(tmpDest, destDir); err != nil {
		return err
	}
	committed = true
	return nil
}

func copyTableSnapshotDir(srcDir, dstDir string) error {
	return filepath.WalkDir(srcDir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(srcDir, path)
		if err != nil {
			return err
		}
		base := d.Name()
		// Skip runtime locks, temp files, and active WALs (tables were already flushed)
		if base == "LOCK" || base == "CATALOG.LOCK" || strings.Contains(base, ".tmp") ||
			strings.HasPrefix(base, "wal-") || strings.HasPrefix(base, "append-") ||
			base == "wal.log" || base == "append.wal" {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		target := filepath.Join(dstDir, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0755)
		}
		return copyFileSynced(path, target)
	})
}

func copyFileSynced(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

// execDropColumn: ALTER TABLE t DROP COLUMN c, refused (as in SQLite) for key, unique, indexed
// and foreign-key columns. The values are cleared first, so adding the column again starts empty.
func (c *Catalog) execDropColumn(s *AlterTableStmt, tx *TxState) (*Result, error) {
	name := strings.ToLower(s.Table)
	c.mu.RLock()
	mt, ok := c.tables[name]
	c.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("table %q does not exist", name)
	}
	col := s.Drop
	at := -1
	for i, cd := range mt.spec.Columns {
		if strings.EqualFold(cd.Name, col) {
			at = i
			if cd.Ref != nil {
				return nil, fmt.Errorf("cannot drop column %q: it is a foreign key", col)
			}
		}
	}
	if at < 0 {
		return nil, fmt.Errorf("no such column: %q", col)
	}
	for _, k := range mt.spec.PrimaryKey {
		if strings.EqualFold(k, col) {
			return nil, fmt.Errorf("cannot drop PRIMARY KEY column %q", col)
		}
	}
	for _, uk := range mt.spec.UniqueKeys {
		for _, k := range uk {
			if strings.EqualFold(k, col) {
				return nil, fmt.Errorf("cannot drop UNIQUE column %q", col)
			}
		}
	}
	mt.idxMu.RLock()
	_, indexed := mt.fieldIdx[col]
	mt.idxMu.RUnlock()
	if indexed || strings.EqualFold(mt.spec.AutoIncCol, col) {
		return nil, fmt.Errorf("cannot drop column %q: it is indexed", col)
	}
	if _, err := c.execOnTableTx(name, &UpdateStmt{Table: name, Sets: map[string]string{col: "NULL"},
		SetNulls: map[string]bool{col: true}}, tx); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	prev, prevSQL := mt.spec.Columns, mt.spec.SQL
	mt.spec.Columns = append(append([]ColumnDef{}, prev[:at]...), prev[at+1:]...)
	mt.spec.SQL = "" // sqlite_master shows the definition rebuilt from the columns
	if err := c.persistLocked(); err != nil {
		mt.spec.Columns, mt.spec.SQL = prev, prevSQL
		return nil, err
	}
	mt.idxMu.Lock()
	delete(mt.colTypes, col)
	mt.idxMu.Unlock()
	return &Result{Command: "ALTER TABLE", Affected: 1}, nil
}

// addColumnSQL puts a column definition into CREATE TABLE text where SQLite does: after the
// last column, before table constraints (PRIMARY KEY (...), UNIQUE, FOREIGN KEY, CHECK).
func addColumnSQL(sql, col string) string {
	depth, insertAt, end := 0, -1, -1
	isConstraint := func(from int) bool {
		rest := strings.ToUpper(strings.TrimLeft(stripLeadingComments(sql[from:]), " \t\r\n"))
		for _, kw := range []string{"PRIMARY", "UNIQUE", "FOREIGN", "CHECK", "CONSTRAINT"} {
			if strings.HasPrefix(rest, kw) && (len(rest) == len(kw) || !isIdentByte(rest[len(kw)])) {
				return true
			}
		}
		return false
	}
	for i := 0; i < len(sql) && end < 0; i++ {
		switch ch := sql[i]; {
		case ch == '\'':
			for i++; i < len(sql) && !(sql[i] == '\'' && (i+1 >= len(sql) || sql[i+1] != '\'')); i++ {
				if sql[i] == '\'' {
					i++
				}
			}
		case ch == '-' && i+1 < len(sql) && sql[i+1] == '-':
			for i < len(sql) && sql[i] != '\n' {
				i++
			}
		case ch == '/' && i+1 < len(sql) && sql[i+1] == '*':
			if j := strings.Index(sql[i+2:], "*/"); j >= 0 {
				i += j + 3
			} else {
				i = len(sql)
			}
		case ch == '(':
			depth++
		case ch == ')':
			depth--
			if depth == 0 {
				end = i
			}
		case ch == ',' && depth == 1:
			if insertAt < 0 && isConstraint(i+1) {
				insertAt = i // before ", PRIMARY KEY (...)"
			}
		}
	}
	if end < 0 {
		return sql
	}
	if insertAt >= 0 {
		return sql[:insertAt] + ", " + col + sql[insertAt:]
	}
	head := strings.TrimRight(sql[:end], " \t\r\n")
	sep := ", "
	if nl := strings.LastIndex(head, "\n"); strings.Contains(head[nl+1:], "--") {
		sep = "\n, " // the last line ends in a comment: start the new column on its own line
	}
	return head + sep + col + sql[end:]
}

func stripLeadingComments(s string) string {
	for {
		t := strings.TrimLeft(s, " \t\r\n")
		switch {
		case strings.HasPrefix(t, "--"):
			if j := strings.IndexByte(t, '\n'); j >= 0 {
				s = t[j+1:]
				continue
			}
			return ""
		case strings.HasPrefix(t, "/*"):
			if j := strings.Index(t, "*/"); j >= 0 {
				s = t[j+2:]
				continue
			}
			return ""
		}
		return t
	}
}

func isIdentByte(b byte) bool {
	return b == '_' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
}

// missingColumn: err reports a column that s's table neither declares nor has as an engine
// field (key, payload, doc_id, a JSON path or expression, fields parsed from the payload).
func (c *Catalog) missingColumn(s *SelectStmt, err error) bool {
	msg := err.Error()
	if !strings.HasPrefix(msg, "no such column: ") || len(s.Joins) > 0 || s.Join != nil {
		return false
	}
	col := strings.ToLower(strings.TrimPrefix(msg, "no such column: "))
	if i := strings.LastIndexByte(col, '.'); i >= 0 {
		col = col[i+1:]
	}
	switch col {
	case "key", "payload", "doc_id", "":
		return false
	}
	if isVirtualCol(col) || strings.ContainsAny(col, "-> \"'") {
		return false
	}
	c.mu.RLock()
	mt, ok := c.tables[strings.ToLower(s.Table)]
	c.mu.RUnlock()
	return ok && plainColumns(mt)
}

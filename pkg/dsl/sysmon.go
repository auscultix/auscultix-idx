package dsl

// System tables: names starting with sys_ belong to the engine. Users read them with SQL;
// only the engine writes them (INSERT, UPDATE, DELETE, CREATE, ALTER, DROP and indexes on
// them are refused). The monitor (StartMonitor) fills them:
//
//	sys_tables          now: every table with its rows and size on disk (each minute)
//	sys_table_history   rows and size of every table, each hour (kept 365 days)
//	sys_metrics         CPU and memory each interval (kept 24 hours)
//	sys_metrics_1m      the same per minute: average and highest (kept 30 days)
//	sys_metrics_1h      per hour (kept 365 days)
//
// CPU: cpu_proc is this engine's share of the whole machine (all cores = 100), cpu_sys the
// machine's. Memory: mem_proc is the engine's resident memory, mem_sys_* the machine's.
// Times: t is milliseconds since 1970, at the local time as text.

import (
	"context"
	"fmt"
	"io/fs"
	"math"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"auscultix-idx/pkg/sysstat"
)

const sysPrefix = "sys_"

// IsSystemTable reports whether the name belongs to the engine.
func IsSystemTable(name string) bool { return strings.HasPrefix(strings.ToLower(name), sysPrefix) }

var sysSchema = []string{
	`CREATE TABLE IF NOT EXISTS sys_tables (name TEXT PRIMARY KEY, type TEXT, mode TEXT, layout TEXT,
		rows INTEGER, disk_bytes INTEGER, segments INTEGER, columns INTEGER, indexes INTEGER, system INTEGER, t INTEGER, at TEXT)`,
	`CREATE TABLE IF NOT EXISTS sys_table_history (id INTEGER PRIMARY KEY AUTOINCREMENT, t INTEGER, at TEXT,
		name TEXT, rows INTEGER, disk_bytes INTEGER)`,
	`CREATE INDEX IF NOT EXISTS ix_sys_table_history_t ON sys_table_history(t)`,
	`CREATE TABLE IF NOT EXISTS sys_metrics (id INTEGER PRIMARY KEY AUTOINCREMENT, t INTEGER, at TEXT,
		cpu_proc REAL, cpu_sys REAL, mem_proc INTEGER, mem_sys_used INTEGER, mem_sys_total INTEGER, mem_sys_pct REAL,
		heap INTEGER, goroutines INTEGER)`,
	`CREATE INDEX IF NOT EXISTS ix_sys_metrics_t ON sys_metrics(t)`,
}

func rollupSchema(name string) []string {
	return []string{
		`CREATE TABLE IF NOT EXISTS ` + name + ` (t INTEGER PRIMARY KEY, at TEXT, samples INTEGER,
			cpu_proc_avg REAL, cpu_proc_max REAL, cpu_sys_avg REAL, cpu_sys_max REAL,
			mem_proc_avg INTEGER, mem_proc_max INTEGER, mem_sys_pct_avg REAL, mem_sys_pct_max REAL,
			mem_sys_total INTEGER, heap_max INTEGER, data_rows INTEGER, data_bytes INTEGER)`,
	}
}

// MonitorOptions: zero values mean the defaults.
type MonitorOptions struct {
	Interval    time.Duration // sampling (10 s)
	TableEvery  time.Duration // sys_tables refresh (1 min)
	KeepRaw     time.Duration // sys_metrics (24 h)
	KeepMinutes time.Duration // sys_metrics_1m (30 days)
	KeepHours   time.Duration // sys_metrics_1h and sys_table_history (365 days)
	Now         func() time.Time
}

type rollup struct {
	table  string
	span   time.Duration
	start  time.Time
	n      int
	sum    [4]float64 // cpu_proc, cpu_sys, mem_proc, mem_sys_pct
	max    [4]float64
	heap   uint64
	memAll uint64
}

func (r *rollup) add(s sysstat.Sample) {
	v := [4]float64{s.ProcCPU, s.SysCPU, float64(s.ProcMem), s.SysMemPct}
	for i := range v {
		r.sum[i] += v[i]
		if r.n == 0 || v[i] > r.max[i] {
			r.max[i] = v[i]
		}
	}
	if s.Heap > r.heap {
		r.heap = s.Heap
	}
	r.memAll = s.SysMemAll
	r.n++
}

type monitor struct {
	opts   MonitorOptions
	stopCh chan struct{}
	done   chan struct{}
	mu     sync.Mutex
	err    string
	last   sysstat.Raw
	rolls  []*rollup
	rows   int64
	bytes  int64
	tables time.Time
	ntab   int // tables at the last refresh
	hourly time.Time
}

// systemTx is a transaction state that may write system tables.
func (c *Catalog) systemTx() *TxState {
	tx := c.NewTxState()
	tx.system = true
	return tx
}

func (c *Catalog) execSystem(sql string, params ...any) error {
	_, err := c.ExecAllCtxParamsTx(context.Background(), sql, params, c.systemTx())
	return err
}

// StartMonitor creates the system tables and samples into them until Close.
func (c *Catalog) StartMonitor(o MonitorOptions) error {
	if o.Interval <= 0 {
		o.Interval = 10 * time.Second
	}
	if o.TableEvery <= 0 {
		o.TableEvery = time.Minute
	}
	if o.KeepRaw <= 0 {
		o.KeepRaw = 24 * time.Hour
	}
	if o.KeepMinutes <= 0 {
		o.KeepMinutes = 30 * 24 * time.Hour
	}
	if o.KeepHours <= 0 {
		o.KeepHours = 365 * 24 * time.Hour
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	stmts := append(append(append([]string{}, sysSchema...), rollupSchema("sys_metrics_1m")...), rollupSchema("sys_metrics_1h")...)
	for _, s := range stmts {
		if err := c.execSystem(s); err != nil {
			return fmt.Errorf("system tables: %w", err)
		}
	}
	c.monMu.Lock()
	defer c.monMu.Unlock()
	if c.mon != nil {
		return nil
	}
	m := &monitor{opts: o, stopCh: make(chan struct{}), done: make(chan struct{}),
		rolls: []*rollup{{table: "sys_metrics_1m", span: time.Minute}, {table: "sys_metrics_1h", span: time.Hour}}}
	m.last = sysstat.Read()
	c.mon = m
	_ = c.refreshSysTables(m)
	_ = c.applyRetention(m)
	go c.monitorLoop(m)
	return nil
}

func (c *Catalog) stopMonitor() {
	c.monMu.Lock()
	m := c.mon
	c.mon = nil
	c.monMu.Unlock()
	if m != nil {
		close(m.stopCh)
		<-m.done
	}
}

// MonitorError is the last error of the monitor ("" when fine or not running).
func (c *Catalog) MonitorError() string {
	c.monMu.Lock()
	m := c.mon
	c.monMu.Unlock()
	if m == nil {
		return ""
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.err
}

func (c *Catalog) monitorLoop(m *monitor) {
	defer close(m.done)
	tk := time.NewTicker(m.opts.Interval)
	defer tk.Stop()
	for {
		select {
		case <-m.stopCh:
			return
		case <-tk.C:
			err := c.monitorTick(m)
			m.mu.Lock()
			m.err = ""
			if err != nil {
				m.err = err.Error()
			}
			m.mu.Unlock()
		}
	}
}

// MonitorTick takes one sample now (tests and tools; the monitor does this on its own).
func (c *Catalog) MonitorTick() error {
	c.monMu.Lock()
	m := c.mon
	c.monMu.Unlock()
	if m == nil {
		return fmt.Errorf("monitor is not running")
	}
	return c.monitorTick(m)
}

func (c *Catalog) monitorTick(m *monitor) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.opts.Now()
	raw := sysstat.Read()
	s := sysstat.Between(m.last, raw)
	m.last = raw
	t := now.UnixMilli()
	at := now.Format(time.RFC3339)
	var firstErr error
	keep := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	keep(c.execSystem(`INSERT INTO sys_metrics (t, at, cpu_proc, cpu_sys, mem_proc, mem_sys_used, mem_sys_total, mem_sys_pct, heap, goroutines)
		VALUES (?,?,?,?,?,?,?,?,?,?)`, t, at, round2(s.ProcCPU), round2(s.SysCPU), int64(s.ProcMem), int64(s.SysMemUsed),
		int64(s.SysMemAll), round2(s.SysMemPct), int64(s.Heap), s.Goroutines))
	c.mu.RLock()
	ntab := len(c.tables)
	c.mu.RUnlock()
	if now.Sub(m.tables) >= m.opts.TableEvery || ntab != m.ntab { // a table came or went: now
		keep(c.refreshSysTables(m))
	}
	for _, r := range m.rolls {
		start := now.Truncate(r.span)
		if r.n > 0 && !start.Equal(r.start) {
			keep(c.writeRollup(m, r))
		}
		if r.n == 0 {
			r.start = start
		}
		r.add(s)
	}
	if now.Sub(m.hourly) >= time.Hour {
		keep(c.snapshotTables(m, now))
		keep(c.applyRetention(m))
	}
	return firstErr
}

func round2(v float64) float64 { return math.Round(v*100) / 100 }

func (c *Catalog) writeRollup(m *monitor, r *rollup) error {
	n := float64(r.n)
	err := c.execSystem(`INSERT INTO `+r.table+` (t, at, samples, cpu_proc_avg, cpu_proc_max, cpu_sys_avg, cpu_sys_max,
		mem_proc_avg, mem_proc_max, mem_sys_pct_avg, mem_sys_pct_max, mem_sys_total, heap_max, data_rows, data_bytes)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(t) DO UPDATE SET samples=excluded.samples`,
		r.start.UnixMilli(), r.start.Format(time.RFC3339), r.n,
		round2(r.sum[0]/n), round2(r.max[0]), round2(r.sum[1]/n), round2(r.max[1]),
		int64(r.sum[2]/n), int64(r.max[2]), round2(r.sum[3]/n), round2(r.max[3]),
		int64(r.memAll), int64(r.heap), m.rows, m.bytes)
	*r = rollup{table: r.table, span: r.span}
	return err
}

type tableInfo struct {
	name, typ, mode, layout      string
	rows, bytes, segs, ncol, nix int64
}

func dirBytes(dir string) int64 {
	var n int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if fi, err := d.Info(); err == nil {
				n += fi.Size()
			}
		}
		return nil
	})
	return n
}

func (c *Catalog) tableInfos() []tableInfo {
	c.mu.RLock()
	mts := make([]*managedTable, 0, len(c.tables))
	for _, mt := range c.tables {
		mts = append(mts, mt)
	}
	c.mu.RUnlock()
	out := make([]tableInfo, 0, len(mts))
	for _, mt := range mts {
		st := mt.target.Stats()
		ti := tableInfo{name: mt.spec.Name, typ: mt.spec.Type, mode: mt.spec.Mode, layout: mt.spec.Layout,
			rows: int64(st.TotalDocs), segs: int64(st.SegmentCount), ncol: int64(len(mt.spec.Columns)),
			nix: int64(len(mt.spec.Indexes) + len(mt.spec.UniqueKeys))}
		if mt.dir != "" {
			ti.bytes = dirBytes(mt.dir)
		}
		out = append(out, ti)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

// refreshSysTables rewrites sys_tables in one transaction.
func (c *Catalog) refreshSysTables(m *monitor) error {
	now := m.opts.Now()
	infos := c.tableInfos()
	m.ntab = len(infos)
	var rows, bytes int64
	sql := `BEGIN; DELETE FROM sys_tables;`
	var params []any
	for _, ti := range infos {
		sys := 0
		if IsSystemTable(ti.name) {
			sys = 1
		} else {
			rows += ti.rows
			bytes += ti.bytes
		}
		sql += ` INSERT INTO sys_tables (name, type, mode, layout, rows, disk_bytes, segments, columns, indexes, system, t, at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?);`
		params = append(params, ti.name, ti.typ, ti.mode, ti.layout, ti.rows, ti.bytes, ti.segs, ti.ncol, ti.nix, sys, now.UnixMilli(), now.Format(time.RFC3339))
	}
	sql += ` COMMIT`
	m.tables = now
	m.rows, m.bytes = rows, bytes
	_, err := c.ExecAllCtxParamsTx(context.Background(), sql, params, c.systemTx())
	return err
}

func (c *Catalog) snapshotTables(m *monitor, now time.Time) error {
	m.hourly = now
	for _, ti := range c.tableInfos() {
		if err := c.execSystem(`INSERT INTO sys_table_history (t, at, name, rows, disk_bytes) VALUES (?,?,?,?,?)`,
			now.UnixMilli(), now.Format(time.RFC3339), ti.name, ti.rows, ti.bytes); err != nil {
			return err
		}
	}
	return nil
}

func (c *Catalog) applyRetention(m *monitor) error {
	now := m.opts.Now()
	for _, k := range []struct {
		table string
		keep  time.Duration
	}{{"sys_metrics", m.opts.KeepRaw}, {"sys_metrics_1m", m.opts.KeepMinutes}, {"sys_metrics_1h", m.opts.KeepHours}, {"sys_table_history", m.opts.KeepHours}} {
		if err := c.execSystem(`DELETE FROM `+k.table+` WHERE t < ?`, now.Add(-k.keep).UnixMilli()); err != nil {
			return err
		}
	}
	return nil
}

// refuseSystemWrite stops statements of users that would change a system table.
func refuseSystemWrite(st any, tx *TxState) error {
	if tx != nil && tx.system {
		return nil
	}
	var table, what string
	switch s := st.(type) {
	case *InsertStmt:
		table, what = s.Table, "INSERT INTO"
	case *UpdateStmt:
		table, what = s.Table, "UPDATE"
	case *DeleteStmt:
		table, what = s.Table, "DELETE FROM"
	case *CreateTableStmt:
		table, what = s.Table, "CREATE TABLE"
	case *CreateIndexStmt:
		table, what = s.Table, "CREATE INDEX ON"
	case *AlterTableStmt:
		table, what = s.Table, "ALTER TABLE"
	case *DropTableStmt:
		table, what = s.Table, "DROP TABLE"
	case *GenInsertStmt:
		table, what = s.Table, "INSERT INTO"
	case *GenUpdateStmt:
		table, what = s.Table, "UPDATE"
	case *GenDeleteStmt:
		table, what = s.Table, "DELETE FROM"
	}
	if table != "" && IsSystemTable(table) {
		return fmt.Errorf("%s %s: tables named sys_... belong to the engine and are read-only", what, strings.ToLower(table))
	}
	return nil
}

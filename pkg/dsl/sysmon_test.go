package dsl

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestSystemTables(t *testing.T) {
	dir := t.TempDir()
	cat, err := OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	ex := func(sql string, args ...any) *Result {
		t.Helper()
		r, err := cat.ExecParams(sql, args...)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return r
	}
	one := func(sql string, args ...any) string {
		t.Helper()
		r := ex(sql, args...)
		if len(r.Rows) != 1 {
			t.Fatalf("%s: %d rows", sql, len(r.Rows))
		}
		for _, v := range r.Rows[0] {
			return fmt.Sprint(v)
		}
		return ""
	}
	ex(`CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, msg TEXT)`)
	for i := 0; i < 50; i++ {
		ex(`INSERT INTO events (msg) VALUES (?)`, strings.Repeat("x", 200))
	}
	clock := time.Date(2026, 12, 12, 10, 0, 5, 0, time.Local)
	opts := MonitorOptions{Interval: time.Hour, Now: func() time.Time { return clock }}
	if err := cat.StartMonitor(opts); err != nil {
		t.Fatal(err)
	}
	if got := one(`SELECT rows FROM sys_tables WHERE name = 'events'`); got != "50" {
		t.Fatalf("sys_tables rows %s", got)
	}
	if one(`SELECT system FROM sys_tables WHERE name = 'sys_metrics'`) != "1" || one(`SELECT system FROM sys_tables WHERE name = 'events'`) != "0" {
		t.Fatal("system flag")
	}
	if b := one(`SELECT disk_bytes FROM sys_tables WHERE name = 'events'`); b == "0" {
		t.Fatal("no size on disk")
	}
	// 3 minutes of 10-second samples
	for i := 0; i < 18; i++ {
		clock = clock.Add(10 * time.Second)
		if err := cat.MonitorTick(); err != nil {
			t.Fatal(err)
		}
	}
	ex(`CREATE TABLE later (a TEXT)`) // shows up at the next sample, not a minute later
	clock = clock.Add(time.Second)
	if err := cat.MonitorTick(); err != nil {
		t.Fatal(err)
	}
	if n := one(`SELECT COUNT(*) AS n FROM sys_tables WHERE name = 'later'`); n != "1" {
		t.Fatalf("new table not listed: %s", n)
	}
	if n := one(`SELECT COUNT(*) AS n FROM sys_metrics`); n != "19" {
		t.Fatalf("samples %s", n)
	}
	r := ex(`SELECT cpu_proc, cpu_sys, mem_proc, mem_sys_total, mem_sys_pct FROM sys_metrics`)
	for _, row := range r.Rows {
		if fmt.Sprint(row["mem_proc"]) == "0" || fmt.Sprint(row["mem_sys_total"]) == "0" {
			t.Fatalf("memory not read: %v", row)
		}
	}
	// minutes 10:00 (5 samples: :15..:55), 10:01 (6), 10:02 (6) are complete; 10:03 is open
	r = ex(`SELECT at, samples, cpu_sys_max, mem_proc_max, data_rows FROM sys_metrics_1m ORDER BY t`)
	var got []string
	for _, row := range r.Rows {
		got = append(got, fmt.Sprint(fmt.Sprint(row["at"])[11:16], "/", row["samples"]))
		if fmt.Sprint(row["data_rows"]) != "50" {
			t.Fatalf("data rows in rollup: %v", row)
		}
	}
	if strings.Join(got, " ") != "10:00/5 10:01/6 10:02/6" {
		t.Fatalf("minute rollups %v", got)
	}
	// users cannot change system tables
	for _, bad := range []string{
		`INSERT INTO sys_metrics (t) VALUES (1)`,
		`UPDATE sys_tables SET rows = 0`,
		`DELETE FROM sys_metrics`,
		`DROP TABLE sys_metrics`,
		`CREATE TABLE sys_mine (a TEXT)`,
		`CREATE INDEX ix ON sys_metrics(at)`,
		`ALTER TABLE sys_metrics ADD COLUMN x TEXT`,
	} {
		if _, err := cat.Exec(bad); err == nil || !strings.Contains(err.Error(), "read-only") {
			t.Errorf("%s: %v", bad, err)
		}
	}
	// a day later: the hour rollup is written, the raw samples are dropped by retention
	clock = clock.Add(25 * time.Hour)
	if err := cat.MonitorTick(); err != nil {
		t.Fatal(err)
	}
	if n := one(`SELECT COUNT(*) AS n FROM sys_metrics`); n != "1" {
		t.Fatalf("raw samples after a day: %s", n)
	}
	if n := one(`SELECT samples FROM sys_metrics_1h`); n != "19" {
		t.Fatalf("hour rollup samples %s", n)
	}
	if n := one(`SELECT COUNT(*) AS n FROM sys_table_history WHERE name = 'events'`); n != "2" { // the first sample and a day later
		t.Fatalf("table history %s", n)
	}
	// survives a reopen; the monitor starts again over the same tables
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}
	if cat, err = OpenCatalog(dir); err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	if err := cat.StartMonitor(opts); err != nil {
		t.Fatal(err)
	}
	if n := one(`SELECT COUNT(*) AS n FROM sys_metrics_1m`); n != "4" { // 10:00-10:03 (10:03 closed by the sample a day later)
		t.Fatalf("minute rollups after reopen %s", n)
	}
}

func TestMonitorRunsOnItsOwn(t *testing.T) {
	cat, err := OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.StartMonitor(MonitorOptions{Interval: 20 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	r, err := cat.Exec(`SELECT COUNT(*) AS n FROM sys_metrics`)
	if err != nil || fmt.Sprint(r.Rows[0]["n"]) == "0" {
		t.Fatalf("no samples: %v %v", r, err)
	}
	if e := cat.MonitorError(); e != "" {
		t.Fatal(e)
	}
	if err := cat.Close(); err != nil { // stops the sampler first
		t.Fatal(err)
	}
}

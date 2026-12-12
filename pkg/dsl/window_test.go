package dsl

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func waitAlerts(t *testing.T, cat *Catalog, name string, upTo uint64) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		for _, st := range cat.MatcherStatuses() {
			if st.Name == name && st.Checkpoint >= upTo {
				return
			}
			if st.Name == name && st.State == "error" {
				t.Fatalf("matcher error: %s", st.LastError)
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("matcher %s did not reach row %d: %+v", name, upTo, cat.MatcherStatuses())
}

func TestWindowAndSequenceRules(t *testing.T) {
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
	ex(`CREATE TABLE ev (ts TEXT, src TEXT, dst_port INTEGER, usr TEXT, msg TEXT) WITH (type='log')`)
	ex(`CREATE TABLE rules (id TEXT PRIMARY KEY, name TEXT, target TEXT, contains TEXT, cond TEXT,
		window TEXT, group_by TEXT, count INTEGER, distinct TEXT, after TEXT, alert INTEGER) WITH (type='record')`)
	ex(`CREATE TABLE alerts (rule_id TEXT) WITH (type='log')`)
	for _, r := range [][]any{
		// id, name, target, contains, cond, window, group_by, count, distinct, after, alert
		{"fail", "login failed", "msg", "login failed", "", "", "", nil, "", "", 0},
		{"ok", "login ok", "msg", "login ok", "", "", "", nil, "", "", 0},
		{"cfg", "config changed", "msg", "config changed", "", "", "", nil, "", "", 1},
		{"brute", "brute force", "msg", "login failed", "", "60s", "src", 5, "", "", nil},
		{"scan", "port scan", "", "", "dst_port > 0", "10s", "src", 20, "dst_port", "", nil},
		{"takeover", "fail, ok, then config", "msg", "config changed", "", "5m", "usr", nil, "", "fail,ok", nil},
	} {
		ex(`INSERT INTO rules (id, name, target, contains, cond, window, group_by, count, distinct, after, alert) VALUES (?,?,?,?,?,?,?,?,?,?,?)`, r...)
	}
	ex(`CREATE MATCHER m FROM ev RULES rules INTO alerts WITH (time='ts', keep='src,usr')`)
	base := time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC)
	var id uint64
	add := func(sec int, src string, port int, usr, msg string) {
		t.Helper()
		ex(`INSERT INTO ev (ts, src, dst_port, usr, msg) VALUES (?,?,?,?,?)`, base.Add(time.Duration(sec)*time.Second).Format(time.RFC3339), src, port, usr, msg)
		id++
	}
	// brute force from 10.0.0.1: 5 failures within 60 s (a 6th outside), 10.0.0.2 only 3
	for i := 0; i < 4; i++ {
		add(i*10, "10.0.0.1", 0, "kim", "login failed")
		add(i*10+1, "10.0.0.2", 0, "lee", "login failed")
	}
	waitAlerts(t, cat, "m", id)
	// restart in the middle of the window: the four failures must be remembered
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}
	if cat, err = OpenCatalog(dir); err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	add(45, "10.0.0.1", 0, "kim", "login failed") // 5th within 60 s: brute
	add(200, "10.0.0.2", 0, "lee", "login failed")
	// takeover by kim: (failures above) ok, then config change within 5 minutes
	add(60, "10.0.0.1", 0, "kim", "login ok")
	add(90, "10.0.0.1", 0, "kim", "config changed")
	// lee: config change without a successful login
	add(95, "10.0.0.2", 0, "lee", "config changed")
	// port scan: 25 ports in 5 s from 10.0.0.9; 30 ports over 300 s from 10.0.0.8 (slow)
	for p := 0; p < 25; p++ {
		add(300+p/5, "10.0.0.9", 1000+p, "", "")
	}
	for p := 0; p < 30; p++ {
		add(300+p*10, "10.0.0.8", 2000+p, "", "")
	}
	waitAlerts(t, cat, "m", id)
	r := ex(`SELECT rule_id, src, usr, grp, count, first_time, last_time FROM alerts ORDER BY rule_id, src_id`)
	var got []string
	for _, row := range r.Rows {
		got = append(got, fmt.Sprint(row["rule_id"], " ", row["grp"], " ", row["count"]))
	}
	want := []string{
		"brute 10.0.0.1 5",
		"cfg <nil> <nil>", "cfg <nil> <nil>", // single-record rule, alert=1
		"scan 10.0.0.9 20",
		"takeover kim 3",
	}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("alerts:\n got %v\nwant %v", got, want)
	}
	for _, row := range r.Rows {
		if row["rule_id"] == "brute" && (row["first_time"] != "2026-12-12T09:00:00Z" || row["last_time"] != "2026-12-12T09:00:45Z") {
			t.Fatalf("brute times %v .. %v", row["first_time"], row["last_time"])
		}
	}
	var st MatcherStatus
	for _, s := range cat.MatcherStatuses() {
		st = s
	}
	if st.Temporal != 3 || st.BadRules != 0 {
		t.Fatalf("status %+v", st)
	}
	// rule errors are reported, not silently ignored
	ex(`INSERT INTO rules (id, contains, window, count) VALUES ('bad1', 'x', 'soon', 3)`)
	ex(`INSERT INTO rules (id, contains, count) VALUES ('bad2', 'x', 3)`)
	ex(`INSERT INTO rules (id, contains, window, after) VALUES ('bad3', 'x', '1m', 'nosuchrule')`)
	add(1000, "x", 0, "", "")
	waitAlerts(t, cat, "m", id)
	for _, s := range cat.MatcherStatuses() {
		st = s
	}
	if st.BadRules != 3 || st.RuleError == "" {
		t.Fatalf("bad rules not reported: %+v", st)
	}
}

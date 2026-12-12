package dsl

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

func alertsOf(t *testing.T, cat *Catalog, table string) []string {
	t.Helper()
	r, err := cat.Exec(`SELECT rule_id, src_id FROM ` + table)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, row := range r.Rows {
		out = append(out, fmt.Sprint(row["rule_id"], "@", row["src_id"]))
	}
	sort.Strings(out)
	return out
}

func TestMatcherRulesAsData(t *testing.T) {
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
	ex(`CREATE FORMAT fw WITH (kind='kv')`)
	ex(`CREATE TABLE ev (dev TEXT, len INTEGER) WITH (type='raw')`)
	ex(`CREATE TABLE sigs (id TEXT PRIMARY KEY, name TEXT, severity TEXT, target TEXT, contains TEXT, hex TEXT, regex TEXT, nocase INTEGER, cond TEXT, enabled INTEGER) WITH (type='record')`)
	ex(`CREATE TABLE alerts (rule_id TEXT) WITH (type='log')`)
	rules := [][]any{
		{"R1", "passwd read", "high", "", "/etc/passwd", "", "", 0, "", 1},
		{"R2", "sqli", "high", "", "", "", `union\s+select`, 1, "", 1},
		{"R3", "magic", "mid", "", "", "de ad be ef", "", 0, "", 1},
		{"R4", "big from pump", "low", "", "", "", "", 0, "dev = 'pump' AND len > 1000", 1},
		{"R5", "both words", "mid", "", `["alpha","omega"]`, "", "", 0, "", 1},
		{"R6", "kv field", "high", "parse(payload,'fw')->>'$.act'", "DROP", "", "", 0, "", 1},
		{"R7", "off", "low", "", "/etc/passwd", "", "", 0, "", 0},
		{"R8", "broken", "low", "", "", "", `(?<=a)b`, 0, "", 1},
	}
	for _, r := range rules {
		ex(`INSERT INTO sigs (id, name, severity, target, contains, hex, regex, nocase, cond, enabled) VALUES (?,?,?,?,?,?,?,?,?,?)`, r...)
	}
	ex(`INSERT INTO ev (dev, len, payload) VALUES ('cam', 10, 'GET /etc/passwd')`) // 1: R1
	ex(`CREATE MATCHER m FROM ev RULES sigs INTO alerts WITH (keep='dev', batch='2')`)
	ex(`INSERT INTO ev (dev, len, payload) VALUES ('cam', 10, 'id=1 UNION  SeLeCt pw')`)                 // 2: R2
	ex(`INSERT INTO ev (dev, len, payload) VALUES ('pump', 2000, ?)`, []byte{1, 0xde, 0xad, 0xbe, 0xef}) // 3: R3 R4
	ex(`INSERT INTO ev (dev, len, payload) VALUES ('pump', 5, 'omega then alpha')`)                      // 4: R5
	ex(`INSERT INTO ev (dev, len, payload) VALUES ('fw', 5, 'act=DROP src=10.0.0.9')`)                   // 5: R6
	ex(`INSERT INTO ev (dev, len, payload) VALUES ('fw', 5, 'alpha only, act=ACCEPT')`)                  // 6: none
	want := []string{"R1@1", "R2@2", "R3@3", "R4@3", "R5@4", "R6@5"}
	waitFor(t, "alerts", func() bool { return len(alertsOf(t, cat, "alerts")) >= len(want) })
	time.Sleep(50 * time.Millisecond)
	if got := alertsOf(t, cat, "alerts"); strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("alerts %v, want %v", got, want)
	}
	r := ex(`SELECT name, severity, dev, end FROM alerts WHERE rule_id = 'R3'`)
	if r.Rows[0]["name"] != "magic" || r.Rows[0]["severity"] != "mid" || r.Rows[0]["dev"] != "pump" || fmt.Sprint(r.Rows[0]["end"]) != "5" {
		t.Fatalf("alert row %v", r.Rows[0])
	}
	st := ex(`SHOW MATCHERS`).Rows[0]
	if fmt.Sprint(st["rules"]) != "6" || fmt.Sprint(st["bad_rules"]) != "1" || fmt.Sprint(st["checked"]) != "6" || fmt.Sprint(st["lag"]) != "0" || !strings.Contains(fmt.Sprint(st["rule_error"]), "R8") {
		t.Fatalf("status %v", st)
	}

	// rule changes apply to the next rows
	ex(`UPDATE sigs SET enabled = 1 WHERE id = 'R7'`)
	ex(`DELETE FROM sigs WHERE id = 'R1'`)
	ex(`INSERT INTO sigs (id, name, severity, contains) VALUES ('R9', 'new', 'low', 'zzz')`)
	time.Sleep(50 * time.Millisecond)
	ex(`INSERT INTO ev (dev, len, payload) VALUES ('cam', 1, 'cat /etc/passwd zzz')`) // 7: R7 R9
	waitFor(t, "alerts after rule change", func() bool { return len(alertsOf(t, cat, "alerts")) >= 8 })
	time.Sleep(50 * time.Millisecond)
	got := alertsOf(t, cat, "alerts")
	if strings.Join(got[6:], " ") != "R7@7 R9@7" || len(got) != 8 {
		t.Fatalf("after rule change %v", got)
	}
	if _, err := cat.Exec(`DROP TABLE sigs`); err == nil {
		t.Fatal("dropped the rules table of a running matcher")
	}

	// reopen: nothing is matched twice; a crash after writing alerts but before the checkpoint
	// (simulated by removing it) repeats nothing either
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "matchers", "m.ckpt")); err != nil {
		t.Fatal(err)
	}
	if cat, err = OpenCatalog(dir); err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	ex(`INSERT INTO ev (dev, len, payload) VALUES ('cam', 1, '/etc/passwd again')`) // 8: R7
	waitFor(t, "alert after reopen", func() bool { return len(alertsOf(t, cat, "alerts")) >= 9 })
	time.Sleep(100 * time.Millisecond)
	if got := alertsOf(t, cat, "alerts"); strings.Join(got, " ") != "R1@1 R2@2 R3@3 R4@3 R5@4 R6@5 R7@7 R7@8 R9@7" {
		t.Fatalf("after reopen %v", got)
	}
	ex(`DROP MATCHER m`)
	ex(`DROP TABLE sigs`)
}

func TestMatcherStartNowAndErrors(t *testing.T) {
	cat, ex := openCat(t)
	ex(`CREATE TABLE s (a TEXT) WITH (type='raw')`)
	ex(`CREATE TABLE r (id TEXT, contains TEXT)`)
	ex(`CREATE TABLE out (a TEXT) WITH (type='log')`)
	ex(`CREATE TABLE mut (a TEXT)`)
	ex(`INSERT INTO r (id, contains) VALUES ('x', 'needle')`)
	ex(`INSERT INTO s (a, payload) VALUES ('old', 'old needle')`)
	for _, bad := range []string{
		`CREATE MATCHER m FROM mut RULES r INTO out`,
		`CREATE MATCHER m FROM s RULES r INTO s`,
		`CREATE MATCHER m FROM s RULES nope INTO out`,
		`CREATE MATCHER m FROM s RULES r INTO out WITH (start='later')`,
		`CREATE MATCHER m FROM s RULES r INTO out WITH (color='red')`,
	} {
		if _, err := cat.Exec(bad); err == nil {
			t.Fatalf("accepted: %s", bad)
		}
	}
	ex(`CREATE MATCHER m FROM s RULES r INTO out WITH (start='now', keep='a')`)
	ex(`INSERT INTO s (a, payload) VALUES ('new', 'new needle')`)
	waitFor(t, "one alert", func() bool { return count(t, cat, `SELECT COUNT(*) AS c FROM out`) == 1 })
	time.Sleep(50 * time.Millisecond)
	r := ex(`SELECT a FROM out`)
	if len(r.Rows) != 1 || r.Rows[0]["a"] != "new" {
		t.Fatalf("start=now matched %v", r.Rows)
	}
}

// IDX_MATCHERBENCH=<rows> go test ./pkg/dsl -run TestMatcherBench -v  (10,000 rules)
func TestMatcherBench(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("IDX_MATCHERBENCH"))
	if n <= 0 {
		t.Skip("set IDX_MATCHERBENCH=<rows>")
	}
	cat, ex := openCat(t)
	ex(`CREATE TABLE s (dev TEXT) WITH (type='raw')`)
	ex(`CREATE TABLE r (id TEXT, contains TEXT, regex TEXT)`)
	ex(`CREATE TABLE out (dev TEXT) WITH (type='log')`)
	word := func(i int) string { return fmt.Sprintf("sig%05dx", i) }
	for i := 0; i < 10000; i += 500 {
		var sb strings.Builder
		sb.WriteString(`INSERT INTO r (id, contains, regex) VALUES `)
		var args []any
		for j := i; j < i+500; j++ {
			if j > i {
				sb.WriteString(",")
			}
			sb.WriteString("(?,?,?)")
			if j%20 == 0 {
				args = append(args, fmt.Sprint(j), "", word(j)+`[0-9]+`)
			} else {
				args = append(args, fmt.Sprint(j), word(j), "")
			}
		}
		ex(sb.String(), args...)
	}
	ex(`CREATE MATCHER m FROM s RULES r INTO out WITH (keep='dev')`)
	start := time.Now()
	for i := 0; i < n; i += 500 {
		var sb strings.Builder
		sb.WriteString(`INSERT INTO s (dev, payload) VALUES `)
		var args []any
		for j := i; j < i+500 && j < n; j++ {
			if j > i {
				sb.WriteString(",")
			}
			sb.WriteString("(?,?)")
			p := []byte(strings.Repeat("payload-data ", 15))
			if j%100 == 0 {
				copy(p[40:], word(j%10000+1)+"7")
			}
			args = append(args, "d", p)
		}
		ex(sb.String(), args...)
	}
	for cat.MatcherStatuses()[0].Checkpoint < uint64(n) {
		time.Sleep(10 * time.Millisecond)
	}
	el := time.Since(start)
	st := cat.MatcherStatuses()[0]
	fmt.Printf("MATCHERBENCH %d rows x 195 B against %d rules: %.1fs (%.0f rows/s, write and match), %d alerts\n", n, st.Rules, el.Seconds(), float64(n)/el.Seconds(), st.Alerts)
}

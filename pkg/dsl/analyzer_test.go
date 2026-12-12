package dsl

import (
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestAnalyzerColumns(t *testing.T) {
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
	ex(`CREATE ANALYZER kr WITH (tokenizer='ngram', min='2', max='2', filters='lower')`)
	ex(`CREATE ANALYZER words WITH (tokenizer='pattern', pattern='[\s,;=]+', filters='lower')`)
	ex(`CREATE TABLE ev (msg TEXT, tag TEXT, n INTEGER) WITH (type='log', analyzers='payload=bytes3, msg=kr, tag=words')`)
	rng := rand.New(rand.NewSource(9))
	type row struct {
		msg, tag string
		p        []byte
	}
	var rows []row
	msgs := []string{"펌프 압력 경보 발생", "밸브 정상", "통신 오류 재시도", "Pump OVERHEAT alarm", "login failed for admin"}
	for i := 0; i < 400; i++ {
		p := make([]byte, 40)
		rng.Read(p)
		if i%10 == 0 {
			copy(p[7:], []byte{0xde, 0xad, 0xbe, 0xef})
		}
		if i%7 == 0 {
			copy(p[20:], "GET /Admin")
		}
		r := row{msgs[i%len(msgs)], fmt.Sprintf("src=10.0.%d.1;act=%s", i%5, []string{"drop", "pass"}[i%2]), p}
		rows = append(rows, r)
		ex(`INSERT INTO ev (msg, tag, n, payload) VALUES (?, ?, ?, ?)`, r.msg, r.tag, i, r.p)
	}
	count := func(where string, args ...any) int {
		t.Helper()
		r := ex(`SELECT COUNT(*) AS c FROM ev WHERE `+where, args...)
		n, _ := strconv.Atoi(fmt.Sprint(r.Rows[0]["c"]))
		return n
	}
	want := func(f func(r row) bool) int {
		n := 0
		for _, r := range rows {
			if f(r) {
				n++
			}
		}
		return n
	}
	check := func(label string, got, exp int) {
		t.Helper()
		if got != exp {
			t.Fatalf("%s: got %d want %d", label, got, exp)
		}
	}
	for round := 0; round < 2; round++ {
		check("korean substring", count(`msg CONTAINS '압력 경'`), want(func(r row) bool { return strings.Contains(r.msg, "압력 경") }))
		check("korean substring 2", count(`msg CONTAINS '오류'`), want(func(r row) bool { return strings.Contains(r.msg, "오류") }))
		check("case-insensitive", count(`msg CONTAINS 'overheat'`), want(func(r row) bool { return strings.Contains(strings.ToLower(r.msg), "overheat") }))
		check("bytes", count(`payload CONTAINS ?`, []byte{0xad, 0xbe, 0xef}), want(func(r row) bool { return strings.Contains(string(r.p), "\xad\xbe\xef") }))
		check("bytes text", count(`payload CONTAINS 'get /admin'`), want(func(r row) bool {
			return strings.Contains(strings.ToLower(string(r.p)), "get /admin")
		}))
		check("equal through words", count(`tag = 'src=10.0.3.1;act=pass'`), want(func(r row) bool { return r.tag == "src=10.0.3.1;act=pass" }))
		check("short needle scans", count(`msg CONTAINS '펌'`), want(func(r row) bool { return strings.Contains(r.msg, "펌") }))
		check("and", count(`msg CONTAINS '경보' AND n < 100`), want(func(r row) bool { return strings.Contains(r.msg, "경보") })/4)
		if round == 0 {
			ex(`SEAL ev`) // the second round reads the terms from sealed part files
		}
	}
	// the definitions are copied into the table: dropping one leaves the table as it was
	ex(`DROP ANALYZER kr`)
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}
	if cat, err = OpenCatalog(dir); err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	check("after reopen", count(`msg CONTAINS '압력'`), want(func(r row) bool { return strings.Contains(r.msg, "압력") }))
	if _, err := cat.Exec(`CREATE TABLE x (a TEXT) WITH (analyzers='a=kr')`); err == nil {
		t.Fatal("dropped analyzer still usable")
	}
	r := ex(`SELECT analyze('Pump-01 경보', 'word') AS t FROM ev LIMIT 1`)
	if r.Rows[0]["t"] != `["pump","01","경보"]` {
		t.Fatalf("analyze %v", r.Rows[0])
	}
	if s := fmt.Sprint(ex(`SHOW ANALYZERS`).Rows); !strings.Contains(s, "words") || !strings.Contains(s, "bytes3") || strings.Contains(s, "name:kr ") {
		t.Fatalf("show analyzers %s", s)
	}
	for _, bad := range []string{
		`CREATE ANALYZER trigram WITH (tokenizer='word')`,
		`CREATE ANALYZER b WITH (tokenizer='ngram', min='9', max='3')`,
		`CREATE TABLE y (a TEXT) WITH (analyzers='a')`,
	} {
		if _, err := cat.Exec(bad); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
}

// IDX_ANALYZERBENCH=<rows>: substring search with and without a 3-byte index.
func TestAnalyzerBench(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("IDX_ANALYZERBENCH"))
	if n <= 0 {
		t.Skip("set IDX_ANALYZERBENCH=<rows>")
	}
	cat, ex := openCat(t)
	ex(`CREATE TABLE plain (dev TEXT) WITH (type='log')`)
	ex(`CREATE TABLE tri (dev TEXT) WITH (type='log', analyzers='payload=bytes3')`)
	ex(`CREATE TABLE plaintxt (dev TEXT) WITH (type='log')`)
	ex(`CREATE TABLE tritxt (dev TEXT) WITH (type='log', analyzers='payload=trigram')`)
	words := strings.Fields("info warn error user login logout session timeout pump valve pressure sensor read write port open close retry ok failed denied 경보 정상 압력 밸브")
	rng := rand.New(rand.NewSource(1))
	for _, tbl := range []string{"plain", "tri", "plaintxt", "tritxt"} {
		rng.Seed(1)
		start := time.Now()
		for i := 0; i < n; i += 500 {
			var sb strings.Builder
			sb.WriteString(`INSERT INTO ` + tbl + ` (dev, payload) VALUES `)
			var args []any
			for j := i; j < i+500 && j < n; j++ {
				if j > i {
					sb.WriteString(",")
				}
				sb.WriteString("(?,?)")
				p := make([]byte, 200)
				if strings.HasSuffix(tbl, "txt") { // log-like text
					var lb strings.Builder
					fmt.Fprintf(&lb, "2026-12-12T10:%02d:%02d host%d ", j/60%60, j%60, j%50)
					for lb.Len() < 200 {
						lb.WriteString(words[rng.Intn(len(words))])
						fmt.Fprintf(&lb, "=%d ", rng.Intn(1000))
					}
					p = []byte(lb.String()[:200])
				} else {
					rng.Read(p)
				}
				if j%1000 == 0 {
					copy(p[100:], "needle-xyz")
				}
				args = append(args, "d", p)
			}
			ex(sb.String(), args...)
		}
		ins := time.Since(start)
		ex(`SEAL ` + tbl)
		q := `SELECT COUNT(*) AS c FROM ` + tbl + ` WHERE payload CONTAINS 'needle-xyz'`
		ex(q)
		start = time.Now()
		r := ex(q)
		fmt.Printf("ANALYZERBENCH %-8s insert %6.0f rows/s, disk %5.1f MB, CONTAINS %8.2f ms, found %v\n", tbl,
			float64(n)/ins.Seconds(), float64(dirSize(cat.dir+"/tables/"+tbl))/1e6, float64(time.Since(start).Microseconds())/1000, r.Rows[0]["c"])
	}
}

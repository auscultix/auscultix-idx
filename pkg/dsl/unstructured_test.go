package dsl

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"auscultix-idx/pkg/segment"
)

func vals(r *Result, col string) []string {
	var out []string
	for _, row := range r.Rows {
		out = append(out, fmt.Sprint(row[col]))
	}
	return out
}

func TestDocumentPaths(t *testing.T) {
	cat, exec := openCat(t)
	exec(`CREATE TABLE docs (name TEXT) WITH (type='document')`)
	for i := 0; i < 12; i++ {
		doc := fmt.Sprintf(`{"user":{"name":"u%d","Role":"%s"},"n":%d,"tags":["t%d","x"],"ok":%v}`, i%4, []string{"admin", "guest"}[i%2], i, i%3, i%2 == 0)
		exec(`INSERT INTO docs (name, payload) VALUES (?, ?)`, fmt.Sprint("d", i), doc)
	}
	if _, err := cat.Exec(`INSERT INTO docs (name, payload) VALUES ('bad', 'not json')`); err == nil {
		t.Fatal("document table accepted a non-JSON payload")
	}
	if _, err := cat.Exec(`INSERT INTO docs (name, payload) VALUES ('bad', '42')`); err == nil {
		t.Fatal("document table accepted a scalar payload")
	}

	check := func(sql string, col string, want ...string) {
		t.Helper()
		r := exec(sql)
		got := vals(r, col)
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("%s\n got %v\nwant %v", sql, got, want)
		}
	}
	check(`SELECT name FROM docs WHERE payload->>'$.user.name' = 'u1' ORDER BY name`, "name", "d1", "d5", "d9")
	check(`SELECT name FROM docs WHERE payload->>'user.role' = 'admin' AND payload->>'$.n' > 7 ORDER BY name`, "name", "d10", "d8")
	check(`SELECT name FROM docs WHERE payload->>'$.tags[0]' = 't2' ORDER BY name`, "name", "d11", "d2", "d5", "d8")
	check(`SELECT name FROM docs WHERE payload->>'$.tags[#-1]' = 'x' AND payload->>'$.ok' = 'true' AND payload->>'$.n' < 3`, "name", "d0", "d2")
	check(`SELECT name FROM docs WHERE payload->'$.user'->>'name' = 'u3' ORDER BY name`, "name", "d11", "d3", "d7")
	check(`SELECT name FROM docs WHERE payload->>'$.missing' IS NULL AND payload->>'$.n' = 0`, "name", "d0")
	check(`SELECT name FROM docs WHERE json_extract(payload, '$.n') >= 10 ORDER BY name`, "name", "d10", "d11")
	check(`SELECT name FROM docs WHERE payload->>'$.n' BETWEEN 3 AND 4 ORDER BY payload->>'$.n' DESC`, "name", "d4", "d3")
	check(`SELECT payload->>'$.user.name' AS u, COUNT(*) AS c FROM docs GROUP BY payload->>'$.user.name' ORDER BY u`, "c", "3", "3", "3", "3")
	check(`SELECT SUM(payload->>'$.n') AS s FROM docs WHERE payload->>'user.role' = 'guest'`, "s", "36")
	check(`SELECT payload->'$.user' AS u FROM docs WHERE name = 'd2'`, "u", `{"Role":"admin","name":"u2"}`)
	check(`SELECT json_type(payload, '$.tags') AS ty, json_array_length(payload, '$.tags') AS n FROM docs WHERE name = 'd0'`, "ty", "array")

	// an index on a path is used and kept up to date
	exec(`CREATE INDEX docs_user ON docs (payload->>'$.user.name')`)
	exec(`CREATE INDEX docs_n ON docs (json_extract(payload, '$.n'))`)
	check(`SELECT name FROM docs WHERE payload->>'$.user.name' = 'u2' ORDER BY name`, "name", "d10", "d2", "d6")
	check(`SELECT name FROM docs WHERE json_extract(payload, '$.n') = 6`, "name", "d6")

	// partial updates
	exec(`UPDATE docs SET payload = json_set(payload, '$.user.name', 'renamed', '$.extra.deep', 5) WHERE name = 'd2'`)
	exec(`UPDATE docs SET payload = json_remove(payload, '$.tags[0]') WHERE name = 'd3'`)
	exec(`UPDATE docs SET payload = json_patch(payload, '{"ok":null,"n":100}') WHERE name = 'd4'`)
	exec(`UPDATE docs SET payload = json_insert(payload, '$.tags[#]', 'new', '$.n', 999) WHERE name = 'd5'`)
	check(`SELECT name FROM docs WHERE payload->>'$.user.name' = 'u2' ORDER BY name`, "name", "d10", "d6")
	check(`SELECT name FROM docs WHERE payload->>'$.user.name' = 'renamed'`, "name", "d2")
	check(`SELECT payload->>'$.extra.deep' AS v FROM docs WHERE name = 'd2'`, "v", "5")
	check(`SELECT payload->'$.tags' AS v FROM docs WHERE name = 'd3'`, "v", `["x"]`)
	check(`SELECT payload->>'$.n' AS n, payload->>'$.ok' AS ok FROM docs WHERE name = 'd4'`, "n", "100")
	check(`SELECT name FROM docs WHERE payload->>'$.ok' IS NULL`, "name", "d4")
	check(`SELECT payload->'$.tags' AS v, payload->>'$.n' AS n FROM docs WHERE name = 'd5'`, "v", `["t2","x","new"]`)
	check(`SELECT name FROM docs WHERE json_extract(payload, '$.n') = 5`, "name", "d5") // insert does not overwrite
	check(`SELECT name FROM docs WHERE json_extract(payload, '$.n') = 100`, "name", "d4")
	if _, err := cat.Exec(`UPDATE docs SET payload = 'oops' WHERE name = 'd1'`); err == nil {
		t.Fatal("update stored a non-JSON payload")
	}

	// built JSON values
	check(`SELECT json_object('a', 1, 'b', 'x', 'c', json_array(1, 'two')) AS j FROM docs WHERE name = 'd0'`, "j", `{"a":1,"b":"x","c":[1,"two"]}`)
}

func TestDocumentPathIndexReopen(t *testing.T) {
	dir := t.TempDir()
	cat, err := OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	ex := func(c *Catalog, sql string, args ...any) *Result {
		t.Helper()
		r, err := c.ExecParams(sql, args...)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return r
	}
	ex(cat, `CREATE TABLE ev (k TEXT) WITH (type='document')`)
	ex(cat, `CREATE INDEX ev_src ON ev (payload->>'$.net.src')`)
	ex(cat, `CREATE INDEX ev_len ON ev (json_extract(payload,'$.len'))`)
	for i := 0; i < 3000; i++ {
		ex(cat, `INSERT INTO ev (k, payload) VALUES (?, ?)`, fmt.Sprint(i), fmt.Sprintf(`{"net":{"src":"10.0.%d.1"},"len":%d}`, i%50, i%7))
	}
	if _, err := cat.Exec(`COMPACT ev`); err != nil {
		t.Fatal(err)
	}
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}
	if cat, err = OpenCatalog(dir); err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	r := ex(cat, `SELECT COUNT(*) AS c FROM ev WHERE payload->>'$.net.src' = '10.0.7.1'`)
	if fmt.Sprint(r.Rows[0]["c"]) != "60" {
		t.Fatalf("count after reopen %v", r.Rows)
	}
	r = ex(cat, `SELECT COUNT(*) AS c FROM ev WHERE json_extract(payload,'$.len') = 3 AND payload->>'$.net.src' = '10.0.3.1'`)
	if fmt.Sprint(r.Rows[0]["c"]) != "9" {
		t.Fatalf("count by two paths %v", r.Rows)
	}
}

func TestFormats(t *testing.T) {
	dec := func(spec FormatSpec, raw []byte) string {
		t.Helper()
		f, err := compileFormat(spec)
		if err != nil {
			t.Fatalf("%+v: %v", spec, err)
		}
		v, err := f.decode(raw)
		if err != nil {
			return "ERR " + err.Error()
		}
		return encodeJSON(v)
	}
	cases := []struct {
		spec FormatSpec
		raw  string
		want string
	}{
		{FormatSpec{Kind: "kv"}, `src=10.0.0.1 dst=10.0.0.2 msg="hello world" act=drop`, `{"act":"drop","dst":"10.0.0.2","msg":"hello world","src":"10.0.0.1"}`},
		{FormatSpec{Kind: "kv", Options: map[string]string{"pairs": ";", "sep": ":"}}, `a:1;b: two ;c:`, `{"a":"1","b":"two","c":""}`},
		{FormatSpec{Kind: "csv", Options: map[string]string{"columns": "t,dev"}}, `1700,"pump, A",extra`, `{"c3":"extra","dev":"pump, A","t":"1700"}`},
		{FormatSpec{Kind: "csv", Options: map[string]string{"delim": "|"}}, `a|b`, `{"c1":"a","c2":"b"}`},
		{FormatSpec{Kind: "regex", Options: map[string]string{"pattern": `^(?P<lvl>[A-Z]+) \[(?P<mod>\w+)\] (?P<msg>.*)$`}}, `WARN [can] bus off`, `{"lvl":"WARN","mod":"can","msg":"bus off"}`},
		{FormatSpec{Kind: "regex", Options: map[string]string{"pattern": `id=(?P<id>\d+)`}}, `nothing`, `ERR pattern does not match`},
		{FormatSpec{Kind: "text"}, "a\xffb", `{"len":3,"text":"a�b"}`},
		{FormatSpec{Kind: "hex"}, "\x01\xab", `{"hex":"01ab","len":2}`},
		{FormatSpec{Kind: "json"}, `{"a":[1,{"b":null}]}`, `{"a":[1,{"b":null}]}`},
		{FormatSpec{Kind: "json"}, `{"a":`, `ERR not valid JSON`},
		// version nibble, flags, big- and little-endian, a length field, the rest as hex
		{FormatSpec{Kind: "binary", Options: map[string]string{"fields": "ver:u8@0>>4, hl:u8@0&0x0f, id:u16@1, cnt:u16le@3, n:u8@5, name:ascii@+:n, body:hex@+:*, temp:i16@1"}},
			"\x45\x12\x34\x02\x01\x03abc\xde\xad", `{"body":"dead","cnt":258,"hl":5,"id":4660,"n":3,"name":"abc","temp":4660,"ver":4}`},
		{FormatSpec{Kind: "binary", Options: map[string]string{"fields": "a:i8@0, f:f32@1"}}, "\xff\x3f\x80\x00\x00", `{"a":-1,"f":1}`},
		{FormatSpec{Kind: "binary", Options: map[string]string{"fields": "len:u8@0, data:hex@1:len"}}, "\x05ab", `ERR field data: needs bytes 1..6, frame has 3`},
	}
	for _, c := range cases {
		if got := dec(c.spec, []byte(c.raw)); got != c.want {
			t.Errorf("%s %v on %q\n got %s\nwant %s", c.spec.Kind, c.spec.Options, c.raw, got, c.want)
		}
	}
	for _, bad := range []FormatSpec{
		{Kind: "regex", Options: map[string]string{"pattern": `(\d+)`}},
		{Kind: "regex", Options: map[string]string{"pattern": `(?P<a>`}},
		{Kind: "binary", Options: map[string]string{"fields": "a:u9@0"}},
		{Kind: "binary", Options: map[string]string{"fields": "a:hex@0:later, later:u8@1"}},
		{Kind: "csv", Options: map[string]string{"delim": "ab"}},
		{Kind: "yaml"},
	} {
		if _, err := compileFormat(bad); err == nil {
			t.Errorf("accepted %+v", bad)
		}
	}
}

func TestParseFunctionAndFormatsAsData(t *testing.T) {
	cat, exec := openCat(t)
	exec(`CREATE FORMAT fw WITH (kind='regex', pattern='(?P<act>ACCEPT|DROP) (?P<src>\S+) -> (?P<dst>\S+):(?P<port>\d+)')`)
	exec(`CREATE TABLE lines (dev TEXT) WITH (type='raw', parse='fw')`)
	for i, l := range []string{"DROP 10.0.0.9 -> 10.0.0.1:22", "ACCEPT 10.0.0.2 -> 10.0.0.1:443", "garbage", "DROP 10.0.0.9 -> 10.0.0.1:23"} {
		exec(`INSERT INTO lines (dev, payload) VALUES (?, ?)`, fmt.Sprint("fw", i%2), l)
	}
	r := exec(`SELECT parse(payload, 'fw')->>'$.port' AS port FROM lines WHERE parse(payload, 'fw')->>'$.act' = 'DROP' ORDER BY parse(payload, 'fw')->>'$.port'`)
	if got := strings.Join(vals(r, "port"), ","); got != "22,23" {
		t.Fatalf("ports %s", got)
	}
	r = exec(`SELECT COUNT(*) AS c FROM lines WHERE parse(payload, 'fw') IS NULL`)
	if fmt.Sprint(r.Rows[0]["c"]) != "1" {
		t.Fatalf("unparsed %v", r.Rows)
	}
	r = exec(`SHOW FORMATS`)
	if !strings.Contains(fmt.Sprint(r.Rows), "fw") || !strings.Contains(fmt.Sprint(r.Rows), "kv") {
		t.Fatalf("show formats %v", r.Rows)
	}
	if _, err := cat.Exec(`CREATE TABLE x (a TEXT) WITH (type='raw', parse='nope')`); err == nil {
		t.Fatal("unknown format accepted")
	}
	if _, err := cat.Exec(`CREATE FORMAT json WITH (kind='kv')`); err == nil {
		t.Fatal("redefined a built-in format")
	}
	// a second open database may not give the same name another meaning
	other, err := OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if _, err := other.Exec(`CREATE FORMAT fw WITH (kind='kv')`); err == nil {
		t.Fatal("conflicting format accepted")
	}
	if _, err := other.Exec(`CREATE FORMAT fw WITH (kind='regex', pattern='(?P<act>ACCEPT|DROP) (?P<src>\S+) -> (?P<dst>\S+):(?P<port>\d+)')`); err != nil {
		t.Fatalf("same definition refused: %v", err)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func count(t *testing.T, cat *Catalog, sql string) int {
	t.Helper()
	r, err := cat.Exec(sql)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	var n int
	fmt.Sscan(fmt.Sprint(r.Rows[0]["c"]), &n)
	return n
}

func frame(id uint16, body string) []byte {
	b := []byte{0x45, byte(id >> 8), byte(id), byte(len(body))}
	return append(b, body...)
}

func TestPipelineParsesNewRows(t *testing.T) {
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
	ex(`CREATE FORMAT proto WITH (kind='binary', fields='ver:u8@0>>4, id:u16@1, n:u8@3, body:ascii@4:n')`)
	ex(`CREATE TABLE frames (dev TEXT, t INTEGER) WITH (type='raw', parse='proto')`)
	ex(`CREATE TABLE parsed (id INTEGER) WITH (type='document')`)
	ex(`CREATE PIPELINE p FROM frames INTO parsed WITH (keep='dev,t', batch='7')`)
	for i := 0; i < 40; i++ {
		f := frame(uint16(i), fmt.Sprint("m", i))
		if i == 13 {
			f = f[:5] // cut short: does not parse
		}
		ex(`INSERT INTO frames (dev, t, payload) VALUES (?, ?, ?)`, fmt.Sprint("dev", i%3), i, f)
	}
	waitFor(t, "40 parsed rows", func() bool { return count(t, cat, `SELECT COUNT(*) AS c FROM parsed`) == 40 })
	r := ex(`SELECT body, dev, t, src_id, payload->>'$.ver' AS ver FROM parsed WHERE id = 21`)
	row := r.Rows[0]
	if row["body"] != "m21" || row["dev"] != "dev0" || fmt.Sprint(row["t"]) != "21" || row["src_id"] != "22" || row["ver"] != "4" {
		t.Fatalf("parsed row %v", row)
	}
	if n := count(t, cat, `SELECT COUNT(*) AS c FROM parsed WHERE parse_error IS NOT NULL AND src_id = 14`); n != 1 {
		t.Fatalf("error rows %d", n)
	}
	st := ex(`SHOW PIPELINES`).Rows[0]
	if fmt.Sprint(st["checkpoint"]) != "40" || fmt.Sprint(st["failed"]) != "1" || fmt.Sprint(st["processed"]) != "39" || st["state"] != "running" || fmt.Sprint(st["lag"]) != "0" {
		t.Fatalf("status %v", st)
	}
	if _, err := cat.Exec(`DROP TABLE frames`); err == nil {
		t.Fatal("dropped a table a pipeline uses")
	}
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}

	// rows written while closed, and after reopening, are parsed once
	if cat, err = OpenCatalog(dir); err != nil {
		t.Fatal(err)
	}
	for i := 40; i < 60; i++ {
		ex(`INSERT INTO frames (dev, t, payload) VALUES (?, ?, ?)`, "devx", i, frame(uint16(i), "z"))
	}
	waitFor(t, "60 parsed rows", func() bool { return count(t, cat, `SELECT COUNT(*) AS c FROM parsed`) == 60 })
	time.Sleep(100 * time.Millisecond)
	if n := count(t, cat, `SELECT COUNT(*) AS c FROM parsed`); n != 60 {
		t.Fatalf("parsed %d rows, want 60", n)
	}
	ex(`DROP PIPELINE p`)
	ex(`INSERT INTO frames (dev, t, payload) VALUES ('late', 99, ?)`, frame(1, "q"))
	time.Sleep(700 * time.Millisecond)
	if n := count(t, cat, `SELECT COUNT(*) AS c FROM parsed`); n != 60 {
		t.Fatalf("dropped pipeline still ran: %d", n)
	}
	_ = cat.Close()
}

// After a crash between writing parsed rows and saving the checkpoint, an append-only target's
// newest row tells where to resume, so nothing is written twice.
func TestPipelineResumeFromTarget(t *testing.T) {
	dir := t.TempDir()
	cat, err := OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	must := func(sql string, args ...any) {
		t.Helper()
		if _, err := cat.ExecParams(sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	must(`CREATE TABLE src (a TEXT) WITH (type='raw', parse='kv')`)
	must(`CREATE TABLE dst (a TEXT) WITH (type='log')`)
	must(`CREATE PIPELINE q FROM src INTO dst`)
	for i := 0; i < 25; i++ {
		must(`INSERT INTO src (a, payload) VALUES ('x', ?)`, fmt.Sprintf("i=%d", i))
	}
	waitFor(t, "25 rows", func() bool { return count(t, cat, `SELECT COUNT(*) AS c FROM dst`) == 25 })
	_ = cat.Close()
	if err := os.Remove(filepath.Join(dir, "pipelines", "q.ckpt")); err != nil { // as if never saved
		t.Fatal(err)
	}
	if cat, err = OpenCatalog(dir); err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	must(`INSERT INTO src (a, payload) VALUES ('x', 'i=25')`)
	waitFor(t, "26 rows", func() bool { return count(t, cat, `SELECT COUNT(*) AS c FROM dst`) == 26 })
	time.Sleep(100 * time.Millisecond)
	if n := count(t, cat, `SELECT COUNT(*) AS c FROM dst`); n != 26 {
		t.Fatalf("%d rows after resume, want 26", n)
	}
}

func TestPipelineErrorModes(t *testing.T) {
	cat, exec := openCat(t)
	exec(`CREATE TABLE s (a TEXT) WITH (type='raw')`)
	exec(`CREATE TABLE skipped (a TEXT) WITH (type='log')`)
	exec(`CREATE TABLE stopped (a TEXT) WITH (type='log')`)
	if _, err := cat.Exec(`CREATE PIPELINE nofmt FROM s INTO skipped`); err == nil {
		t.Fatal("pipeline without a format accepted")
	}
	if _, err := cat.Exec(`CREATE PIPELINE back FROM skipped INTO s WITH (format='json', errors='maybe')`); err == nil {
		t.Fatal("bad errors option accepted")
	}
	exec(`CREATE PIPELINE p1 FROM s INTO skipped WITH (format='json', errors='skip')`)
	exec(`CREATE PIPELINE p2 FROM s INTO stopped WITH (format='json', errors='stop')`)
	for _, p := range []string{`{"a":1}`, `{"a":2}`, `broken`, `{"a":4}`} {
		exec(`INSERT INTO s (a, payload) VALUES ('x', ?)`, p)
	}
	waitFor(t, "skip pipeline", func() bool { return count(t, cat, `SELECT COUNT(*) AS c FROM skipped`) == 3 })
	waitFor(t, "stop pipeline", func() bool {
		for _, st := range cat.PipelineStatuses() {
			if st.Name == "p2" && st.State == "stopped" {
				return true
			}
		}
		return false
	})
	if n := count(t, cat, `SELECT COUNT(*) AS c FROM stopped`); n != 2 {
		t.Fatalf("stop pipeline wrote %d rows, want the 2 before the bad row", n)
	}
	for _, st := range cat.PipelineStatuses() {
		if st.Name == "p2" && (st.Checkpoint != 2 || !strings.Contains(st.LastError, "row 3")) {
			t.Fatalf("p2 status %+v", st)
		}
	}
}

func TestSubscribeOrderAndConcurrentWriters(t *testing.T) {
	cat, exec := openCat(t)
	exec(`CREATE TABLE ts (t INTEGER, v TEXT) WITH (type='timeseries', time='t')`)
	var mu sync.Mutex
	var got []uint64
	stop, err := cat.Subscribe("ts", 0, 50, func(docs []segment.Document) error {
		mu.Lock()
		defer mu.Unlock()
		for _, d := range docs {
			got = append(got, d.ID)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if _, err := cat.ExecParams(`INSERT INTO ts (t, v) VALUES (?, ?), (?, ?)`, i, "a", i, "b"); err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	waitFor(t, "400 notifications", func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == 400 })
	stop()
	if !sort.SliceIsSorted(got, func(i, j int) bool { return got[i] < got[j] }) || got[0] != 1 || got[399] != 400 {
		t.Fatalf("ids out of order or missing: first %d last %d", got[0], got[len(got)-1])
	}
	if _, err := cat.Subscribe("nope", 0, 10, nil); err == nil {
		t.Fatal("subscribed to a missing table")
	}
	exec(`CREATE TABLE m (a TEXT)`)
	if _, err := cat.Subscribe("m", 0, 10, nil); err == nil {
		t.Fatal("subscribed to a mutable table")
	}
}

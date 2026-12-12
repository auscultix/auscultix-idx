package streamstore

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func raws(n int, conn int64, t0 int64) []Raw {
	out := make([]Raw, n)
	for i := range out {
		out[i] = Raw{Conn: conn, Dir: uint8(i & 1), T: t0 + int64(i), Data: []byte(fmt.Sprintf(`{"seq":%d,"msg":"hello"}`+"\n", i))}
	}
	return out
}

func rowsFor(rs []Raw) []Row {
	out := make([]Row, len(rs))
	for i, r := range rs {
		out[i] = Row{Conn: r.Conn, Dir: r.Dir, T: r.T, RawFrom: r.Seq, RawTo: r.Seq, Proto: "json-lines", Name: []string{"a", "b", "c"}[i%3], State: "ok",
			Size: len(r.Data), Fields: bytes.TrimSpace(r.Data)}
	}
	return out
}

func allRows(t *testing.T, rd *Reader, q RowQuery) []Row {
	t.Helper()
	var out []Row
	if err := rd.Rows(q, func(r *Row) bool { out = append(out, *r); return true }); err != nil {
		t.Fatal(err)
	}
	return out
}

func allRaw(t *testing.T, rd *Reader) []Raw {
	t.Helper()
	var out []Raw
	if err := rd.Raw(0, 1<<62, false, func(r Raw) bool {
		r.Data = append([]byte(nil), r.Data...)
		out = append(out, r)
		return true
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestRoundTripAndReopen(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{FrameBytes: 4 << 10, SegmentBytes: 4 << 10})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{}); err != ErrBusy {
		t.Fatalf("second writer: %v", err)
	}
	w.Conn(ConnEvent{ID: 1, Ev: "open", Transport: "tcp", A: "x:1", B: "y:2", T: 5})
	rs := raws(5000, 1, 1000)
	if err := w.Append(rs); err != nil {
		t.Fatal(err)
	}
	w.AddRows(rowsFor(rs))
	if err := w.Seal(Checkpoint{Upto: rs[len(rs)-1].Seq, States: json.RawMessage(`{"1":"s"}`)}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	rd, _ := NewReader(dir)
	defer rd.Close()
	got := allRaw(t, rd)
	if len(got) != 5000 || got[0].Seq != 1 || got[4999].Seq != 5000 || !bytes.Equal(got[123].Data, rs[123].Data) || got[77].T != 1077 || got[77].Dir != 1 {
		t.Fatalf("raw: %d %+v", len(got), got[0])
	}
	if segs, _ := listSegments(dir); len(segs) < 2 {
		t.Fatalf("expected several raw files, got %d", len(segs))
	}
	rows := allRows(t, rd, RowQuery{Desc: true, Name: "b"})
	if len(rows) != 1667 || rows[0].ID != 5000 || string(rows[0].Fields) != string(bytes.TrimSpace(rs[4999].Data)) {
		t.Fatalf("rows: %d %+v", len(rows), rows[0])
	}
	cp, _ := rd.Checkpoint()
	if cp.Upto != 5000 || string(cp.States) != `{"1":"s"}` {
		t.Fatalf("checkpoint %+v", cp)
	}
	cs, _ := rd.Conns()
	if len(cs) != 1 || cs[0].A != "x:1" {
		t.Fatalf("conns %+v", cs)
	}
	// numbers go on after reopening
	w, err = Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	more := raws(3, 1, 9000)
	w.Append(more)
	r2 := rowsFor(more)
	w.AddRows(r2)
	if more[0].Seq != 5001 || r2[0].ID != 5001 {
		t.Fatalf("numbers after reopen: %d %d", more[0].Seq, r2[0].ID)
	}
	w.Close()
}

func TestCrashCutsBackToLastFrame(t *testing.T) {
	dir := t.TempDir()
	w, _ := Open(dir, Options{FrameBytes: 1 << 10})
	rs := raws(1000, 1, 0)
	w.Append(rs)
	w.Flush(true)
	w.AddRows(rowsFor(rs[:10])) // never sealed: lost with the "crash"
	w.Close()
	segs, _ := listSegments(dir)
	p := segs[len(segs)-1].path
	st, _ := os.Stat(p)
	// a torn last frame: cut it in the middle, then add garbage
	b, _ := os.ReadFile(p)
	b = append(b[:st.Size()-100], []byte("garbage garbage")...)
	os.WriteFile(p, b, 0o644)
	w, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	last := w.Last()
	if last >= 1000 || last < 900 {
		t.Fatalf("last after crash %d", last)
	}
	next := raws(1, 1, 0)
	w.Append(next)
	w.Flush(true)
	w.Close()
	rd, _ := NewReader(dir)
	defer rd.Close()
	got := allRaw(t, rd)
	if got[len(got)-1].Seq != last+1 || int64(len(got)) != last+1 {
		t.Fatalf("after crash: %d records, last %d", len(got), got[len(got)-1].Seq)
	}
	if n := len(allRows(t, rd, RowQuery{})); n != 0 {
		t.Fatalf("unsealed rows survived: %d", n)
	}
}

func TestSmallPartsAreJoined(t *testing.T) {
	dir := t.TempDir()
	w, _ := Open(dir, Options{JoinParts: 4})
	for k := 0; k < 37; k++ {
		rs := raws(10, 1, int64(k*10))
		w.Append(rs)
		w.AddRows(rowsFor(rs))
		if err := w.Seal(Checkpoint{Upto: rs[9].Seq}); err != nil {
			t.Fatal(err)
		}
	}
	w.Close()
	parts, _ := listParts(dir)
	if len(parts) > 12 {
		t.Fatalf("%d parts left", len(parts))
	}
	rd, _ := NewReader(dir)
	defer rd.Close()
	rows := allRows(t, rd, RowQuery{})
	if len(rows) != 370 {
		t.Fatalf("%d rows", len(rows))
	}
	for i, r := range rows {
		if r.ID != int64(i+1) {
			t.Fatalf("row %d has id %d", i, r.ID)
		}
	}
	cp, _ := rd.Checkpoint()
	if cp.Upto != 370 {
		t.Fatalf("checkpoint after joins %d", cp.Upto)
	}
}

func TestPruneClearForget(t *testing.T) {
	dir := t.TempDir()
	w, _ := Open(dir, Options{FrameBytes: 1 << 10, SegmentBytes: 2 << 10})
	for k := 0; k < 20; k++ {
		rs := raws(100, 1, int64(k*100))
		w.Append(rs)
		w.AddRows(rowsFor(rs))
		w.Seal(Checkpoint{Upto: rs[99].Seq})
	}
	before := w.RawBytes()
	cut, err := w.Prune(before/2, 1500)
	if err != nil || cut == 0 || cut > 1500 {
		t.Fatalf("prune cut %d %v", cut, err)
	}
	rd, _ := NewReader(dir)
	defer rd.Close()
	got := allRaw(t, rd)
	if got[0].Seq != cut+1 {
		t.Fatalf("first raw after prune %d, cut %d", got[0].Seq, cut)
	}
	for _, r := range allRows(t, rd, RowQuery{}) {
		if r.RawFrom <= cut {
			t.Fatalf("row %d from deleted raw %d", r.ID, r.RawFrom)
		}
	}
	if err := w.ForgetRows(); err != nil {
		t.Fatal(err)
	}
	if n := len(allRows(t, rd, RowQuery{})); n != 0 {
		t.Fatalf("rows after forget %d", n)
	}
	if cp, _ := rd.Checkpoint(); cp.Upto != 0 {
		t.Fatal("checkpoint after forget")
	}
	r := rowsFor(raws(1, 1, 0))
	w.AddRows(r)
	if r[0].ID != 2001 {
		t.Fatalf("id after forget %d", r[0].ID)
	}
	w.Conn(ConnEvent{ID: 7, Ev: "open", T: 1})
	w.Conn(ConnEvent{ID: 8, Ev: "open", T: 1})
	w.Conn(ConnEvent{ID: 8, Ev: "close", T: 2})
	if err := w.Clear(); err != nil {
		t.Fatal(err)
	}
	if got := allRaw(t, rd); len(got) != 0 {
		t.Fatalf("raw after clear %d", len(got))
	}
	cs, _ := rd.Conns()
	if len(cs) != 1 || cs[0].ID != 7 {
		t.Fatalf("conns after clear %+v", cs)
	}
	rs := raws(1, 7, 0)
	w.Append(rs)
	if rs[0].Seq != 2001 {
		t.Fatalf("seq after clear %d", rs[0].Seq)
	}
	w.Close()
	w, _ = Open(dir, Options{})
	rs = raws(1, 7, 0)
	w.Append(rs)
	if rs[0].Seq != 2002 {
		t.Fatalf("seq after clear and reopen %d", rs[0].Seq)
	}
	w.Close()
}

// A reader running while the writer adds sees numbers only grow and never an error.
func TestReadWhileWriting(t *testing.T) {
	dir := t.TempDir()
	w, _ := Open(dir, Options{FrameBytes: 2 << 10, SegmentBytes: 32 << 10, JoinParts: 4})
	done := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for g := 0; g < 2; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rd, _ := NewReader(dir)
			defer rd.Close()
			for {
				select {
				case <-done:
					return
				default:
				}
				var prev int64
				err := rd.Rows(RowQuery{}, func(r *Row) bool {
					if r.ID <= prev {
						errs <- fmt.Errorf("row %d after %d", r.ID, prev)
						return false
					}
					prev = r.ID
					return true
				})
				prev = 0
				err2 := rd.Raw(0, 1<<62, false, func(r Raw) bool {
					if r.Seq <= prev {
						errs <- fmt.Errorf("raw %d after %d", r.Seq, prev)
						return false
					}
					prev = r.Seq
					return true
				})
				if err != nil || err2 != nil {
					errs <- fmt.Errorf("%v %v", err, err2)
					return
				}
			}
		}()
	}
	for k := 0; k < 300; k++ {
		rs := raws(50, int64(k%5), int64(k*50))
		w.Append(rs)
		w.AddRows(rowsFor(rs))
		w.Seal(Checkpoint{Upto: rs[49].Seq})
		if k%50 == 49 {
			w.Prune(w.RawBytes()/2, w.Last())
		}
	}
	close(done)
	wg.Wait()
	w.Close()
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
}

func TestDescRawAndLimits(t *testing.T) {
	dir := t.TempDir()
	w, _ := Open(dir, Options{FrameBytes: 512})
	rs := raws(200, 3, 0)
	w.Append(rs)
	w.Flush(false)
	w.Close()
	rd, _ := NewReader(dir)
	defer rd.Close()
	var got []int64
	rd.Raw(50, 150, true, func(r Raw) bool { got = append(got, r.Seq); return len(got) < 10 })
	if len(got) != 10 || got[0] != 150 || got[9] != 141 {
		t.Fatalf("desc raw %v", got)
	}
	last, size, _ := rd.Last()
	if last != 200 || size == 0 {
		t.Fatalf("last %d size %d", last, size)
	}
	_ = filepath.Join
	_ = time.Now
}

func TestSegmentsRollByRawSize(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{FrameBytes: 1 << 10, SegmentRaw: 8 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	w.Conn(ConnEvent{ID: 1, Ev: "open"})
	same := make([]byte, 500) // compresses very well: the stored size alone would never roll
	for i := 0; i < 200; i++ {
		w.Append([]Raw{{Conn: 1, T: int64(i), Data: same}})
	}
	w.Flush(true)
	segs, _ := listSegments(dir)
	if len(segs) < 8 {
		t.Fatalf("%d segments for 100 KB of raw data", len(segs))
	}
	if _, err := w.Prune(20<<10, 1<<62); err != nil {
		t.Fatal(err)
	}
	if b := w.RawBytes(); b > 30<<10 || b < 10<<10 {
		t.Fatalf("raw bytes kept %d", b)
	}
}

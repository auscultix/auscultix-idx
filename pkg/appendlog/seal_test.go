package appendlog

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"auscultix-idx/pkg/fsutil"
)

func countIDs(t *testing.T, l *Log) map[uint64]int {
	t.Helper()
	docs, err := l.AllDocs()
	if err != nil {
		t.Fatal(err)
	}
	seen := map[uint64]int{}
	for _, d := range docs {
		seen[d.ID]++
	}
	return seen
}

// Writers and readers run while parts are sealed in the background; every record must be
// readable exactly once, before and after reopening, and the hash chain must verify.
func TestBackgroundSealConcurrent(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{PartThresholdDocs: 300, SyncPolicy: fsutil.SyncBatch, FullText: "all"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	const writers, batches, per = 6, 40, 25
	var wg sync.WaitGroup
	errc := make(chan error, 64)
	stop := make(chan struct{})
	var rwg sync.WaitGroup
	for r := 0; r < 3; r++ {
		rwg.Add(1)
		go func() {
			defer rwg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := l.Search("w3", 5, false); err != nil {
					errc <- err
					return
				}
				if _, err := l.GetMany([]uint64{1, 50, 400, 2000}); err != nil {
					errc <- err
					return
				}
				if _, err := l.AllDocs(); err != nil {
					errc <- err
					return
				}
			}
		}()
	}
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for b := 0; b < batches; b++ {
				items := make([]RecordInput, per)
				for i := range items {
					items[i] = RecordInput{Payload: []byte(fmt.Sprintf("w%d b%d i%d", w, b, i)), Fields: map[string]string{"w": fmt.Sprint(w)}}
				}
				if _, err := l.AppendBatch(items); err != nil {
					errc <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	rwg.Wait()
	close(errc)
	for err := range errc {
		t.Fatal(err)
	}
	const total = writers * batches * per
	check := func(stage string) {
		t.Helper()
		seen := countIDs(t, l)
		if len(seen) != total {
			t.Fatalf("%s: %d distinct records, want %d", stage, len(seen), total)
		}
		for id, n := range seen {
			if n != 1 {
				t.Fatalf("%s: record %d seen %d times", stage, id, n)
			}
		}
		hits, err := l.Search("w3", 10000, false)
		if err != nil || len(hits) != batches*per {
			t.Fatalf("%s: search w3 found %d (%v)", stage, len(hits), err)
		}
	}
	check("live")
	if err := l.Seal(); err != nil {
		t.Fatal(err)
	}
	if ok, err := l.VerifyIntegrity(); !ok || err != nil {
		t.Fatalf("chain: %v %v", ok, err)
	}
	if len(l.parts) < 5 { // parts grow up to twice the threshold while a seal runs
		t.Fatalf("only %d parts: background seals did not run", len(l.parts))
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if l, err = Open(dir, Options{PartThresholdDocs: 300, FullText: "all"}); err != nil {
		t.Fatal(err)
	}
	check("reopened")
}

// A failed seal keeps the records in memory and in the WAL; the next seal covers them.
func TestBackgroundSealFailureRetries(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{PartThresholdDocs: 100, SyncPolicy: fsutil.SyncBatch})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	boom := errors.New("disk full")
	testSealHook = func(string) error { return boom }
	defer func() { testSealHook = nil }()
	for i := 0; i < 250; i++ {
		if _, err := l.Append("", []byte(fmt.Sprint("r", i)), nil); err != nil {
			t.Fatal(err)
		}
	}
	l.waitSeal()
	if err := l.Seal(); !errors.Is(err, boom) {
		t.Fatalf("seal error %v", err)
	}
	if n := len(countIDs(t, l)); n != 250 {
		t.Fatalf("records after failed seals: %d", n)
	}
	testSealHook = nil
	if err := l.Seal(); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if n := len(countIDs(t, l)); n != 250 || len(l.memDocs) != 0 {
		t.Fatalf("after retry: %d records, %d buffered", n, len(l.memDocs))
	}
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".wal" && e.Name() != fmt.Sprintf("append-%06d.wal", l.partSeq+1) {
			t.Fatalf("stale WAL %s", e.Name())
		}
	}
	if ok, err := l.VerifyIntegrity(); !ok || err != nil {
		t.Fatalf("chain: %v %v", ok, err)
	}
}

// A crash while a part is being sealed (written but not in chain.json) loses nothing:
// reopening drops the unfinished part and replays both WAL files.
func TestCrashDuringBackgroundSeal(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{PartThresholdDocs: 100, SyncPolicy: fsutil.SyncBatch})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 150; i++ { // one committed part, 50 buffered
		if _, err := l.Append("", []byte(fmt.Sprint("a", i)), nil); err != nil {
			t.Fatal(err)
		}
	}
	l.waitSeal()
	inSeal, release := make(chan struct{}), make(chan struct{})
	testSealHook = func(string) error { close(inSeal); <-release; return nil }
	defer func() { testSealHook = nil }()
	for i := 0; i < 80; i++ { // reaches 100 buffered: a seal starts and blocks
		if _, err := l.Append("", []byte(fmt.Sprint("b", i)), nil); err != nil {
			t.Fatal(err)
		}
	}
	<-inSeal
	if _, err := l.Append("", []byte("after freeze"), nil); err != nil { // goes to the new WAL
		t.Fatal(err)
	}
	crash := filepath.Join(t.TempDir(), "copy")
	if err := copyDir(dir, crash); err != nil { // the files as a crash would leave them
		t.Fatal(err)
	}
	close(release)
	testSealHook = nil
	_ = l.Close()

	r, err := Open(crash, Options{PartThresholdDocs: 100})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if n := len(countIDs(t, r)); n != 231 {
		t.Fatalf("recovered %d records, want 231", n)
	}
	if ok, err := r.VerifyIntegrity(); !ok || err != nil {
		t.Fatalf("chain: %v %v", ok, err)
	}
	if _, err := r.Append("", []byte("more"), nil); err != nil {
		t.Fatal(err)
	}
	if err := r.Seal(); err != nil {
		t.Fatal(err)
	}
	if n := len(countIDs(t, r)); n != 232 {
		t.Fatalf("after reseal %d", n)
	}
}

func copyDir(src, dst string) error {
	return filepath.Walk(src, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		out := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(out, 0755)
		}
		if info.Name() == "LOCK" {
			return nil
		}
		in, err := os.Open(p)
		if err != nil {
			return err
		}
		defer in.Close()
		f, err := os.Create(out)
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = io.Copy(f, in)
		return err
	})
}

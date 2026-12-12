package appendlog

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"auscultix-idx/pkg/fsutil"
)

func TestRetentionDelete(t *testing.T) {
	dir := t.TempDir()
	open := func() *Log {
		lg, err := Open(dir, Options{PartThresholdDocs: 4, SyncPolicy: fsutil.SyncBatch})
		if err != nil {
			t.Fatal(err)
		}
		return lg
	}
	lg := open()
	for i := 1; i <= 10; i++ {
		if _, err := lg.Append("", nil, map[string]string{"n": fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := lg.Seal(); err != nil {
		t.Fatal(err)
	}
	for i := 11; i <= 12; i++ { // two still in memory
		if _, err := lg.Append("", nil, map[string]string{"n": fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	live := func(lg *Log) []string {
		docs, err := lg.AllDocs()
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, d := range docs {
			out = append(out, d.Fields["n"])
		}
		return out
	}
	if err := lg.DeleteMany([]uint64{1, 2, 3, 4, 5, 12, 99}); err != nil {
		t.Fatal(err)
	}
	if err := lg.Sync(); err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprint([]string{"6", "7", "8", "9", "10", "11"})
	if got := fmt.Sprint(live(lg)); got != want {
		t.Fatalf("after delete: %s, want %s", got, want)
	}
	if _, ok, _ := lg.Get(3); ok {
		t.Fatal("deleted record still readable")
	}
	if _, ok, _ := lg.Get(12); ok {
		t.Fatal("deleted buffered record still readable")
	}
	if st := lg.Stats(); st.TotalDocs != 6 {
		t.Fatalf("TotalDocs %d, want 6", st.TotalDocs)
	}
	_ = lg.Close()

	lg = open() // removals survive a restart, records 11-12 come back from the WAL
	if got := fmt.Sprint(live(lg)); got != want {
		t.Fatalf("after reopen: %s, want %s", got, want)
	}
	// the first part (1-4) holds only removed records: Compact drops its files, the chain still verifies
	first := filepath.Join(dir, "parts", lg.chain[0].PartID)
	if err := lg.Compact(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(first); !os.IsNotExist(err) {
		t.Fatalf("fully removed part kept: %v", err)
	}
	if ok, err := lg.VerifyIntegrity(); !ok || err != nil {
		t.Fatalf("chain after drop: %v %v", ok, err)
	}
	next, err := lg.Append("", nil, map[string]string{"n": "13"})
	if err != nil {
		t.Fatal(err)
	}
	if next != 13 {
		t.Fatalf("next id %d, want 13", next)
	}
	_ = lg.Close()
	lg = open()
	defer lg.Close()
	if got := fmt.Sprint(live(lg)); got != fmt.Sprint([]string{"6", "7", "8", "9", "10", "11", "13"}) {
		t.Fatalf("after drop and reopen: %s", got)
	}
	if ok, err := lg.VerifyIntegrity(); !ok || err != nil {
		t.Fatalf("chain after reopen: %v %v", ok, err)
	}
}

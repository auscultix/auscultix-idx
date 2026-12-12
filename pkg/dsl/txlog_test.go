package dsl

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"auscultix-idx/pkg/segment"
)

// crashCopy copies an open catalog's folder, as a crash would leave it (catalog.json as last written).
func crashCopy(t *testing.T, src string) string {
	t.Helper()
	dst := t.TempDir()
	err := filepath.Walk(src, func(p string, fi os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		out := filepath.Join(dst, rel)
		if fi.IsDir() {
			return os.MkdirAll(out, 0755)
		}
		if fi.Name() == "LOCK" || fi.Name() == "CATALOG.LOCK" {
			return nil
		}
		in, err := os.Open(p)
		if err != nil {
			return err
		}
		defer in.Close()
		o, err := os.Create(out)
		if err != nil {
			return err
		}
		defer o.Close()
		_, err = io.Copy(o, in)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return dst
}

func TestCommitLog(t *testing.T) {
	dir := t.TempDir()
	cat, err := OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, cat, `CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT)`)
	tx := cat.NewTxState()
	for _, q := range []string{"BEGIN", "INSERT INTO items(name) VALUES ('a'),('b'),('c')", "COMMIT"} {
		if _, err := cat.ExecAllCtxParamsTx(context.Background(), q, nil, tx); err != nil {
			t.Fatal(err)
		}
	}
	if st, _ := os.Stat(cat.txLogPath()); st == nil || st.Size() != 0 {
		t.Fatalf("commit log not emptied after the commit: %v", st)
	}

	// inserts do not rewrite catalog.json: after a crash the next number comes from the rows
	c1, err := OpenCatalog(crashCopy(t, dir))
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, c1, `INSERT INTO items(name) VALUES ('d')`)
	expectRows(t, c1, `SELECT id FROM items WHERE name='d'`, nil, nil, [][]any{{int64(4)}})
	_ = c1.Close()

	// deleting the last row writes it: its number is not given out again
	mustExec(t, cat, `DELETE FROM items WHERE id=3`)
	c2, err := OpenCatalog(crashCopy(t, dir))
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, c2, `INSERT INTO items(name) VALUES ('e')`)
	expectRows(t, c2, `SELECT id FROM items WHERE name='e'`, nil, nil, [][]any{{int64(4)}})
	_ = c2.Close()

	// a commit logged but not applied is applied on open; applying it twice changes nothing
	j := &commitJournal{Entries: []commitJournalEntry{{Table: "items", NextSeq: 6, Puts: nil}}}
	j.Entries[0].Puts = append(j.Entries[0].Puts, docOf(map[string]string{"id": "5", "name": "x"}))
	if err := cat.writeTxLog(j); err != nil {
		t.Fatal(err)
	}
	c3dir := crashCopy(t, dir)
	for i := 0; i < 2; i++ {
		if i == 1 { // log it again in the reopened copy
			raw, _ := os.ReadFile(cat.txLogPath())
			if err := os.WriteFile(filepath.Join(c3dir, txLogName), raw, 0644); err != nil {
				t.Fatal(err)
			}
		}
		c3, err := OpenCatalog(c3dir)
		if err != nil {
			t.Fatal(err)
		}
		expectRows(t, c3, `SELECT id, name FROM items ORDER BY id`, nil, nil, [][]any{{int64(1), "a"}, {int64(2), "b"}, {int64(5), "x"}})
		_ = c3.Close()
	}

	// a torn record was never acknowledged: it is dropped, not applied
	raw, _ := os.ReadFile(cat.txLogPath())
	raw[len(raw)-1] ^= 0xff
	c4dir := crashCopy(t, dir)
	if err := os.WriteFile(filepath.Join(c4dir, txLogName), raw, 0644); err != nil {
		t.Fatal(err)
	}
	c4, err := OpenCatalog(c4dir)
	if err != nil {
		t.Fatal(err)
	}
	expectRows(t, c4, `SELECT count(*) FROM items`, nil, nil, [][]any{{int64(2)}})
	_ = c4.Close()
	cat.clearTxLog()
	_ = cat.Close()
}

func docOf(fields map[string]string) segment.Document { return segment.Document{Fields: fields} }

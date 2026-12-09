package appendlog

import (
	"os"
	"path/filepath"
	"testing"
)

func TestAppendOnlyLogAndHashChainIntegrity(t *testing.T) {
	dir := t.TempDir()
	lg, err := Open(dir, Options{PartThresholdDocs: 3})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if _, err := lg.Append("e1", []byte(`{"severity":"INFO","msg":"startup"}`), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := lg.AppendBatch([]RecordInput{
		{Key: "e2", Payload: []byte(`{"severity":"CRITICAL","msg":"CVE-2021-44228 detected"}`)},
		{Key: "e3", Payload: []byte("raw binary/text audit line 3")},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := lg.Append("e4", []byte(`{"severity":"CRITICAL","msg":"second critical event"}`), nil); err != nil {
		t.Fatal(err)
	}
	if err := lg.Seal(); err != nil {
		t.Fatal(err)
	}

	ok, err := lg.VerifyIntegrity()
	if !ok || err != nil {
		t.Fatalf("VerifyIntegrity failed: ok=%v err=%v", ok, err)
	}

	hits, err := lg.Search("severity:critical", 10, true)
	if err != nil || len(hits) != 2 {
		t.Fatalf("expected 2 critical hits, got %d (err=%v)", len(hits), err)
	}
	_ = lg.Close()

	// Tamper part-000001/meta.json -> VerifyIntegrity must detect tampering
	metaPath := filepath.Join(dir, "parts", "part-000001", "meta.json")
	raw, _ := os.ReadFile(metaPath)
	_ = os.WriteFile(metaPath, append(raw, ' '), 0644)

	lg2, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer lg2.Close()
	if ok, err := lg2.VerifyIntegrity(); ok || err == nil {
		t.Fatalf("expected VerifyIntegrity to fail on tampered part")
	}
}

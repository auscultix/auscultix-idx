package segment

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"auscultix-idx/pkg/posting"

	"github.com/klauspost/compress/zstd"
)

func randomIndex(rng *rand.Rand, nDocs, nTerms int) ([]Document, map[string][]posting.Entry) {
	docs := make([]Document, nDocs)
	for i := range docs {
		docs[i] = Document{ID: uint64(1000 + i*3), Payload: []byte("x")}
	}
	inv := map[string][]posting.Entry{}
	for len(inv) < nTerms {
		var t string
		switch rng.Intn(3) {
		case 0: // shared prefixes
			t = fmt.Sprintf("col:%c%c%d", 'a'+rng.Intn(4), 'a'+rng.Intn(4), rng.Intn(500))
		case 1: // binary 3-byte terms
			b := make([]byte, 3)
			rng.Read(b)
			t = "payload:" + string(b)
		default:
			t = fmt.Sprintf("w%d", rng.Intn(100000))
		}
		if _, ok := inv[t]; ok {
			continue
		}
		df := 1 + rng.Intn(3)
		if rng.Intn(5) == 0 {
			df = 5 + rng.Intn(300) // goes to postings.dat
		}
		seen := map[int]bool{}
		var list []posting.Entry
		for len(list) < df && len(list) < nDocs {
			k := rng.Intn(nDocs)
			if !seen[k] {
				seen[k] = true
				list = append(list, posting.Entry{DocID: docs[k].ID, Freq: uint32(1 + rng.Intn(4))})
			}
		}
		inv[t] = list
	}
	return docs, inv
}

func sortedCopy(l []posting.Entry) []posting.Entry {
	c := append([]posting.Entry(nil), l...)
	sort.Slice(c, func(i, j int) bool { return c[i].DocID < c[j].DocID })
	return c
}

func checkLookups(t *testing.T, r *Reader, inv map[string][]posting.Entry, rng *rand.Rand) {
	t.Helper()
	for term, list := range inv {
		got, err := r.LookupTerm(term)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, sortedCopy(list)) {
			t.Fatalf("term %q: got %v want %v", term, got, sortedCopy(list))
		}
	}
	for i := 0; i < 300; i++ {
		miss := fmt.Sprintf("col:%c%d-none", 'a'+rng.Intn(6), rng.Intn(1000))
		if got, _ := r.LookupTerm(miss); len(got) != 0 {
			t.Fatalf("absent term %q found", miss)
		}
	}
	for _, prefix := range []string{"col:a", "col:bc", "w1", "w99", "payload:", "zz", "", "col:dd4"} {
		var want []posting.Entry
		for term, list := range inv {
			if strings.HasPrefix(term, prefix) {
				want = posting.Union(want, sortedCopy(list))
			}
		}
		got, err := r.LookupPrefix(prefix)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(want) || (len(want) > 0 && !reflect.DeepEqual(got, want)) {
			t.Fatalf("prefix %q: got %d entries want %d", prefix, len(got), len(want))
		}
	}
}

func TestTermDictBlocks(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	docs, inv := randomIndex(rng, 2000, 20000)
	dir := filepath.Join(t.TempDir(), "seg")
	if _, err := Write(dir, "s1", docs, inv); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "terms.zst")); err == nil {
		t.Fatal("old dictionary written")
	}
	r, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.dict == nil || len(r.Terms) != 0 || len(r.dict.blocks) != (len(inv)+termBlockSize-1)/termBlockSize {
		t.Fatalf("dictionary not in blocks: %v", r.dict != nil)
	}
	checkLookups(t, r, inv, rng)
	if len(r.dict.cache) > termCacheLimit {
		t.Fatalf("cache grew to %d", len(r.dict.cache))
	}
	// deleted documents disappear from lookups
	victim := docs[7].ID
	r.Dead[victim] = true
	for term, list := range inv {
		for _, e := range list {
			if e.DocID == victim {
				got, _ := r.LookupTerm(term)
				for _, g := range got {
					if g.DocID == victim {
						t.Fatalf("deleted doc in %q", term)
					}
				}
			}
		}
	}
}

// Segments written before the block dictionary (terms.zst loaded whole) still read.
func TestTermDictOldFormat(t *testing.T) {
	rng := rand.New(rand.NewSource(4))
	docs, inv := randomIndex(rng, 300, 2000)
	dir := filepath.Join(t.TempDir(), "seg")
	if _, err := Write(dir, "s1", docs, inv); err != nil {
		t.Fatal(err)
	}
	terms := make([]string, 0, len(inv))
	for k := range inv {
		terms = append(terms, k)
	}
	sort.Strings(terms)
	var post, dict []byte
	var tmp [8]byte
	for _, term := range terms {
		enc := posting.Encode(sortedCopy(inv[term]))
		binary.LittleEndian.PutUint16(tmp[:2], uint16(len(term)))
		dict = append(dict, tmp[:2]...)
		dict = append(dict, term...)
		binary.LittleEndian.PutUint64(tmp[:], uint64(len(post)))
		dict = append(dict, tmp[:]...)
		binary.LittleEndian.PutUint32(tmp[:4], uint32(len(enc)))
		dict = append(dict, tmp[:4]...)
		binary.LittleEndian.PutUint32(tmp[:4], uint32(len(inv[term])))
		dict = append(dict, tmp[:4]...)
		post = append(post, enc...)
	}
	enc, _ := zstd.NewWriter(nil)
	must := func(err error) {
		if err != nil {
			t.Fatal(err)
		}
	}
	must(os.WriteFile(filepath.Join(dir, "postings.dat"), post, 0644))
	must(os.WriteFile(filepath.Join(dir, "terms.zst"), enc.EncodeAll(dict, nil), 0644))
	must(os.Remove(filepath.Join(dir, termIdxFile)))
	must(os.Remove(filepath.Join(dir, termDictFile)))
	var meta Meta
	raw, _ := os.ReadFile(filepath.Join(dir, "meta.json"))
	must(json.Unmarshal(raw, &meta))
	meta.Checksums = nil
	raw, _ = json.Marshal(meta)
	must(os.WriteFile(filepath.Join(dir, "meta.json"), raw, 0644))
	r, err := Open(dir)
	must(err)
	defer r.Close()
	if r.dict != nil || len(r.Terms) != len(inv) {
		t.Fatal("old dictionary not used")
	}
	checkLookups(t, r, inv, rng)
}

func TestTermDictCorruptionDetected(t *testing.T) {
	rng := rand.New(rand.NewSource(5))
	docs, inv := randomIndex(rng, 200, 1000)
	dir := filepath.Join(t.TempDir(), "seg")
	if _, err := Write(dir, "s1", docs, inv); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, termDictFile)
	b, _ := os.ReadFile(p)
	b[len(b)/2] ^= 0xff
	_ = os.WriteFile(p, b, 0644)
	if r, err := Open(dir); err == nil {
		r.Close()
		t.Fatal("damaged dictionary opened without error")
	}
}

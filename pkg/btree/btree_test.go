package btree

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"testing"
)

func check(t *testing.T, tr *Tree, model map[string]string) {
	t.Helper()
	if err := tr.Check(); err != nil {
		t.Fatal(err)
	}
	keys := make([]string, 0, len(model))
	for k := range model {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var got []string
	if err := tr.Ascend(nil, func(k, v []byte) bool {
		got = append(got, string(k))
		if model[string(k)] != string(v) {
			t.Fatalf("value of %q: %q want %q", k, v, model[string(k)])
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(keys) {
		t.Fatalf("ascend found %d keys, want %d", len(got), len(keys))
	}
	for i := range keys {
		if got[i] != keys[i] {
			t.Fatalf("order at %d: %q want %q", i, got[i], keys[i])
		}
	}
	if tr.Count() != uint64(len(model)) {
		t.Fatalf("count %d want %d", tr.Count(), len(model))
	}
	for i := 0; i < 50 && len(keys) > 0; i++ {
		k := keys[rand.Intn(len(keys))]
		v, ok, err := tr.Get([]byte(k))
		if err != nil || !ok || string(v) != model[k] {
			t.Fatalf("get %q: %q %v %v", k, v, ok, err)
		}
		// seek from the middle
		var first []byte
		_ = tr.Ascend([]byte(k+"\x00"), func(k2, _ []byte) bool { first = append([]byte(nil), k2...); return false })
		j := sort.SearchStrings(keys, k+"\x00")
		if j < len(keys) && !bytes.Equal(first, []byte(keys[j])) || j == len(keys) && first != nil {
			t.Fatalf("seek after %q: %q", k, first)
		}
	}
}

func randKey(rng *rand.Rand) string {
	switch rng.Intn(3) {
	case 0:
		return fmt.Sprintf("k%06d", rng.Intn(20000))
	case 1:
		b := make([]byte, 1+rng.Intn(40))
		rng.Read(b)
		return string(b)
	default:
		return fmt.Sprintf("long-%s-%d", bytes.Repeat([]byte{'x'}, rng.Intn(600)), rng.Intn(500))
	}
}

func TestRandomAgainstMap(t *testing.T) {
	for _, onDisk := range []bool{false, true} {
		rng := rand.New(rand.NewSource(1))
		path := ""
		if onDisk {
			path = filepath.Join(t.TempDir(), "t.bt")
		}
		tr, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		model := map[string]string{}
		for round := 0; round < 30; round++ {
			ops := 1 + rng.Intn(3000)
			deleting := round%4 == 3
			for i := 0; i < ops; i++ {
				k := randKey(rng)
				if deleting || rng.Intn(5) == 0 {
					// delete an existing key most of the time
					if len(model) > 0 && rng.Intn(4) != 0 {
						for mk := range model {
							k = mk
							break
						}
					}
					ok, err := tr.Delete([]byte(k))
					if err != nil {
						t.Fatal(err)
					}
					_, had := model[k]
					if ok != had {
						t.Fatalf("delete %q reported %v, had %v", k, ok, had)
					}
					delete(model, k)
				} else {
					v := fmt.Sprint(rng.Intn(1 << 30))
					if rng.Intn(10) == 0 {
						v = string(bytes.Repeat([]byte{'v'}, rng.Intn(MaxEntry-len(k))))
					}
					if err := tr.Put([]byte(k), []byte(v)); err != nil {
						t.Fatal(err)
					}
					model[k] = v
				}
			}
			check(t, tr, model)
			if rng.Intn(3) == 0 { // drop the changes
				if err := tr.Rollback(); err != nil {
					t.Fatal(err)
				}
				model = map[string]string{}
				_ = tr.Ascend(nil, func(k, v []byte) bool { model[string(k)] = string(v); return true })
			} else if err := tr.Commit(); err != nil {
				t.Fatal(err)
			}
			check(t, tr, model)
			if onDisk && round%5 == 4 {
				if err := tr.Close(); err != nil {
					t.Fatal(err)
				}
				if tr, err = Open(path); err != nil {
					t.Fatal(err)
				}
				check(t, tr, model)
			}
		}
		// delete everything, then the tree still works
		for k := range model {
			if _, err := tr.Delete([]byte(k)); err != nil {
				t.Fatal(err)
			}
		}
		model = map[string]string{}
		check(t, tr, model)
		if err := tr.Commit(); err != nil {
			t.Fatal(err)
		}
		_ = tr.Put([]byte("a"), []byte("1"))
		model["a"] = "1"
		check(t, tr, model)
		if onDisk {
			pages, free := tr.Stats()
			if pages > 2000 {
				t.Fatalf("file did not reuse pages: %d pages, %d free", pages, free)
			}
		}
		tr.Close()
	}
}

// A crash at any point of a commit leaves the previous commit readable and whole.
func TestCrashKeepsLastCommit(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	dir := t.TempDir()
	path := filepath.Join(dir, "t.bt")
	tr, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	model := map[string]string{}
	for round := 0; round < 40; round++ {
		next := map[string]string{}
		for k, v := range model {
			next[k] = v
		}
		for i := 0; i < 500; i++ {
			k := randKey(rng)
			if rng.Intn(3) == 0 && len(next) > 0 {
				for mk := range next {
					k = mk
					break
				}
				_, _ = tr.Delete([]byte(k))
				delete(next, k)
				continue
			}
			v := fmt.Sprint(round, i)
			_ = tr.Put([]byte(k), []byte(v))
			next[k] = v
		}
		crash := round%3 == 1
		if crash {
			testCrashBeforeMeta = func() bool { return true }
		}
		err := tr.Commit()
		testCrashBeforeMeta = nil
		if crash {
			if err == nil {
				t.Fatal("crash hook ignored")
			}
			// the pages were written but not the meta: a fresh open sees the previous commit
			tr.Close()
			if tr, err = Open(path); err != nil {
				t.Fatal(err)
			}
			check(t, tr, model)
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		model = next
		if round%4 == 0 { // a torn meta write: damage the newest meta page, the older one is used
			tr.Close()
			raw, _ := os.ReadFile(path)
			slot := tr.m.txid % 2
			raw[slot*PageSize+20] ^= 0xff
			_ = os.WriteFile(path, raw, 0644)
			if tr, err = Open(path); err != nil {
				t.Fatal(err)
			}
			// the older commit is whole; make it current again by committing the same changes
			for k := range model {
				if _, ok, _ := tr.Get([]byte(k)); !ok {
					_ = tr.Put([]byte(k), []byte(model[k]))
				}
			}
			var extra [][]byte
			_ = tr.Ascend(nil, func(k, v []byte) bool {
				if _, ok := model[string(k)]; !ok {
					extra = append(extra, append([]byte(nil), k...))
				}
				return true
			})
			for _, k := range extra {
				_, _ = tr.Delete(k)
			}
			for k, v := range model {
				_ = tr.Put([]byte(k), []byte(v))
			}
			if err := tr.Commit(); err != nil {
				t.Fatal(err)
			}
			check(t, tr, model)
		}
	}
	tr.Close()
}

func TestDamagedPageIsReported(t *testing.T) {
	path := filepath.Join(t.TempDir(), "t.bt")
	tr, _ := Open(path)
	for i := 0; i < 5000; i++ {
		_ = tr.Put([]byte(fmt.Sprintf("key%05d", i)), []byte("v"))
	}
	if err := tr.Commit(); err != nil {
		t.Fatal(err)
	}
	tr.Close()
	raw, _ := os.ReadFile(path)
	raw[5*PageSize+100] ^= 0xff
	_ = os.WriteFile(path, raw, 0644)
	tr, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	if err := tr.Ascend(nil, func(k, v []byte) bool { return true }); err == nil {
		t.Fatal("damaged page read without error")
	}
}

func BenchmarkPutCommit(b *testing.B) {
	tr, _ := Open(filepath.Join(b.TempDir(), "t.bt"))
	defer tr.Close()
	rng := rand.New(rand.NewSource(1))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = tr.Put([]byte(fmt.Sprintf("%016x", rng.Uint64())), []byte("12345678"))
		if i%2000 == 1999 {
			_ = tr.Commit()
		}
	}
	_ = tr.Commit()
}

// Keys with a long shared start pack many to a page; a key without it must still split
// the page into pieces that fit.
func TestSharedPrefixPages(t *testing.T) {
	tr, _ := Open("")
	model := map[string]string{}
	long := string(bytes.Repeat([]byte{'p'}, 900))
	for i := 0; i < 3000; i++ {
		k := fmt.Sprintf("%s%05d", long, i)
		model[k] = "v"
		if err := tr.Put([]byte(k), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if err := tr.Commit(); err != nil {
		t.Fatal(err)
	}
	pages, _ := tr.Stats()
	if pages > 300 {
		t.Fatalf("shared starts not stored once: %d pages", pages)
	}
	rng := rand.New(rand.NewSource(3))
	for i := 0; i < 2000; i++ {
		k := randKey(rng)
		if rng.Intn(2) == 0 {
			k = long[:rng.Intn(900)] + k
		}
		if len(k) > MaxEntry-1 {
			k = k[:MaxEntry-1]
		}
		model[k] = "w"
		if err := tr.Put([]byte(k), []byte("w")); err != nil {
			t.Fatal(err)
		}
		if i%200 == 0 {
			if err := tr.Commit(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tr.Commit(); err != nil {
		t.Fatal(err)
	}
	check(t, tr, model)
	n := 0
	for k := range model {
		if n++; n%2 == 0 {
			_, _ = tr.Delete([]byte(k))
			delete(model, k)
		}
	}
	if err := tr.Commit(); err != nil {
		t.Fatal(err)
	}
	check(t, tr, model)
}

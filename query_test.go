package bsbf

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
)

type queryLine struct{ key, value string }

// queryData returns sorted lines with numeric keys of varying lengths and
// duplicate keys, under cmp.
func queryData(cmp CmpFunc) ([]queryLine, []byte) {
	rng := rand.New(rand.NewSource(1))
	lines := make([]queryLine, 600)
	for i := range lines {
		lines[i] = queryLine{strconv.Itoa(rng.Intn(1500)), "v" + strconv.Itoa(i)}
	}
	slices.SortStableFunc(lines, func(a, b queryLine) int {
		return cmp([]byte(a.key), []byte(b.key))
	})
	var buf bytes.Buffer
	for _, l := range lines {
		fmt.Fprintf(&buf, "%s %s\n", l.key, l.value)
	}
	return lines, buf.Bytes()
}

// queryBSBFs returns BSBFs over data, static and file-backed, with and
// without a cache.
func queryBSBFs(t *testing.T, data []byte, cmp CmpFunc) map[string]*BSBF {
	p := filepath.Join(t.TempDir(), "data")
	if err := os.WriteFile(p, data, 0600); err != nil {
		t.Fatal(err)
	}
	m := map[string]*BSBF{"static": NewBSBF(WithData(data), WithCmpFunc(cmp))}
	for _, level := range []int{0, 3, -1} {
		b := NewBSBF(WithPath(p), WithCmpFunc(cmp), WithCacheLevel(level))
		t.Cleanup(func() { b.Close() })
		m[fmt.Sprintf("file/cache%d", level)] = b
	}
	return m
}

func collect(t *testing.T, run func(fn func(*Iterator) bool) error) []queryLine {
	t.Helper()
	var got []queryLine
	err := run(func(it *Iterator) bool {
		got = append(got, queryLine{string(it.Key()), string(it.Value())})
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestSeekRangePrefix(t *testing.T) {
	for name, cmp := range map[string]CmpFunc{"Compare": Compare, "bytes.Compare": bytes.Compare} {
		lines, data := queryData(cmp)
		for bname, b := range queryBSBFs(t, data, cmp) {
			t.Run(name+"/"+bname, func(t *testing.T) {
				filter := func(keep func(k []byte) bool) []queryLine {
					var want []queryLine
					for _, l := range lines {
						if keep([]byte(l.key)) {
							want = append(want, l)
						}
					}
					return want
				}

				for _, k := range []string{"", "0", "5", "12", "99", "100", "777", "1499", "1500", "9999", "99999"} {
					// Seek: the first line not less than k.
					want := filter(func(key []byte) bool { return cmp(key, []byte(k)) >= 0 })
					it, ok, err := b.Seek([]byte(k))
					if err != nil {
						t.Fatal(err)
					}
					if ok != (len(want) > 0) || ok && (string(it.Key()) != want[0].key || string(it.Value()) != want[0].value) {
						t.Fatalf("Seek(%q) = %v %v, want %v", k, ok, it, want[:min(1, len(want))])
					}

					// Prefix.
					want = filter(func(key []byte) bool { return bytes.HasPrefix(key, []byte(k)) })
					got := collect(t, func(fn func(*Iterator) bool) error { return b.Prefix([]byte(k), fn) })
					if !slices.Equal(got, want) {
						t.Fatalf("Prefix(%q): got %d lines %v, want %d %v", k, len(got), got, len(want), want)
					}
				}

				bounds := []string{"", "1", "12", "100", "500", "1000", "1499", "2000"}
				for _, lo := range append([]string{"nil"}, bounds...) {
					for _, hi := range append([]string{"nil"}, bounds...) {
						var begin, end []byte
						if lo != "nil" {
							begin = []byte(lo)
						}
						if hi != "nil" {
							end = []byte(hi)
						}
						want := filter(func(key []byte) bool {
							return (begin == nil || cmp(key, begin) >= 0) && (end == nil || cmp(key, end) < 0)
						})
						got := collect(t, func(fn func(*Iterator) bool) error { return b.Range(begin, end, fn) })
						if !slices.Equal(got, want) {
							t.Fatalf("Range(%s, %s): got %d lines, want %d", lo, hi, len(got), len(want))
						}
					}
				}
			})
		}
	}
}

func TestRangeStops(t *testing.T) {
	b := NewBSBF(WithData([]byte("1 a\n2 b\n3 c\n")))
	n := 0
	err := b.Range(nil, nil, func(*Iterator) bool { n++; return n < 2 })
	if err != nil || n != 2 {
		t.Fatalf("Range visited %d lines (%v), want to stop after 2", n, err)
	}
	n = 0
	err = b.Prefix(nil, func(*Iterator) bool { n++; return false })
	if err != nil || n != 1 {
		t.Fatalf("Prefix visited %d lines (%v), want to stop after 1", n, err)
	}
}

// TestRangeSnapshot checks that a scan keeps reading the snapshot it began
// with while the file is reloaded.
func TestRangeSnapshot(t *testing.T) {
	p := writeFile(t, "1 a\n2 b\n3 c\n")
	b := NewBSBF(WithPath(p))
	defer b.Close()
	var got []string
	err := b.Range(nil, nil, func(it *Iterator) bool {
		if len(got) == 0 {
			tmp := writeFile(t, "1 x\n")
			if err := os.Rename(tmp, p); err != nil {
				t.Fatal(err)
			}
			if err := b.Reload(); err != nil {
				t.Fatal(err)
			}
		}
		got = append(got, string(it.Value()))
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("got %v", got)
	}
}

func TestRangeLoadError(t *testing.T) {
	b := NewBSBF(WithPath(filepath.Join(t.TempDir(), "missing")))
	if err := b.Range(nil, nil, func(*Iterator) bool { return true }); err == nil {
		t.Fatal("expected an error for a missing file")
	}
}

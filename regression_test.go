package bsbf

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// within fails the test if f does not return in time (used to catch deadlocks).
func within(t *testing.T, d time.Duration, f func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		return err
	case <-time.After(d):
		t.Fatal("timed out, probably deadlocked")
		return nil
	}
}

func writeFile(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "data.txt")
	err := os.WriteFile(p, []byte(content), 0644)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func mustSearch(t *testing.T, b *BSBF, key string) (string, bool) {
	t.Helper()
	iter, ok, err := b.Search([]byte(key))
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		return "", false
	}
	return string(iter.Value()), true
}

func TestSortFile(t *testing.T) {
	p := writeFile(t, "c 3\na 1\nb 2")
	err := os.Chmod(p, 0640)
	if err != nil {
		t.Fatal(err)
	}

	b := NewBSBF(WithPath(p))
	// Search first, so Sort has to replace a live mapping.
	if _, ok := mustSearch(t, b, "a"); !ok {
		t.Fatal("expected to find a before sort")
	}

	err = within(t, 5*time.Second, func() error { return b.Sort(2) })
	if err != nil {
		t.Fatal(err)
	}

	got, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	// The last line had no separator; it must not be glued to the next one.
	if want := "a 1\nb 2\nc 3\n"; string(got) != want {
		t.Fatalf("sorted = %q, want %q", got, want)
	}

	info, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0640 {
		t.Fatalf("mode = %v, want 0640", info.Mode().Perm())
	}

	entries, err := os.ReadDir(filepath.Dir(p))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("temporary files left behind: %v", entries)
	}

	// Searching after Sort must see the new file.
	for _, k := range []string{"a", "b", "c"} {
		if _, ok := mustSearch(t, b, k); !ok {
			t.Fatalf("expected to find %s after sort", k)
		}
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSortLarge(t *testing.T) {
	const n = 5000
	keys := make([]int, n)
	for i := range keys {
		keys[i] = i
	}
	rand.New(rand.NewSource(1)).Shuffle(n, func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })

	var buf strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&buf, "%d v%d\n", k, k)
	}
	p := writeFile(t, buf.String())

	b := NewBSBF(WithPath(p), WithCacheLevel(-1))
	defer b.Close()
	err := within(t, 30*time.Second, func() error { return b.Sort(97) })
	if err != nil {
		t.Fatal(err)
	}

	got, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(string(got), "\n"), "\n")
	if len(lines) != n {
		t.Fatalf("got %d lines, want %d", len(lines), n)
	}
	if !slices.IsSortedFunc(lines, func(a, b string) int {
		ka, _, _ := strings.Cut(a, " ")
		kb, _, _ := strings.Cut(b, " ")
		return Compare([]byte(ka), []byte(kb))
	}) {
		t.Fatal("output is not sorted")
	}

	for i := 0; i < n; i += 7 {
		v, ok := mustSearch(t, b, strconv.Itoa(i))
		if !ok || v != "v"+strconv.Itoa(i) {
			t.Fatalf("search %d = %q, %v", i, v, ok)
		}
	}
}

func TestSortEmptyFile(t *testing.T) {
	p := writeFile(t, "")
	b := NewBSBF(WithPath(p))
	err := within(t, 5*time.Second, func() error { return b.Sort(10) })
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := mustSearch(t, b, "a"); ok {
		t.Fatal("expected nothing in empty file")
	}
}

func TestSortStaticData(t *testing.T) {
	err := NewBSBF(WithData([]byte("b\na\n"))).Sort(10)
	if err != ErrNoPath {
		t.Fatalf("err = %v, want ErrNoPath", err)
	}
}

func TestReload(t *testing.T) {
	p := writeFile(t, "a 1\n")
	b := NewBSBF(WithPath(p), WithCacheLevel(-1))
	defer b.Close()
	if v, ok := mustSearch(t, b, "a"); !ok || v != "1" {
		t.Fatalf("got %q, %v", v, ok)
	}

	err := os.WriteFile(p+".new", []byte("a 2\nb 3\n"), 0644)
	if err != nil {
		t.Fatal(err)
	}
	err = os.Rename(p+".new", p)
	if err != nil {
		t.Fatal(err)
	}

	err = within(t, 5*time.Second, b.Reload)
	if err != nil {
		t.Fatal(err)
	}
	// The cache must not serve entries from the old mapping.
	if v, ok := mustSearch(t, b, "a"); !ok || v != "2" {
		t.Fatalf("after reload got %q, %v", v, ok)
	}
	if v, ok := mustSearch(t, b, "b"); !ok || v != "3" {
		t.Fatalf("after reload got %q, %v", v, ok)
	}
}

func TestCloseThenSearch(t *testing.T) {
	p := writeFile(t, "a 1\nb 2\n")
	b := NewBSBF(WithPath(p))
	if _, ok := mustSearch(t, b, "b"); !ok {
		t.Fatal("expected b")
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	// Must map the file again instead of touching unmapped memory.
	if v, ok := mustSearch(t, b, "b"); !ok || v != "2" {
		t.Fatalf("got %q, %v", v, ok)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestEmptyFile(t *testing.T) {
	b := NewBSBF(WithPath(writeFile(t, "")))
	defer b.Close()
	if _, ok := mustSearch(t, b, "a"); ok {
		t.Fatal("expected nothing")
	}
	if _, ok := b.First(); ok {
		t.Fatal("expected no first line")
	}
	if _, ok := b.Last(); ok {
		t.Fatal("expected no last line")
	}
}

func TestFirstLastFromFile(t *testing.T) {
	b := NewBSBF(WithPath(writeFile(t, "a 1\nb 2\n")))
	defer b.Close()
	first, ok := b.First()
	if !ok || string(first.Key()) != "a" {
		t.Fatal("expected first line a")
	}
	last, ok := b.Last()
	if !ok || string(last.Key()) != "b" {
		t.Fatal("expected last line b")
	}
}

func TestLongLines(t *testing.T) {
	long := strings.Repeat("x", 3000)
	var buf strings.Builder
	// A short line followed by long ones: walking back from inside a long
	// line clamps the last chunk at offset 0, which used to yield a
	// negative line start.
	buf.WriteString("0 short\n")
	for i := 0; i < 20; i++ {
		fmt.Fprintf(&buf, "%02d %s%d\n", i, long, i)
	}
	data := []byte(buf.String())

	for _, bufSize := range []int64{1, 7, 2048} {
		b := NewBSBF(WithData(data), WithBufSize(bufSize))
		for i := 0; i < 20; i++ {
			v, ok := mustSearch(t, b, fmt.Sprintf("%02d", i))
			if !ok || v != long+strconv.Itoa(i) {
				t.Fatalf("bufSize %d: search %02d failed (ok=%v)", bufSize, i, ok)
			}
		}
	}

	// Every offset must resolve to the line containing it.
	for off := int64(0); off < int64(len(data)); off += 97 {
		begin, end, content := seekLine(data, 2048, lineSep, off)
		if begin > off || end <= off {
			t.Fatalf("off %d: got line [%d, %d)", off, begin, end)
		}
		if begin != 0 && data[begin-1] != '\n' {
			t.Fatalf("off %d: begin %d is not a line start", off, begin)
		}
		if !bytes.Equal(content, data[begin:end-1]) {
			t.Fatalf("off %d: content mismatch", off)
		}
	}
}

func TestMultiByteSeparator(t *testing.T) {
	sep := []byte("\r\n")
	var buf bytes.Buffer
	for i := 0; i < 50; i++ {
		fmt.Fprintf(&buf, "%03d v%d\r\n", i, i)
	}
	data := buf.Bytes()

	// Small, odd buffer sizes put separators across chunk boundaries.
	for _, bufSize := range []int64{1, 2, 3, 5, 2048} {
		b := NewBSBF(WithData(data), WithLineSep(sep), WithBufSize(bufSize))
		for i := 0; i < 50; i++ {
			v, ok := mustSearch(t, b, fmt.Sprintf("%03d", i))
			if !ok || v != "v"+strconv.Itoa(i) {
				t.Fatalf("bufSize %d: search %03d = %q, %v", bufSize, i, v, ok)
			}
		}
	}

	// An offset on the '\n' of "\r\n" belongs to the line it terminates.
	off := int64(bytes.Index(data, sep)) + 1
	begin, end, content := seekLine(data, 2, sep, off)
	if begin != 0 || end != off+1 || string(content) != "000 v0" {
		t.Fatalf("got [%d, %d) %q", begin, end, content)
	}
}

func TestEmptyLineSeparator(t *testing.T) {
	b := NewBSBF(WithData([]byte("a 1")), WithLineSep(nil))
	err := within(t, 5*time.Second, func() error {
		_, _, err := b.Search([]byte("a"))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestIteratorRoundTrip(t *testing.T) {
	for _, data := range []string{"a 1\nb 2\nc 3\n", "a 1\nb 2\nc 3"} {
		b := NewBSBF(WithData([]byte(data)))

		last, ok := b.Last()
		if !ok || string(last.Key()) != "c" || string(last.Value()) != "3" {
			t.Fatalf("%q: Last = %q %q", data, last.Key(), last.Value())
		}

		prev, ok := last.Previous()
		if !ok || string(prev.Key()) != "b" {
			t.Fatalf("%q: Previous = %q", data, prev.Key())
		}
		search, _, _ := b.Search([]byte("b"))
		if prev.Range() != search.Range() {
			t.Fatalf("%q: Previous range %v != Search range %v", data, prev.Range(), search.Range())
		}

		next, ok := prev.Next()
		if !ok || string(next.Key()) != "c" {
			t.Fatalf("%q: Previous then Next = %q", data, next.Key())
		}
		if next.Range() != last.Range() {
			t.Fatalf("%q: Next range %v != Last range %v", data, next.Range(), last.Range())
		}

		// Walk forward and backward over everything.
		var fwd, bwd []string
		for it, ok := b.First(); ok; it, ok = it.Next() {
			fwd = append(fwd, string(it.Key()))
		}
		for it, ok := b.Last(); ok; it, ok = it.Previous() {
			bwd = append(bwd, string(it.Key()))
		}
		slices.Reverse(bwd)
		if !slices.Equal(fwd, []string{"a", "b", "c"}) || !slices.Equal(fwd, bwd) {
			t.Fatalf("%q: forward %v, backward %v", data, fwd, bwd)
		}
	}
}

func TestSearchEmptyLines(t *testing.T) {
	// Lines whose key compares smaller must not be skipped by the search.
	data := []byte("\n\na 1\nb 2\n")
	b := NewBSBF(WithData(data))
	for _, k := range []string{"a", "b"} {
		if _, ok := mustSearch(t, b, k); !ok {
			t.Fatalf("expected %s", k)
		}
	}
}

func TestSearchDuplicatesReturnsFirst(t *testing.T) {
	var buf strings.Builder
	want := map[string][]string{}
	for i := 0; i < 30; i++ {
		k := fmt.Sprintf("%02d", i)
		for d := 0; d <= i%5; d++ {
			v := fmt.Sprintf("%s-%d", k, d)
			want[k] = append(want[k], v)
			fmt.Fprintf(&buf, "%s %s\n", k, v)
		}
	}
	data := []byte(buf.String())

	for _, cacheLevel := range []int{0, 3, -1} {
		b := NewBSBF(WithData(data), WithCacheLevel(cacheLevel))
		// Twice, so the second round is served from the cache.
		for round := 0; round < 2; round++ {
			for k, vs := range want {
				iter, ok, err := b.Search([]byte(k))
				if err != nil || !ok {
					t.Fatalf("search %s: %v %v", k, ok, err)
				}
				var got []string
				for ; ok && string(iter.Key()) == k; iter, ok = iter.Next() {
					got = append(got, string(iter.Value()))
				}
				if !slices.Equal(got, vs) {
					t.Fatalf("cache %d: %s = %v, want %v", cacheLevel, k, got, vs)
				}
			}
		}
		if _, ok := mustSearch(t, b, "99"); ok {
			t.Fatal("unexpected hit")
		}
	}
}

func TestIteratorInvalidatedByReload(t *testing.T) {
	b := NewBSBF(WithPath(writeFile(t, "a 1\nb 2\n")))
	defer b.Close()
	iter, ok, err := b.Search([]byte("a"))
	if err != nil || !ok {
		t.Fatal("expected a")
	}
	if err := b.Reload(); err != nil {
		t.Fatal(err)
	}
	if _, ok := iter.Next(); ok {
		t.Fatal("Next on a stale iterator must report false")
	}
	if _, ok := iter.Previous(); ok {
		t.Fatal("Previous on a stale iterator must report false")
	}
}

func TestConcurrentSearchReloadSort(t *testing.T) {
	var buf strings.Builder
	for i := 999; i >= 0; i-- {
		fmt.Fprintf(&buf, "%d v%d\n", i, i)
	}
	p := writeFile(t, buf.String())
	b := NewBSBF(WithPath(p), WithCacheLevel(-1))
	defer b.Close()
	if err := b.Sort(100); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	errs := make(chan error, 8)
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for n := g; ; n += 4 {
				select {
				case <-stop:
					return
				default:
				}
				k := strconv.Itoa(n % 1000)
				iter, ok, err := b.Search([]byte(k))
				if err != nil {
					errs <- err
					return
				}
				if !ok {
					errs <- fmt.Errorf("key %s not found", k)
					return
				}
				// May be invalidated concurrently; must not crash, and
				// the line already found must stay readable.
				if v := iter.Value(); string(v) != "v"+k {
					errs <- fmt.Errorf("key %s: value %q", k, v)
					return
				}
				if next, ok := iter.Next(); ok {
					next.Key()
				}
				iter.Previous()
			}
		}(g)
	}

	for i := 0; i < 20; i++ {
		var err error
		if i%2 == 0 {
			err = b.Reload()
		} else {
			err = b.Sort(100)
		}
		if err != nil {
			t.Fatal(err)
		}
		b.First()
		b.Last()
	}
	close(stop)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

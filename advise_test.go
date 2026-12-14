package bsbf

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// TestReadAheadAcrossWindows scans a file spanning several readahead windows
// forwards and backwards, then sorts it, with a trimmed header so that data
// does not start on a page: it checks that access advice never reaches out
// of the mapping and changes no result.
func TestReadAheadAcrossWindows(t *testing.T) {
	for _, random := range []bool{false, true} {
		t.Run(fmt.Sprintf("random=%v", random), func(t *testing.T) {
			testReadAheadAcrossWindows(t, random)
		})
	}
}

func testReadAheadAcrossWindows(t *testing.T, random bool) {
	const header = "# header of odd length\n"
	var buf bytes.Buffer
	buf.WriteString(header)
	n := 0
	for buf.Len() < 3*readAheadWindow+1234 {
		fmt.Fprintf(&buf, "%08d %s\n", n, bytes.Repeat([]byte{'v'}, n%97))
		n++
	}
	path := filepath.Join(t.TempDir(), "data")
	if err := os.WriteFile(path, buf.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}

	b := NewBSBF(
		WithPath(path),
		WithTrimFunc(func(a []byte) []byte { return a[len(header):] }),
		WithRandomAccess(random),
	)
	defer b.Close()

	count := 0
	err := b.Range(nil, nil, func(it *Iterator) bool {
		if want := fmt.Sprintf("%08d", count); string(it.Key()) != want {
			t.Fatalf("line %d: key %q, want %q", count, it.Key(), want)
		}
		count++
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	if count != n {
		t.Fatalf("Range saw %d lines, want %d", count, n)
	}

	it, ok := b.Last()
	for i := n - 1; i >= 0; i-- {
		if !ok {
			t.Fatalf("Previous stopped at line %d", i)
		}
		if want := fmt.Sprintf("%08d", i); string(it.Key()) != want {
			t.Fatalf("line %d: key %q, want %q", i, it.Key(), want)
		}
		it, ok = it.Previous()
	}

	err = b.Prefix([]byte("0000"), func(*Iterator) bool { return true })
	if err != nil {
		t.Fatal(err)
	}

	// Already sorted: sorting, by every path, keeps the file as it is.
	for _, chunk := range []int{n, 1000} {
		if err := b.Sort(chunk); err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, buf.Bytes()) {
			t.Fatalf("chunk %d: sort changed a sorted file", chunk)
		}
	}
}

// TestRandomAccessSearch checks searches on a file advised as read at random.
func TestRandomAccessSearch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data")
	var buf bytes.Buffer
	for i := 0; i < 50000; i++ {
		fmt.Fprintf(&buf, "%d v%d\n", i, i)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	b := NewBSBF(WithPath(path), WithRandomAccess(true))
	defer b.Close()
	for i := 0; i < 50000; i += 7 {
		it, ok, err := b.Search([]byte(fmt.Sprint(i)))
		if err != nil || !ok {
			t.Fatalf("%d: ok %v, err %v", i, ok, err)
		}
		if want := fmt.Sprintf("v%d", i); string(it.Value()) != want {
			t.Fatalf("%d: value %q, want %q", i, it.Value(), want)
		}
	}
}

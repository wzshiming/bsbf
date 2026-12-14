package bsbf

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// TestSortSourceMatchesStableSort checks sortSource against an in-memory
// stable sort, across chunk sizes that take the single-chunk path, a few
// runs, and more runs than one merge takes (several merge passes).
func TestSortSourceMatchesStableSort(t *testing.T) {
	const n = 1000
	rng := rand.New(rand.NewSource(1))
	keySep := KeySeparator([]byte(" "))
	for _, sep := range []string{"\n", "\r\n"} {
		for _, trailing := range []bool{true, false} {
			// Few distinct keys, so stability across runs matters; the
			// value records the original position.
			lines := make([][]byte, n)
			for i := range lines {
				lines[i] = []byte(fmt.Sprintf("%d v%d", rng.Intn(50), i))
			}
			data := bytes.Join(lines, []byte(sep))
			if trailing {
				data = append(data, sep...)
			}

			want := slices.Clone(lines)
			slices.SortStableFunc(want, func(a, b []byte) int {
				ka, _ := keySep(a)
				kb, _ := keySep(b)
				return Compare(ka, kb)
			})
			wantOut := append(bytes.Join(want, []byte(sep)), sep...)

			for _, chunk := range []int{1, 3, 7, 100, n - 1, n, n + 1, 10 * n} {
				out := filepath.Join(t.TempDir(), "out")
				err := sortSource(out, data, []byte(sep), chunk, keySep, Compare, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				got, err := os.ReadFile(out)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, wantOut) {
					t.Fatalf("sep %q trailing %v chunk %d: output differs", sep, trailing, chunk)
				}
				// No run files may be left behind.
				left, _ := filepath.Glob(out + ".run.*")
				if len(left) != 0 {
					t.Fatalf("chunk %d: run files left: %v", chunk, left)
				}
			}
		}
	}
}

// TestSortSourceKeepsTrimmedPartsAcrossRuns checks prefix and suffix
// handling when the lines go through runs.
func TestSortSourceKeepsTrimmedPartsAcrossRuns(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out")
	data := []byte("c 3\nb 2\na 1")
	err := sortSource(out, data, []byte("\n"), 1, KeySeparator([]byte(" ")), Compare, []byte("#h\n"), []byte(" #f"))
	if err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(out)
	if want := "#h\na 1\nb 2\nc 3 #f"; string(got) != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

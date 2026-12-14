package bsbf

import (
	"bytes"
	"errors"
	"os"
	"strings"
	"testing"
)

func TestKeyValueAfterClose(t *testing.T) {
	b := NewBSBF(WithPath(writeFile(t, "a 1\nb 2\n")))
	found, ok, err := b.Search([]byte("a"))
	if err != nil || !ok {
		t.Fatal("expected a")
	}
	// next is split lazily, so its first Key call reads the mapping.
	next, ok := found.Next()
	if !ok {
		t.Fatal("expected b")
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	for _, it := range []*Iterator{found, next} {
		if k, v := it.Key(), it.Value(); k != nil || v != nil {
			t.Fatalf("after Close got %q %q, want nil", k, v)
		}
	}
	// The BSBF reloads on demand.
	if _, ok := mustSearch(t, b, "b"); !ok {
		t.Fatal("expected b after reopening")
	}
	b.Close()
}

func TestKeyValueSurviveReloadAndSort(t *testing.T) {
	p := writeFile(t, "a 1\nb 2\n")
	b := NewBSBF(WithPath(p))
	defer b.Close()
	found, _, _ := b.Search([]byte("a"))
	next, _ := found.Next()
	val := found.Value()

	if err := b.Reload(); err != nil {
		t.Fatal(err)
	}
	// Replace the file, as editing it in place would change the mapping.
	tmp := writeFile(t, "c 3\nb 9\n")
	if err := os.Rename(tmp, p); err != nil {
		t.Fatal(err)
	}
	if err := b.Reload(); err != nil {
		t.Fatal(err)
	}
	if err := b.Sort(10); err != nil {
		t.Fatal(err)
	}
	// Old data stays readable, though the iterators no longer move.
	if string(val) != "1" || string(found.Value()) != "1" {
		t.Fatalf("value = %q, %q", val, found.Value())
	}
	if string(next.Key()) != "b" || string(next.Value()) != "2" {
		t.Fatalf("next = %q %q", next.Key(), next.Value())
	}
	if _, ok := found.Next(); ok {
		t.Fatal("stale iterator must not move")
	}
	if got, ok := mustSearch(t, b, "b"); !ok || got != "9" {
		t.Fatalf("b = %v, %v", got, ok)
	}
}

func TestSortKeepsTrimmedParts(t *testing.T) {
	dropHeader := func(d []byte) []byte {
		if i := bytes.IndexByte(d, '\n'); i >= 0 && bytes.HasPrefix(d, []byte("#")) {
			return d[i+1:]
		}
		return d
	}
	dropFooter := func(d []byte) []byte {
		if i := bytes.LastIndex(d, []byte("#")); i >= 0 {
			return d[:i]
		}
		return d
	}
	trimSpace := func(d []byte) []byte { return bytes.TrimSpace(d) }

	tests := []struct {
		name string
		trim TrimFunc
		in   string
		want string
	}{
		{"header", dropHeader, "#header\nb 2\na 1\n", "#header\na 1\nb 2\n"},
		{"header unterminated", dropHeader, "#header\nb 2\na 1", "#header\na 1\nb 2\n"},
		{"footer", dropFooter, "b 2\na 1\n#footer", "a 1\nb 2\n#footer"},
		{"space", trimSpace, "\n\n b 2\na 1 \n\n", "\n\n a 1\nb 2 \n\n"},
		{"all trimmed", trimSpace, " \n\n ", " \n\n "},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := writeFile(t, tt.in)
			b := NewBSBF(WithPath(p), WithTrimFunc(tt.trim))
			defer b.Close()
			if err := b.Sort(1); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestSortRejectsCopyingTrim(t *testing.T) {
	const in = "b 2\na 1\n"
	p := writeFile(t, in)
	b := NewBSBF(WithPath(p), WithTrimFunc(bytes.Clone))
	defer b.Close()
	if err := b.Sort(10); !errors.Is(err, ErrTrimNotSubslice) {
		t.Fatalf("err = %v, want ErrTrimNotSubslice", err)
	}
	got, _ := os.ReadFile(p)
	if string(got) != in {
		t.Fatalf("file changed to %q", got)
	}
}

// TestSearchValueFromCache checks values of lines found through cached
// nodes, which keep no value and split the line again on a hit.
func TestSearchValueFromCache(t *testing.T) {
	for _, sep := range []string{"\n", "\r\n", "||"} {
		lines := []string{"a 1", "b 2 two", "c", "d 4"}
		for _, trailing := range []bool{false, true} {
			data := strings.Join(lines, sep)
			if trailing {
				data += sep
			}
			for _, level := range []int{0, 2, -1} {
				b := NewBSBF(WithData([]byte(data)), WithLineSep([]byte(sep)), WithCacheLevel(level))
				// Twice, so the second round is served from the cache.
				for round := 0; round < 2; round++ {
					for _, want := range [][2]string{{"a", "1"}, {"b", "2 two"}, {"c", ""}, {"d", "4"}} {
						iter, ok, err := b.Search([]byte(want[0]))
						if err != nil || !ok {
							t.Fatalf("sep %q level %d: %s not found (%v)", sep, level, want[0], err)
						}
						if got := string(iter.Value()); got != want[1] {
							t.Fatalf("sep %q trailing %v level %d round %d: %s = %q, want %q", sep, trailing, level, round, want[0], got, want[1])
						}
					}
				}
			}
		}
	}
}

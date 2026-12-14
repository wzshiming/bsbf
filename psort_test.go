package bsbf

import (
	"cmp"
	"math/rand"
	"runtime"
	"slices"
	"testing"
)

func TestParallelSortFunc(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))

	type item struct{ key, pos int }
	byKeyPos := func(a, b item) int {
		if c := cmp.Compare(a.key, b.key); c != 0 {
			return c
		}
		return cmp.Compare(a.pos, b.pos)
	}
	rng := rand.New(rand.NewSource(3))
	inputs := map[string]func(i, n int) int{
		"random":   func(i, n int) int { return rng.Int() },
		"fewKeys":  func(i, n int) int { return rng.Intn(3) },
		"equal":    func(i, n int) int { return 0 },
		"sorted":   func(i, n int) int { return i },
		"reversed": func(i, n int) int { return n - i },
		"sawtooth": func(i, n int) int { return i % 1000 },
		"organ":    func(i, n int) int { return min(i, n-i) },
	}
	for name, gen := range inputs {
		for _, n := range []int{0, 1, 9, parallelSortMin, 2*parallelSortMin + 1, 100000} {
			x := make([]item, n)
			for i := range x {
				x[i] = item{gen(i, n), i}
			}
			want := slices.Clone(x)
			slices.SortFunc(want, byKeyPos)
			parallelSortFunc(x, byKeyPos)
			if !slices.Equal(x, want) {
				t.Fatalf("%s n=%d: not sorted", name, n)
			}
		}
	}
}

func TestPartition(t *testing.T) {
	rng := rand.New(rand.NewSource(4))
	for range 1000 {
		n := 9 + rng.Intn(100)
		x := make([]int, n)
		for i := range x {
			x[i] = rng.Intn(1 + rng.Intn(n))
		}
		sorted := slices.Clone(x)
		slices.Sort(sorted)
		p := partition(x, cmp.Compare[int])
		for i, v := range x {
			if (i < p && v > x[p]) || (i > p && v < x[p]) {
				t.Fatalf("%v: not partitioned around index %d", x, p)
			}
		}
		got := slices.Clone(x)
		slices.Sort(got)
		if !slices.Equal(got, sorted) {
			t.Fatalf("%v: elements changed", x)
		}
	}
}

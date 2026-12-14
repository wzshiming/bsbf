package bsbf

import (
	"math/bits"
	"runtime"
	"slices"
	"sync"
)

// parallelSortMin is the smallest slice that is split further for parallel
// sorting; smaller ones are sorted by a single goroutine.
const parallelSortMin = 1 << 12

// parallelSortFunc sorts x like slices.SortFunc, using up to GOMAXPROCS
// goroutines. It sorts in place: like slices.SortFunc it needs no memory
// proportional to len(x). It is not stable, so cmp should be a total order
// to get a deterministic result.
//
// It partitions x quicksort-style, handing one side of each partition to a
// new goroutine, until there are a few pieces per CPU; each piece is then
// sorted with slices.SortFunc.
func parallelSortFunc[E any](x []E, cmp func(a, b E) int) {
	procs := runtime.GOMAXPROCS(0)
	if procs < 2 || len(x) < 2*parallelSortMin {
		slices.SortFunc(x, cmp)
		return
	}
	// About 4 pieces per CPU, which evens out unbalanced partitions.
	depth := bits.Len(uint(procs)) + 2
	var wg sync.WaitGroup
	psort(x, cmp, depth, &wg)
	wg.Wait()
}

func psort[E any](x []E, cmp func(a, b E) int, depth int, wg *sync.WaitGroup) {
	for ; depth > 0 && len(x) >= parallelSortMin; depth-- {
		p := partition(x, cmp)
		left := x[:p]
		wg.Add(1)
		go func(depth int) {
			defer wg.Done()
			psort(left, cmp, depth, wg)
		}(depth - 1)
		x = x[p+1:]
	}
	slices.SortFunc(x, cmp)
}

// partition reorders x around a pivot and returns the pivot's index: every
// element before it is not greater, and every element after it not less.
// len(x) must be at least 9.
func partition[E any](x []E, cmp func(a, b E) int) int {
	n := len(x)
	// Ninther: the median of three medians of three, spread over x, is a
	// good pivot for sorted, reversed and random inputs alike.
	s := n / 8
	m := median3(x, cmp,
		median3(x, cmp, 0, s, 2*s),
		median3(x, cmp, n/2-s, n/2, n/2+s),
		median3(x, cmp, n-1-2*s, n-1-s, n-1),
	)
	x[0], x[m] = x[m], x[0]
	pivot := x[0]

	// Hoare partition. Stopping on elements equal to the pivot on both
	// sides keeps runs of equal elements balanced.
	i, j := 1, n-1
	for {
		for i <= j && cmp(x[i], pivot) < 0 {
			i++
		}
		for i <= j && cmp(x[j], pivot) > 0 {
			j--
		}
		if i >= j {
			break
		}
		x[i], x[j] = x[j], x[i]
		i++
		j--
	}
	x[0], x[j] = x[j], x[0]
	return j
}

// median3 returns whichever of the indices a, b and c holds the median.
func median3[E any](x []E, cmp func(a, b E) int, a, b, c int) int {
	if cmp(x[b], x[a]) < 0 {
		a, b = b, a
	}
	// Now x[a] <= x[b].
	if cmp(x[c], x[b]) >= 0 {
		return b
	}
	if cmp(x[c], x[a]) <= 0 {
		return a
	}
	return c
}

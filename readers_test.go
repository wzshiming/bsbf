package bsbf

import (
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestConcurrentSearchClose closes and reloads while searches and iterators
// run. Searches must never read a mapping Close has unmapped: that would
// crash the process with SIGSEGV.
func TestConcurrentSearchClose(t *testing.T) {
	var buf strings.Builder
	for i := 0; i < 2000; i++ {
		fmt.Fprintf(&buf, "%d v%d\n", i, i)
	}
	b := NewBSBF(WithPath(writeFile(t, buf.String())), WithCacheLevel(-1))
	defer b.Close()

	var (
		stop    atomic.Bool
		wg      sync.WaitGroup
		lookups atomic.Int64
	)
	errs := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for n := g; !stop.Load(); n += 8 {
				k := strconv.Itoa(n % 2000)
				iter, ok, err := b.Search([]byte(k))
				if err != nil {
					errs <- err
					return
				}
				if !ok {
					errs <- fmt.Errorf("key %s not found", k)
					return
				}
				lookups.Add(1)
				// The returned slices may be unmapped by a concurrent
				// Close, so only use operations that read under
				// registration: Next, Previous, and the lazy key split.
				if next, ok := iter.Next(); ok {
					_ = len(next.Key())
				}
				iter.Previous()
				b.First()
				b.Last()
			}
		}(g)
	}

	// Let the readers get going, even on a single CPU.
	for lookups.Load() < 100 && len(errs) == 0 {
		runtime.Gosched()
	}
	// Run for a while rather than a number of rounds, so Close overlaps
	// with searches however fast either side is.
	deadline := time.Now().Add(200 * time.Millisecond)
	for i := 0; time.Now().Before(deadline); i++ {
		var err error
		if i%3 == 0 {
			err = b.Reload()
		} else {
			err = b.Close()
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	stop.Store(true)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if lookups.Load() == 0 {
		t.Fatal("no lookups ran")
	}
}

// TestCloseWaitsForReaders checks that Close blocks while a reader is
// registered and returns once it leaves.
func TestCloseWaitsForReaders(t *testing.T) {
	b := NewBSBF(WithPath(writeFile(t, "a 1\n")))
	st, c, err := b.acquire()
	if err != nil || st == nil {
		t.Fatal(err)
	}

	done := make(chan error)
	go func() { done <- b.Close() }()
	for !st.m.released.Load() {
		runtime.Gosched()
		// Wait until Close is past marking, i.e. about to wait for us.
	}
	select {
	case err := <-done:
		t.Fatalf("Close returned %v while a reader was registered", err)
	default:
	}
	// The mapping is still readable while we are registered.
	if string(st.data) != "a 1\n" {
		t.Fatalf("data = %q", st.data)
	}
	b.rd.leave(c)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

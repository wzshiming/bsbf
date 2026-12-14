package bsbf

import (
	"runtime"
	"sync/atomic"
	"time"
	"unsafe"
)

// readerShards is the number of reader counters per epoch. Readers spread
// over them so they rarely share a cache line.
const (
	readerShardBits = 6
	readerShards    = 1 << readerShardBits
)

// paddedCounter fills a cache line, so neighbouring counters do not
// contend.
type paddedCounter struct {
	n atomic.Int64
	_ [56]byte
}

// readers tracks readers of the file mappings without a shared lock, so
// that Close can wait for them to finish before unmapping.
//
// A reader registers in a counter of the current epoch, then checks that
// the epoch has not moved meanwhile, and only then loads the state it reads.
// To free memory, a writer first unpublishes it (stores the new state and
// marks old mappings released), then flips the epoch and waits for the old
// epoch's counters to drain. Any reader that could have loaded the
// unpublished state registered in the old epoch before the flip, so it is
// waited for; any later reader sees the new state or the released mark.
type readers struct {
	epoch atomic.Uint32
	// The padding keeps the counters off the cache lines of epoch and of
	// the fields around readers, which every reader loads.
	_      [64]byte
	counts [2][readerShards]paddedCounter
	_      [64]byte
}

// enter registers a reader and returns the counter to pass to leave.
func (r *readers) enter() *atomic.Int64 {
	shard := readerShard()
	for {
		e := r.epoch.Load()
		c := &r.counts[e&1][shard].n
		c.Add(1)
		if r.epoch.Load() == e {
			return c
		}
		// A writer flipped the epoch meanwhile and may not wait for us.
		c.Add(-1)
	}
}

// readerShard picks a counter from the address of the calling goroutine's
// stack: a goroutine keeps using the same counter, so its cache line stays
// on that goroutine's CPU, while different goroutines spread out. Stacks
// can move, which only changes the shard, never correctness.
func readerShard() uint32 {
	var marker byte
	addr := uint64(uintptr(unsafe.Pointer(&marker)))
	// Stacks are at least 2 KiB apart; Fibonacci-hash the rest.
	return uint32(((addr >> 11) * 0x9E3779B97F4A7C15) >> (64 - readerShardBits))
}

// leave unregisters a reader. A nil c, for static data, is a no-op.
func (r *readers) leave(c *atomic.Int64) {
	if c != nil {
		c.Add(-1)
	}
}

// wait returns once every reader registered before the call has left.
// Calls must not overlap: they are serialized by the BSBF's write mutex.
func (r *readers) wait() {
	old := r.epoch.Add(1) - 1
	counts := &r.counts[old&1]
	for i := range counts {
		for spins := 0; counts[i].n.Load() != 0; spins++ {
			if spins < 100 {
				runtime.Gosched()
			} else {
				time.Sleep(10 * time.Microsecond)
			}
		}
	}
}

package bsbf

import (
	"runtime"
	"sync/atomic"
	"time"
	"unsafe"
)

// maxReaderShardBits bounds the number of reader counters per epoch.
// Readers spread over them so they rarely share a cache line.
const maxReaderShardBits = 6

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
	// shardBits is log2 of the number of counters per epoch.
	shardBits uint32
	// counts holds both epochs' counters: epoch e uses the half e&1. Its
	// first and last elements are padding, keeping the counters off the
	// cache lines of the fields around it, which every reader loads.
	counts []paddedCounter
}

// init allocates the counters: about 8 per CPU, so that goroutines rarely
// share one, but no more than useful.
func (r *readers) init() {
	bits := uint32(2)
	for bits < maxReaderShardBits && 1<<bits < 8*runtime.GOMAXPROCS(0) {
		bits++
	}
	r.shardBits = bits
	r.counts = make([]paddedCounter, 2<<bits+2)
}

// counter returns the counter of shard in epoch e.
func (r *readers) counter(e, shard uint32) *atomic.Int64 {
	return &r.counts[1+(e&1)<<r.shardBits+shard].n
}

// enter registers a reader and returns the counter to pass to leave.
func (r *readers) enter() *atomic.Int64 {
	shard := readerShard(r.shardBits)
	for {
		e := r.epoch.Load()
		c := r.counter(e, shard)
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
func readerShard(bits uint32) uint32 {
	var marker byte
	addr := uint64(uintptr(unsafe.Pointer(&marker)))
	// Stacks are at least 2 KiB apart; Fibonacci-hash the rest.
	return uint32(((addr >> 11) * 0x9E3779B97F4A7C15) >> (64 - bits))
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
	for shard := uint32(0); shard < 1<<r.shardBits; shard++ {
		c := r.counter(old, shard)
		for spins := 0; c.Load() != 0; spins++ {
			if spins < 100 {
				runtime.Gosched()
			} else {
				time.Sleep(10 * time.Microsecond)
			}
		}
	}
}

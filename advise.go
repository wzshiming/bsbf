package bsbf

// readAheadWindow is how far ahead sequential readers ask the kernel to read.
//
// With WithRandomAccess the mapping is advised as read at random, which
// suits binary search: a probe faults in one page rather than the pages
// around it. That also turns off the kernel's readahead for sequential reads,
// so readers going through lines in order ask for it themselves, a window at
// a time: when they enter a window they request the one after it.
const readAheadWindow = 256 * 1024

// willNeed asks the kernel to read st.data[begin:end] in the background. It
// does nothing unless st is a file mapping advised as read at random. The
// caller must be registered as a reader.
func (st *state) willNeed(begin, end int64) {
	if st.adv == nil {
		return
	}
	begin = max(begin, 0)
	end = min(end, int64(len(st.data)))
	if begin >= end {
		return
	}
	adviseWillNeed(st.adv, st.advOff+begin, st.advOff+end)
}

// readAheadFrom is called when a sequential read starts at off: it requests
// the rest of off's window and the next one.
func (st *state) readAheadFrom(off int64) {
	w := off / readAheadWindow
	st.willNeed(off, (w+2)*readAheadWindow)
}

// readAhead is called when a sequential read moves from prev to cur, in
// either direction: on entering a new window it requests the next one in
// that direction.
func (st *state) readAhead(prev, cur int64) {
	wp, wc := prev/readAheadWindow, cur/readAheadWindow
	switch {
	case wc > wp:
		st.willNeed((wc+1)*readAheadWindow, (wc+2)*readAheadWindow)
	case wc < wp:
		st.willNeed((wc-1)*readAheadWindow, wc*readAheadWindow)
	}
}

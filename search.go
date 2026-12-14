package bsbf

import (
	"bytes"
	"sync/atomic"
)

// searchCacheItem is a node of the cached bisection tree. The bisection is
// deterministic, so the probe reached by a given path of left/right moves
// always lands on the same line; children are filled lock-free.
//
// Nodes hold no value: only the line found needs one, so search splits
// that line again rather than keeping a value for every node.
type searchCacheItem struct {
	Range Range
	Key   []byte

	left  atomic.Pointer[searchCacheItem]
	right atomic.Pointer[searchCacheItem]
}

// seek returns the first line of st whose key is not less than key, with
// its key and value; if exact, only a line whose key equals key. On sorted
// data both are the same line when it exists; an exact seek also finds
// lines the bisection happens to pass in unsorted data. The caller must be
// registered as a reader.
func (b *BSBF) seek(st *state, key []byte, exact bool) (Range, []byte, []byte, bool) {
	data := st.data
	i, j := int64(0), int64(len(data))

	var slot *atomic.Pointer[searchCacheItem]
	if b.cacheLevel != 0 {
		slot = &st.cacheRoot
	}

	var (
		found *searchCacheItem
		c     *searchCacheItem
	)
	for level := 0; i < j; level++ {
		off := int64(uint64(i+j) >> 1)

		c = nil
		if slot != nil {
			c = slot.Load()
		}

		if c == nil {
			begin, end, content := seekLine(data, b.bufSize, b.lineSep, off)
			k, _ := b.keySepFunc(content)
			c = &searchCacheItem{
				Range: Range{
					Begin: begin,
					End:   end,
				},
				Key: k,
			}

			if slot != nil && (b.cacheLevel < 0 || level < b.cacheLevel) {
				if !slot.CompareAndSwap(nil, c) {
					c = slot.Load()
				}
			} else {
				// Not cached, so neither are its descendants.
				slot = nil
			}
		}

		cmp := b.cmpFunc(key, c.Key)
		if cmp > 0 {
			i = c.Range.End
			if slot != nil {
				slot = &c.right
			}
		} else {
			// c is a candidate; keep looking left for an earlier one.
			if !exact || cmp == 0 {
				found = c
			}
			j = c.Range.Begin
			if slot != nil {
				slot = &c.left
			}
		}
	}
	if found == nil {
		return Range{}, nil, nil, false
	}
	r := found.Range
	contentEnd := r.End
	if len(b.lineSep) != 0 && bytes.HasSuffix(data[:contentEnd], b.lineSep) {
		contentEnd -= int64(len(b.lineSep))
	}
	_, v := b.keySepFunc(data[r.Begin:contentEnd])
	return r, found.Key, v, true
}

// seekLineBefore returns the offset where the line containing off begins,
// i.e. just after the last separator that ends at or before off.
func seekLineBefore(data []byte, bufSize int64, lineSep []byte, off int64) int64 {
	sepLen := int64(len(lineSep))
	if sepLen == 0 {
		return 0
	}
	for end := off; end > 0; {
		begin := max(0, end-bufSize)
		// Overlap the next chunk by sepLen-1 bytes so a separator straddling
		// the chunk boundary is still found, but never look past off.
		searchEnd := min(off, end+sepLen-1)
		index := bytes.LastIndex(data[begin:searchEnd], lineSep)
		if index != -1 {
			return begin + int64(index) + sepLen
		}
		end = begin
	}
	return 0
}

// seekLineAfter returns the offset just after the first separator found at or
// after off, and the offset where that separator starts. Without a separator
// both are len(data).
func seekLineAfter(data []byte, bufSize int64, lineSep []byte, off int64) (int64, int64) {
	size := int64(len(data))
	sepLen := int64(len(lineSep))
	if sepLen == 0 {
		return size, size
	}
	for begin := off; begin < size; begin += bufSize {
		// Overlap the next chunk by sepLen-1 bytes so a separator straddling
		// the chunk boundary is still found.
		searchEnd := min(size, begin+bufSize+sepLen-1)
		index := bytes.Index(data[begin:searchEnd], lineSep)
		if index != -1 {
			sepBegin := begin + int64(index)
			return sepBegin + sepLen, sepBegin
		}
	}
	return size, size
}

// seekLine returns the line containing off: its begin offset, its end offset
// (after the separator) and its content (without the separator).
func seekLine(data []byte, bufSize int64, lineSep []byte, off int64) (int64, int64, []byte) {
	// If off falls inside a multi-byte separator, move it to the separator's
	// start so the separator is attributed to the line it terminates.
	for k := int64(1); k < int64(len(lineSep)) && k <= off; k++ {
		if bytes.HasPrefix(data[off-k:], lineSep) {
			off -= k
			break
		}
	}
	begin := seekLineBefore(data, bufSize, lineSep, off)
	end, endOffset := seekLineAfter(data, bufSize, lineSep, off)
	return begin, end, data[begin:endOffset]
}

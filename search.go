package bsbf

import (
	"bytes"
)

type searchCacheItem struct {
	Range Range
	Key   []byte
	Value []byte
}

func (b *BSBF) search(key []byte) (Range, []byte, []byte, bool, error) {
	i, j := int64(0), int64(len(b.data))

	for cacheLevel := 0; i < j; cacheLevel++ {
		off := int64(uint(i+j) >> 1)

		var c *searchCacheItem
		if b.cache != nil {
			c, _ = b.cache[off]
		}

		if c == nil {
			begin, end, content := seekLine(b.data, b.bufSize, b.lineSep, off)

			k, v := b.keySepFunc(content)

			rg := Range{
				Begin: begin,
				End:   end,
			}
			c = &searchCacheItem{
				Range: rg,
				Key:   k,
				Value: v,
			}

			if b.cache != nil && (b.cacheLevel < 0 || cacheLevel < b.cacheLevel) {
				b.cache[off] = c
			}
		}

		switch b.cmpFunc(key, c.Key) {
		case 1:
			i = c.Range.End
		case -1:
			j = c.Range.Begin
		default:
			return c.Range, c.Key, c.Value, true, nil
		}
	}
	return Range{}, nil, nil, false, nil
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

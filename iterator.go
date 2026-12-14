package bsbf

import (
	"bytes"
)

type keyAndValue struct {
	keySepFunc KeySepFunc
	raw        []byte
	key        []byte
	value      []byte
}

func (k *keyAndValue) init() {
	if k.raw == nil {
		return
	}

	k.key, k.value = k.keySepFunc(k.raw)
	k.raw = nil
}

// Iterator points at one line. Its Range covers the line including its
// trailing separator, if any. Next and Previous stop working once the BSBF's
// mapping is replaced by Close, Reload or Sort; Key and Value keep working
// until Close, after which they return nil.
type Iterator struct {
	b *BSBF
	// m is the mapping the line was read from; nil for static data.
	m   *mapping
	gen uint64
	r   Range
	kv  keyAndValue
}

func (i *Iterator) Range() Range {
	return i.r
}

// Key returns the line's key, or nil if the BSBF has been closed since.
func (i *Iterator) Key() []byte {
	if !i.load() {
		return nil
	}
	return i.kv.key
}

// Value returns the line's value, or nil if the BSBF has been closed since.
func (i *Iterator) Value() []byte {
	if !i.load() {
		return nil
	}
	return i.kv.value
}

// load splits the line into key and value if not done yet, and reports
// whether its mapping is still readable.
func (i *Iterator) load() bool {
	if i.m == nil {
		i.kv.init()
		return true
	}
	if i.kv.raw == nil {
		return !i.m.released.Load()
	}
	// Splitting reads the mapping: hold the lock so Close cannot unmap it
	// meanwhile.
	i.b.mut.RLock()
	defer i.b.mut.RUnlock()
	if i.m.released.Load() {
		return false
	}
	i.kv.init()
	return true
}

// Next returns the line after i. It reports false at the end of the data or
// if i has been invalidated.
func (i *Iterator) Next() (*Iterator, bool) {
	b := i.b
	b.mut.RLock()
	defer b.mut.RUnlock()
	if !i.valid() {
		return nil, false
	}
	return b.next(i.r.End)
}

// Previous returns the line before i. It reports false at the start of the
// data or if i has been invalidated.
func (i *Iterator) Previous() (*Iterator, bool) {
	b := i.b
	b.mut.RLock()
	defer b.mut.RUnlock()
	if !i.valid() {
		return nil, false
	}
	return b.previous(i.r.Begin)
}

// valid must be called with the read lock held.
func (i *Iterator) valid() bool {
	return i.b.static || (i.b.loaded && i.gen == i.b.gen)
}

// next returns the line starting at begin.
func (b *BSBF) next(begin int64) (*Iterator, bool) {
	if begin >= int64(len(b.data)) {
		return nil, false
	}
	end, contentEnd := seekLineAfter(b.data, b.bufSize, b.lineSep, begin)

	return &Iterator{
		b:   b,
		m:   b.cur,
		gen: b.gen,
		r: Range{
			Begin: begin,
			End:   end,
		},
		kv: keyAndValue{
			raw:        b.data[begin:contentEnd],
			keySepFunc: b.keySepFunc,
		},
	}, true
}

// previous returns the line ending at end (end is just after its separator,
// or the end of data for a last line without one).
func (b *BSBF) previous(end int64) (*Iterator, bool) {
	if end <= 0 {
		return nil, false
	}
	contentEnd := end
	if len(b.lineSep) != 0 && bytes.HasSuffix(b.data[:end], b.lineSep) {
		contentEnd -= int64(len(b.lineSep))
	}
	begin := seekLineBefore(b.data, b.bufSize, b.lineSep, contentEnd)

	return &Iterator{
		b:   b,
		m:   b.cur,
		gen: b.gen,
		r: Range{
			Begin: begin,
			End:   end,
		},
		kv: keyAndValue{
			raw:        b.data[begin:contentEnd],
			keySepFunc: b.keySepFunc,
		},
	}, true
}

// First returns the first line. It reports false if there is none or the
// file cannot be loaded.
func (b *BSBF) First() (*Iterator, bool) {
	if b.rlockLoaded() != nil {
		return nil, false
	}
	defer b.mut.RUnlock()
	return b.next(0)
}

// Last returns the last line. It reports false if there is none or the
// file cannot be loaded.
func (b *BSBF) Last() (*Iterator, bool) {
	if b.rlockLoaded() != nil {
		return nil, false
	}
	defer b.mut.RUnlock()
	return b.previous(int64(len(b.data)))
}

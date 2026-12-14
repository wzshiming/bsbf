package bsbf

import (
	"bytes"
	"sync/atomic"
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
	// st is the snapshot the line was read from.
	st *state
	r  Range
	kv keyAndValue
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
	m := i.st.m
	if m == nil {
		i.kv.init()
		return true
	}
	if i.kv.raw == nil {
		return !m.released.Load()
	}
	// Splitting reads the mapping: register as a reader so Close cannot
	// unmap it meanwhile. Close marks it released before waiting, so the
	// check below is reliable once registered.
	c := i.b.rd.enter()
	defer i.b.rd.leave(c)
	if m.released.Load() {
		return false
	}
	i.kv.init()
	return true
}

// Next returns the line after i. It reports false at the end of the data or
// if i has been invalidated.
func (i *Iterator) Next() (*Iterator, bool) {
	c, ok := i.enterCurrent()
	if !ok {
		return nil, false
	}
	defer i.b.rd.leave(c)
	return i.b.next(i.st, i.r.End)
}

// Previous returns the line before i. It reports false at the start of the
// data or if i has been invalidated.
func (i *Iterator) Previous() (*Iterator, bool) {
	c, ok := i.enterCurrent()
	if !ok {
		return nil, false
	}
	defer i.b.rd.leave(c)
	return i.b.previous(i.st, i.r.Begin)
}

// enterCurrent registers a reader if i's snapshot is still the current one.
// On success the caller must leave with the returned counter.
func (i *Iterator) enterCurrent() (*atomic.Int64, bool) {
	b := i.b
	if b.static {
		return nil, true
	}
	c := b.rd.enter()
	if b.st.Load() != i.st {
		b.rd.leave(c)
		return nil, false
	}
	return c, true
}

// next returns the line of st starting at begin.
func (b *BSBF) next(st *state, begin int64) (*Iterator, bool) {
	data := st.data
	if begin >= int64(len(data)) {
		return nil, false
	}
	end, contentEnd := seekLineAfter(data, b.bufSize, b.lineSep, begin)
	st.readAhead(begin, end)

	return &Iterator{
		b:  b,
		st: st,
		r: Range{
			Begin: begin,
			End:   end,
		},
		kv: keyAndValue{
			raw:        data[begin:contentEnd],
			keySepFunc: b.keySepFunc,
		},
	}, true
}

// previous returns the line of st ending at end (end is just after its
// separator, or the end of data for a last line without one).
func (b *BSBF) previous(st *state, end int64) (*Iterator, bool) {
	data := st.data
	if end <= 0 {
		return nil, false
	}
	contentEnd := end
	if len(b.lineSep) != 0 && bytes.HasSuffix(data[:end], b.lineSep) {
		contentEnd -= int64(len(b.lineSep))
	}
	begin := seekLineBefore(data, b.bufSize, b.lineSep, contentEnd)
	st.readAhead(end, begin)

	return &Iterator{
		b:  b,
		st: st,
		r: Range{
			Begin: begin,
			End:   end,
		},
		kv: keyAndValue{
			raw:        data[begin:contentEnd],
			keySepFunc: b.keySepFunc,
		},
	}, true
}

// First returns the first line. It reports false if there is none or the
// file cannot be loaded.
func (b *BSBF) First() (*Iterator, bool) {
	st, c, err := b.acquire()
	if err != nil {
		return nil, false
	}
	defer b.rd.leave(c)
	return b.next(st, 0)
}

// Last returns the last line. It reports false if there is none or the
// file cannot be loaded.
func (b *BSBF) Last() (*Iterator, bool) {
	st, c, err := b.acquire()
	if err != nil {
		return nil, false
	}
	defer b.rd.leave(c)
	return b.previous(st, int64(len(st.data)))
}

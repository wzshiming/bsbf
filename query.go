package bsbf

import (
	"bytes"
	"reflect"
)

// Range calls fn, in order, for every line whose key k satisfies
// begin <= k < end by the BSBF's CmpFunc, until fn returns false. A nil
// begin starts at the first line and a nil end runs to the last.
//
// The whole scan reads one snapshot of the file, even if Reload or Sort
// replaces it meanwhile; Close waits for the scan to end, so fn must not
// call Close. The iterators passed to fn stay usable after the scan, as
// those returned by Search do.
func (b *BSBF) Range(begin, end []byte, fn func(*Iterator) bool) error {
	return b.scan(func(st *state) {
		var (
			it *Iterator
			ok bool
		)
		if begin == nil {
			st.readAheadFrom(0)
			it, ok = b.next(st, 0)
		} else {
			it, ok = b.seekIter(st, begin)
			if ok {
				st.readAheadFrom(it.r.Begin)
			}
		}
		for ; ok; it, ok = b.next(st, it.r.End) {
			it.kv.init()
			if end != nil && b.cmpFunc(it.kv.key, end) >= 0 {
				return
			}
			if !fn(it) {
				return
			}
		}
	})
}

// Prefix calls fn, in order, for every line whose key starts with prefix,
// until fn returns false. It has the same snapshot behaviour as Range.
//
// With the default Compare, which orders keys by length first, the keys
// with a prefix are not contiguous ("12" < "120" < "130" < "1200"), so
// Prefix seeks them length by length. With any other CmpFunc, keys sharing
// a prefix must sort together right after the prefix itself, as they do
// with bytes.Compare.
func (b *BSBF) Prefix(prefix []byte, fn func(*Iterator) bool) error {
	return b.scan(func(st *state) {
		if !b.lengthFirst {
			b.scanPrefix(st, prefix, prefix, fn)
			return
		}
		// Under length-first order, the keys of length n with the prefix
		// are contiguous, from the prefix padded with zero bytes to n.
		lo := bytes.Clone(prefix)
		for {
			n, more := b.scanPrefix(st, lo, prefix, fn)
			if !more {
				return
			}
			// Continue with the shortest longer key length present.
			lo = append(lo, make([]byte, max(n, len(lo)+1)-len(lo))...)
		}
	})
}

// scanPrefix calls fn for the lines with prefix from the first key not
// less than from, while they keep the prefix. It reports whether the scan
// should go on to longer keys (fn did not stop it and lines remain), and
// the length of the key that ended it.
func (b *BSBF) scanPrefix(st *state, from, prefix []byte, fn func(*Iterator) bool) (int, bool) {
	it, ok := b.seekIter(st, from)
	if ok {
		st.readAheadFrom(it.r.Begin)
	}
	for ; ok; it, ok = b.next(st, it.r.End) {
		it.kv.init()
		if !bytes.HasPrefix(it.kv.key, prefix) {
			return len(it.kv.key), true
		}
		if !fn(it) {
			return 0, false
		}
	}
	return 0, false
}

// scan runs fn on the current snapshot, registered as a reader throughout.
func (b *BSBF) scan(fn func(*state)) error {
	st, c, err := b.acquire()
	if err != nil {
		return err
	}
	defer b.rd.leave(c)
	fn(st)
	return nil
}

// seekIter returns an iterator at the first line of st whose key is not
// less than key.
func (b *BSBF) seekIter(st *state, key []byte) (*Iterator, bool) {
	r, k, v, ok := b.seek(st, key, false)
	if !ok {
		return nil, false
	}
	return &Iterator{
		b:  b,
		st: st,
		r:  r,
		kv: keyAndValue{
			key:   k,
			value: v,
		},
	}, true
}

// isCompare reports whether c is the package's Compare function.
func isCompare(c CmpFunc) bool {
	return reflect.ValueOf(c).Pointer() == reflect.ValueOf(Compare).Pointer()
}

package bsbf

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/edsrzf/mmap-go"
)

type Range struct {
	Begin int64
	End   int64
}

type CmpFunc func(a, b []byte) int

type KeySepFunc func(a []byte) ([]byte, []byte)

type TrimFunc func(a []byte) []byte

// BSBF performs binary search over a file (or byte slice) whose lines are
// sorted by key.
//
// It is safe for concurrent use. Iterators, and the keys and values they
// return, point into the current mapping of the file: they become invalid
// once Close, Reload or Sort replaces it, after which Next and Previous
// report false and Key/Value must no longer be used.
type BSBF struct {
	cmpFunc    CmpFunc
	keySepFunc KeySepFunc
	trimFunc   TrimFunc

	path string

	lineSep []byte

	bufSize int64

	// cacheRoot is the root of the cached bisection tree; nil when empty.
	// It is read and filled lock-free under the read lock, and reset under
	// the write lock.
	cacheRoot  atomic.Pointer[searchCacheItem]
	cacheLevel int

	mmap mmap.MMap
	file *os.File
	data []byte

	// static is true when data was given directly instead of loaded from path.
	static bool
	loaded bool
	// gen is bumped whenever the mapping is dropped, invalidating iterators.
	gen uint64

	// mut guards the mapping: readers hold it shared, while loading,
	// closing and replacing the file take it exclusively.
	mut sync.RWMutex
	// sortMut serializes Sort calls; searches keep running while sorting.
	sortMut sync.Mutex
}

type Option func(*BSBF)

func WithBufSize(size int64) Option {
	return func(o *BSBF) {
		o.bufSize = size
	}
}

func WithLineSep(lineSep []byte) Option {
	return func(o *BSBF) {
		o.lineSep = lineSep
	}
}

func WithKeySepFunc(ks KeySepFunc) Option {
	return func(o *BSBF) {
		o.keySepFunc = ks
	}
}

func WithCmpFunc(c CmpFunc) Option {
	return func(o *BSBF) {
		o.cmpFunc = c
	}
}

func WithTrimFunc(t TrimFunc) Option {
	return func(o *BSBF) {
		o.trimFunc = t
	}
}

// WithCacheLevel caches the first b levels of the binary search, or every
// level visited if b is negative. 0 disables the cache.
func WithCacheLevel(b int) Option {
	return func(o *BSBF) {
		o.cacheLevel = b
	}
}

func WithPath(path string) Option {
	return func(o *BSBF) {
		o.path = path
	}
}

func WithData(data []byte) Option {
	return func(o *BSBF) {
		o.data = data
	}
}

// ErrNoPath is returned by Sort when the BSBF was not created from a file.
var ErrNoPath = errors.New("bsbf: no file path, nothing to sort")

func NewBSBF(opts ...Option) *BSBF {
	b := &BSBF{
		cmpFunc:    Compare,
		lineSep:    []byte("\n"),
		keySepFunc: KeySeparator([]byte(" ")),
		bufSize:    2 * 1024,
	}
	for _, opt := range opts {
		opt(b)
	}

	if b.bufSize <= 0 {
		b.bufSize = 2 * 1024
	}

	// Data given directly (or no path at all) is static: it is never
	// loaded from, reloaded from or closed against a file.
	b.static = b.data != nil || b.path == ""
	if b.static && b.trimFunc != nil {
		b.data = b.trimFunc(b.data)
	}
	return b
}

// Sort sorts the file in place by key, using external merge sort with
// sizeFile lines per intermediate chunk. Searches keep being served from the
// old contents until the sorted file replaces it.
func (b *BSBF) Sort(sizeFile int) error {
	if b.static {
		return ErrNoPath
	}
	if sizeFile <= 0 {
		return fmt.Errorf("bsbf: invalid sort chunk size %d", sizeFile)
	}
	if len(b.lineSep) == 0 {
		return errors.New("bsbf: empty line separator")
	}

	b.sortMut.Lock()
	defer b.sortMut.Unlock()

	info, err := os.Stat(b.path)
	if err != nil {
		return err
	}

	dir, err := os.MkdirTemp(filepath.Dir(b.path), ".bsbf-tmp-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	newFile := filepath.Join(dir, filepath.Base(b.path))
	err = b.sortTo(newFile, sizeFile)
	if err != nil {
		return err
	}

	err = os.Chmod(newFile, info.Mode().Perm())
	if err != nil {
		return err
	}

	b.mut.Lock()
	defer b.mut.Unlock()

	err = b.close()
	if err != nil {
		return err
	}

	return os.Rename(newFile, b.path)
}

// sortTo writes the sorted contents to path, holding the read lock only.
func (b *BSBF) sortTo(path string, sizeFile int) error {
	err := b.rlockLoaded()
	if err != nil {
		return err
	}
	defer b.mut.RUnlock()
	return sortSource(path, b.data, b.lineSep, sizeFile, b.keySepFunc, b.cmpFunc)
}

// Reload drops the current mapping and maps the file again.
func (b *BSBF) Reload() error {
	b.mut.Lock()
	defer b.mut.Unlock()
	if b.static {
		return nil
	}

	err := b.close()
	if err != nil {
		return err
	}
	return b.loadFile()
}

// Close releases the file mapping. A later Search maps the file again.
func (b *BSBF) Close() error {
	b.mut.Lock()
	defer b.mut.Unlock()
	return b.close()
}

// close must be called with b.mut held.
func (b *BSBF) close() error {
	if b.static || !b.loaded {
		return nil
	}

	b.data = nil
	b.loaded = false
	b.gen++
	b.resetCache()

	var errs []error
	if b.mmap != nil {
		errs = append(errs, b.mmap.Unmap())
		b.mmap = nil
	}
	if b.file != nil {
		errs = append(errs, b.file.Close())
		b.file = nil
	}
	return errors.Join(errs...)
}

func (b *BSBF) resetCache() {
	b.cacheRoot.Store(nil)
}

// rlockLoaded takes the read lock with the file loaded. On success the
// caller must release it with b.mut.RUnlock.
func (b *BSBF) rlockLoaded() error {
	for {
		b.mut.RLock()
		if b.static || b.loaded {
			return nil
		}
		b.mut.RUnlock()

		b.mut.Lock()
		err := b.loadFile()
		b.mut.Unlock()
		if err != nil {
			return err
		}
	}
}

// loadFile must be called with b.mut held.
func (b *BSBF) loadFile() error {
	if b.static || b.loaded {
		return nil
	}

	f, err := os.Open(b.path)
	if err != nil {
		return err
	}

	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}

	var (
		m    mmap.MMap
		data []byte
	)
	if info.Size() != 0 {
		// mmap refuses zero-length mappings; an empty file is just empty data.
		m, err = mmap.Map(f, mmap.RDONLY, 0)
		if err != nil {
			_ = f.Close()
			return err
		}
		data = []byte(m)
	} else {
		data = []byte{}
	}

	if b.trimFunc != nil {
		data = b.trimFunc(data)
	}

	b.data = data
	b.file = f
	b.mmap = m
	b.loaded = true
	b.resetCache()
	return nil
}

// Search returns an iterator at the first line whose key equals key.
// Use Next on it to visit further lines with the same key.
func (b *BSBF) Search(key []byte) (*Iterator, bool, error) {
	err := b.rlockLoaded()
	if err != nil {
		return nil, false, err
	}
	defer b.mut.RUnlock()

	r, k, v, ok := b.search(key)
	if !ok {
		return nil, false, nil
	}
	iter := &Iterator{
		b:   b,
		gen: b.gen,
		r:   r,
		kv: keyAndValue{
			key:   k,
			value: v,
		},
	}
	return iter, true, nil
}

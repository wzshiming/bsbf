package bsbf

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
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
// return, point into the mapping of the file they were read from.
//
// Reload and Sort replace that mapping but keep the old one mapped, so keys
// and values already obtained stay readable; Next and Previous on an older
// iterator report false. Close releases every mapping, current and old: after
// it Key and Value on older iterators return nil, and any key or value slice
// obtained before must no longer be used.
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

	file *os.File
	// raw is the whole loaded file; data is raw after trimFunc.
	raw  []byte
	data []byte

	// cur is the current file mapping; retired holds mappings replaced by
	// Reload or Sort, which stay mapped until Close.
	cur     *mapping
	retired []*mapping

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

// mapping is one memory mapping of the file.
type mapping struct {
	mm mmap.MMap
	// released is set once mm has been unmapped.
	released atomic.Bool
}

// ErrNoPath is returned by Sort when the BSBF was not created from a file.
var ErrNoPath = errors.New("bsbf: no file path, nothing to sort")

// ErrTrimNotSubslice is returned by Sort when the TrimFunc did not return a
// subslice of its input, so the trimmed-off parts cannot be preserved.
var ErrTrimNotSubslice = errors.New("bsbf: TrimFunc must return a subslice of its input to sort")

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

	err = b.retire()
	if err != nil {
		return err
	}

	err = os.Rename(newFile, b.path)
	if err != nil {
		return err
	}
	return syncDir(filepath.Dir(b.path))
}

// sortTo writes the sorted contents to path, holding the read lock only.
func (b *BSBF) sortTo(path string, sizeFile int) error {
	err := b.rlockLoaded()
	if err != nil {
		return err
	}
	defer b.mut.RUnlock()

	prefix, suffix, err := trimmedParts(b.raw, b.data)
	if err != nil {
		return err
	}
	return sortSource(path, b.data, b.lineSep, sizeFile, b.keySepFunc, b.cmpFunc, prefix, suffix)
}

// trimmedParts returns what trimFunc cut off before and after data, which
// must be a subslice of raw.
func trimmedParts(raw, data []byte) ([]byte, []byte, error) {
	if len(data) == 0 {
		// Nothing to reorder: keep the whole file as it is.
		return raw, nil, nil
	}
	off := cap(raw) - cap(data)
	if off < 0 || off+len(data) > len(raw) || &raw[off] != &data[0] {
		return nil, nil, ErrTrimNotSubslice
	}
	return raw[:off], raw[off+len(data):], nil
}

// Reload drops the current mapping and maps the file again.
func (b *BSBF) Reload() error {
	b.mut.Lock()
	defer b.mut.Unlock()
	if b.static {
		return nil
	}

	err := b.retire()
	if err != nil {
		return err
	}
	return b.loadFile()
}

// Close releases every file mapping, including those kept by Reload and
// Sort. A later Search maps the file again.
func (b *BSBF) Close() error {
	b.mut.Lock()
	defer b.mut.Unlock()
	return b.close()
}

// close must be called with b.mut held.
func (b *BSBF) close() error {
	err := b.retire()

	var errs []error
	errs = append(errs, err)
	for _, m := range b.retired {
		m.released.Store(true)
		if m.mm != nil {
			errs = append(errs, m.mm.Unmap())
		}
	}
	b.retired = nil
	return errors.Join(errs...)
}

// retire drops the current mapping without unmapping it, so keys and values
// already handed out stay readable until close. It must be called with b.mut
// held.
func (b *BSBF) retire() error {
	if b.static || !b.loaded {
		return nil
	}

	b.raw = nil
	b.data = nil
	b.loaded = false
	b.gen++
	b.resetCache()

	b.retired = append(b.retired, b.cur)
	b.cur = nil

	var err error
	if b.file != nil {
		err = b.file.Close()
		b.file = nil
	}
	return err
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

	b.raw = data
	if b.trimFunc != nil {
		data = b.trimFunc(data)
	}

	b.data = data
	b.file = f
	b.cur = &mapping{mm: m}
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
		m:   b.cur,
		gen: b.gen,
		r:   r,
		kv: keyAndValue{
			key:   k,
			value: v,
		},
	}
	return iter, true, nil
}

// syncDir flushes a directory so a rename into it survives a crash.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	if runtime.GOOS == "windows" {
		// Directories cannot be synced on Windows.
		return nil
	}
	return err
}

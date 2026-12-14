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
// It is safe for concurrent use, and searches take no lock. Iterators, and
// the keys and values they return, point into the mapping of the file they
// were read from.
//
// Reload and Sort replace that mapping but keep the old one mapped, so keys
// and values already obtained stay readable; Next and Previous on an older
// iterator report false. Close waits for running searches and releases
// every mapping, current and old: after it Key and Value on older iterators
// return nil, and any key or value slice obtained before must no longer be
// used.
type BSBF struct {
	cmpFunc CmpFunc
	// lengthFirst is whether cmpFunc is Compare, which orders keys by
	// length first; Prefix depends on it.
	lengthFirst bool
	keySepFunc  KeySepFunc
	trimFunc    TrimFunc

	path string

	lineSep []byte

	bufSize int64

	cacheLevel int

	// randomAccess is whether to advise the kernel that the file is read
	// at random.
	randomAccess bool

	// data is only used to pass WithData to NewBSBF.
	data []byte

	// static is true when data was given directly instead of loaded from path.
	static bool

	// st is the loaded file, nil until it is loaded. It is read lock-free;
	// readers register in rd so that Close can wait for them.
	st atomic.Pointer[state]
	rd readers

	// mut serializes loading, reloading and closing; searches do not take it.
	mut  sync.Mutex
	file *os.File
	// retired holds mappings replaced by Reload or Sort, which stay mapped
	// until Close.
	retired []*mapping

	// sortMut serializes Sort calls; searches keep running while sorting.
	sortMut sync.Mutex
}

// state is one immutable snapshot of the loaded data.
type state struct {
	// raw is the whole file; data is raw after trimFunc.
	raw  []byte
	data []byte
	// m is the file mapping; nil for static data.
	m *mapping
	// adv is the mapping to give access advice on, and data starts at
	// adv[advOff:]; nil if data is not a file mapping.
	adv    []byte
	advOff int64

	// cacheRoot is the root of the cached bisection tree, filled lock-free.
	cacheRoot atomic.Pointer[searchCacheItem]
}

// mapping is one memory mapping of the file.
type mapping struct {
	mm mmap.MMap
	// released is set before mm is unmapped.
	released atomic.Bool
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

// WithRandomAccess advises the kernel that the file is read at random, so
// that a page fault reads only that page instead of reading ahead the pages
// after it. Range, Prefix, Next, Previous and Sort then ask for their own
// readahead as they go through lines in order.
//
// It suits files much larger than memory, or storage where reading costs
// more than waiting for it: searches read far less, which leaves the page
// cache to pages that are actually used. When the file fits in memory, the
// default is usually faster, as the kernel's readahead soon caches all of
// it. It has no effect on data given by WithData, nor where the platform
// offers no such advice.
func WithRandomAccess(enable bool) Option {
	return func(o *BSBF) {
		o.randomAccess = enable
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
	b.lengthFirst = isCompare(b.cmpFunc)

	// Data given directly (or no path at all) is static: it is never
	// loaded from, reloaded from or closed against a file.
	b.static = b.data != nil || b.path == ""
	if !b.static {
		// Static data is never closed, so it needs no reader tracking.
		b.rd.init()
	}
	if b.static {
		data := b.data
		if b.trimFunc != nil {
			data = b.trimFunc(data)
		}
		b.st.Store(&state{raw: b.data, data: data})
		b.data = nil
	}
	return b
}

// ErrNoPath is returned by Sort when the BSBF was not created from a file.
var ErrNoPath = errors.New("bsbf: no file path, nothing to sort")

// ErrTrimNotSubslice is returned by Sort when the TrimFunc did not return a
// subslice of its input, so the trimmed-off parts cannot be preserved.
var ErrTrimNotSubslice = errors.New("bsbf: TrimFunc must return a subslice of its input to sort")

// Sort sorts the file in place by key, using external merge sort with
// sizeFile lines per intermediate chunk. Searches keep being served from the
// old contents until the sorted file replaces it.
//
// Memory use is about sizeFile index entries. When the file has more than
// sizeFile lines, the sorted chunks are written to temporary run files next
// to the file and merged, reading and writing sequentially; the runs need
// about as much free space as the file, on top of the sorted copy itself.
// The sort is stable: lines with equal keys keep their order.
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

// sortTo writes the sorted contents to path, as a reader.
func (b *BSBF) sortTo(path string, sizeFile int) error {
	st, c, err := b.acquire()
	if err != nil {
		return err
	}
	defer b.rd.leave(c)

	prefix, suffix, err := trimmedParts(st.raw, st.data)
	if err != nil {
		return err
	}
	st.readAheadFrom(0)
	return sortSourceReadAhead(path, st.data, b.lineSep, sizeFile, b.keySepFunc, b.cmpFunc, prefix, suffix, st.readAhead)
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
	if b.static {
		return nil
	}
	b.mut.Lock()
	defer b.mut.Unlock()

	err := b.retire()
	if err != nil {
		return err
	}
	return b.loadFile()
}

// Close releases every file mapping, including those kept by Reload and
// Sort, once running searches are done. A later Search maps the file again.
func (b *BSBF) Close() error {
	if b.static {
		return nil
	}
	b.mut.Lock()
	defer b.mut.Unlock()

	err := b.retire()
	if len(b.retired) == 0 {
		return err
	}

	// Mark the mappings released before waiting, so readers arriving after
	// the wait starts see the mark instead of reading them.
	for _, m := range b.retired {
		m.released.Store(true)
	}
	b.rd.wait()

	errs := []error{err}
	for _, m := range b.retired {
		if m.mm != nil {
			errs = append(errs, m.mm.Unmap())
		}
	}
	b.retired = nil
	return errors.Join(errs...)
}

// retire unpublishes the current mapping without unmapping it, so keys and
// values already handed out stay readable until Close. It must be called
// with b.mut held.
func (b *BSBF) retire() error {
	st := b.st.Load()
	if b.static || st == nil {
		return nil
	}
	b.st.Store(nil)
	b.retired = append(b.retired, st.m)

	var err error
	if b.file != nil {
		err = b.file.Close()
		b.file = nil
	}
	return err
}

// acquire registers a reader and returns the loaded state. On success the
// caller must call b.rd.leave with the returned counter once done reading.
func (b *BSBF) acquire() (*state, *atomic.Int64, error) {
	if b.static {
		// Static data is never released: no need to register.
		return b.st.Load(), nil, nil
	}
	for {
		c := b.rd.enter()
		if st := b.st.Load(); st != nil {
			return st, c, nil
		}
		// Not loaded: never hold a reader registration while taking the
		// mutex, as Close waits for readers with it held.
		b.rd.leave(c)

		b.mut.Lock()
		err := b.loadFile()
		b.mut.Unlock()
		if err != nil {
			return nil, nil, err
		}
	}
}

// loadFile must be called with b.mut held.
func (b *BSBF) loadFile() error {
	if b.static || b.st.Load() != nil {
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

	st := &state{
		raw:  data,
		data: data,
		m:    &mapping{mm: m},
	}
	if b.trimFunc != nil {
		st.data = b.trimFunc(data)
	}
	if m != nil && b.randomAccess {
		adviseRandom(m)
		// Advice needs data's place in the mapping, known only if it is
		// a subslice.
		if prefix, _, err := trimmedParts(st.raw, st.data); err == nil && len(st.data) != 0 {
			st.adv = m
			st.advOff = int64(len(prefix))
		}
	}

	b.file = f
	b.st.Store(st)
	return nil
}

// Search returns an iterator at the first line whose key equals key.
// Use Next on it to visit further lines with the same key.
func (b *BSBF) Search(key []byte) (*Iterator, bool, error) {
	return b.find(key, true)
}

// Seek returns an iterator at the first line whose key is not less than
// key, by the BSBF's CmpFunc. It reports false if every key is less.
func (b *BSBF) Seek(key []byte) (*Iterator, bool, error) {
	return b.find(key, false)
}

func (b *BSBF) find(key []byte, exact bool) (*Iterator, bool, error) {
	st, c, err := b.acquire()
	if err != nil {
		return nil, false, err
	}
	defer b.rd.leave(c)

	r, k, v, ok := b.seek(st, key, exact)
	if !ok {
		return nil, false, nil
	}
	iter := &Iterator{
		b:  b,
		st: st,
		r:  r,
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

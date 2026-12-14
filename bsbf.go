package bsbf

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/edsrzf/mmap-go"
)

type Range struct {
	Begin int64
	End   int64
}

type CmpFunc func(a, b []byte) int

type KeySepFunc func(a []byte) ([]byte, []byte)

type TrimFunc func(a []byte) []byte

type BSBF struct {
	cmpFunc    CmpFunc
	keySepFunc KeySepFunc
	trimFunc   TrimFunc

	path string

	lineSep []byte

	bufSize int64

	cache      map[int64]*searchCacheItem
	cacheLevel int

	mmap mmap.MMap
	file *os.File
	data []byte

	// static is true when data was given directly instead of loaded from path.
	static bool
	loaded bool

	mut sync.Mutex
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

func WithCacheLevel(b int) Option {
	return func(o *BSBF) {
		if b != 0 {
			o.cache = make(map[int64]*searchCacheItem)
			o.cacheLevel = b
		} else {
			o.cache = nil
			o.cacheLevel = b
		}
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
// sizeFile lines per intermediate chunk.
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

	b.mut.Lock()
	defer b.mut.Unlock()

	err := b.loadFile()
	if err != nil {
		return err
	}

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
	err = sortSource(newFile, b.data, b.lineSep, sizeFile, b.keySepFunc, b.cmpFunc)
	if err != nil {
		return err
	}

	err = os.Chmod(newFile, info.Mode().Perm())
	if err != nil {
		return err
	}

	err = b.close()
	if err != nil {
		return err
	}

	return os.Rename(newFile, b.path)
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
	if b.cache != nil {
		b.cache = make(map[int64]*searchCacheItem)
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
func (b *BSBF) Search(key []byte) (*Iterator, bool, error) {
	b.mut.Lock()
	defer b.mut.Unlock()

	err := b.loadFile()
	if err != nil {
		return nil, false, err
	}
	r, k, v, ok, err := b.search(key)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	iter := &Iterator{
		b: b,
		r: r,
		kv: keyAndValue{
			key:   k,
			value: v,
		},
	}
	return iter, true, nil
}

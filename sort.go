package bsbf

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"container/heap"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"slices"
	"strconv"
)

func getLine(data []byte, off int, lineSep []byte) (int, []byte) {
	i := bytes.Index(data[off:], lineSep)
	if i >= 0 {
		return off + i + len(lineSep), data[off : off+i]
	}
	return len(data), data[off:]
}

// sortSource writes prefix, the lines of data sorted by key, then suffix to
// path. Every line is terminated by lineSep, except that when a suffix follows
// data that did not end with one, the last line is not, so no byte is added
// between the sorted lines and the suffix.
func sortSource(path string, data []byte, lineSep []byte, sizeFile int, keySep KeySepFunc, cmpFunc CmpFunc, prefix, suffix []byte) error {
	if len(lineSep) == 0 {
		return errors.New("bsbf: empty line separator")
	}
	s := sorter{
		cmpFunc: cmpFunc,
		lineSep: lineSep,
		keySep:  keySep,
		path:    path,
		data:    data,
		prefix:  prefix,
		suffix:  suffix,
		terminateLast: len(suffix) == 0 || len(data) == 0 ||
			bytes.HasSuffix(data, lineSep),
	}
	defer s.cleanup()

	err := s.sliceSort(sizeFile)
	if err != nil {
		return err
	}

	return s.mergeSort()
}

type sorter struct {
	cmpFunc CmpFunc
	keySep  KeySepFunc
	data    []byte
	lineSep []byte
	path    string

	// prefix and suffix are written unchanged around the sorted lines.
	prefix, suffix []byte
	// terminateLast is whether the last sorted line gets a separator.
	terminateLast bool

	tmpCacheKeyIndex []keyIndex
	sortFiles        []*os.File
	encBuf           []byte

	// bw and zw are reused across runs: a gzip writer holds over 1 MB of
	// compressor state.
	bw *bufio.Writer
	zw *gzip.Writer
}

// Buffer sizes for the run files. The merge holds a reader for every run
// at once, so its buffers are kept small; the gzip reader adds its own
// 32 KiB window.
const (
	runWriteBufSize  = 64 * 1024
	runFileBufSize   = 16 * 1024
	runRecordBufSize = 4 * 1024
)

// keyIndex points at a line's content in data, without its separator.
type keyIndex struct {
	Range Range
	Key   []byte
}

// Encode writes k as uvarint(len(key)) key uvarint(begin) uvarint(end).
func (k *keyIndex) Encode(w io.Writer, buf []byte) ([]byte, error) {
	buf = buf[:0]
	buf = binary.AppendUvarint(buf, uint64(len(k.Key)))
	buf = append(buf, k.Key...)
	buf = binary.AppendUvarint(buf, uint64(k.Range.Begin))
	buf = binary.AppendUvarint(buf, uint64(k.Range.End))
	_, err := w.Write(buf)
	return buf, err
}

// Decode reads a keyIndex written by Encode, reusing k.Key's storage.
func (k *keyIndex) Decode(r *bufio.Reader) error {
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return err
	}
	k.Key = slices.Grow(k.Key[:0], int(n))[:n]
	_, err = io.ReadFull(r, k.Key)
	if err != nil {
		return unexpectedEOF(err)
	}

	begin, err := binary.ReadUvarint(r)
	if err != nil {
		return unexpectedEOF(err)
	}
	end, err := binary.ReadUvarint(r)
	if err != nil {
		return unexpectedEOF(err)
	}
	k.Range.Begin = int64(begin)
	k.Range.End = int64(end)
	return nil
}

// unexpectedEOF turns io.EOF in the middle of a record into io.ErrUnexpectedEOF.
func unexpectedEOF(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

func (s *sorter) insert(r Range, k []byte) {
	s.tmpCacheKeyIndex = append(s.tmpCacheKeyIndex, keyIndex{
		Range: r,
		Key:   k,
	})
}

func (s *sorter) cleanup() {
	for _, file := range s.sortFiles {
		_ = file.Close()
		_ = os.Remove(file.Name())
	}
	s.sortFiles = nil
}

func (s *sorter) saveFile() error {
	if len(s.tmpCacheKeyIndex) == 0 {
		return nil
	}

	slices.SortStableFunc(s.tmpCacheKeyIndex, func(a, b keyIndex) int {
		return s.cmpFunc(a.Key, b.Key)
	})

	tmpFile := s.path + ".index.gz." + strconv.Itoa(len(s.sortFiles))
	w, err := os.OpenFile(tmpFile, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	// Track the file right away so cleanup removes it on any error below.
	s.sortFiles = append(s.sortFiles, w)

	if s.bw == nil {
		s.bw = bufio.NewWriterSize(w, runWriteBufSize)
		s.zw, err = gzip.NewWriterLevel(s.bw, gzip.BestSpeed)
		if err != nil {
			return err
		}
	} else {
		s.bw.Reset(w)
		s.zw.Reset(s.bw)
	}
	bw, enc := s.bw, s.zw
	for i := range s.tmpCacheKeyIndex {
		s.encBuf, err = s.tmpCacheKeyIndex[i].Encode(enc, s.encBuf)
		if err != nil {
			return err
		}
	}
	err = enc.Close()
	if err != nil {
		return err
	}
	err = bw.Flush()
	if err != nil {
		return err
	}

	s.tmpCacheKeyIndex = s.tmpCacheKeyIndex[:0]
	return nil
}

func (s *sorter) sliceSort(sizeFile int) error {
	// Allocate the index once: growing it by appending would briefly hold
	// both the old and the new array. A line takes at least a separator,
	// which bounds the count for small inputs.
	s.tmpCacheKeyIndex = make([]keyIndex, 0, min(sizeFile, len(s.data)/len(s.lineSep)+1))

	var line []byte
	for off := 0; off != len(s.data); {
		beginOff := off
		off, line = getLine(s.data, off, s.lineSep)

		// Only the content is recorded; the separator is re-added on output,
		// so a last line without one still ends up terminated.
		r := Range{
			Begin: int64(beginOff),
			End:   int64(beginOff + len(line)),
		}

		k, _ := s.keySep(line)

		s.insert(r, k)

		if len(s.tmpCacheKeyIndex) >= sizeFile {
			err := s.saveFile()
			if err != nil {
				return err
			}
		}
	}

	return s.saveFile()
}

type mergeItem struct {
	kv     keyIndex
	reader *bufio.Reader
	// run is the index of the source chunk; ties are broken by it so equal
	// keys keep their original order.
	run int
}

type mergeHeap struct {
	items   []*mergeItem
	cmpFunc CmpFunc
}

func (h *mergeHeap) Len() int { return len(h.items) }

func (h *mergeHeap) Less(i, j int) bool {
	c := h.cmpFunc(h.items[i].kv.Key, h.items[j].kv.Key)
	if c != 0 {
		return c < 0
	}
	return h.items[i].run < h.items[j].run
}

func (h *mergeHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }

func (h *mergeHeap) Push(x any) { h.items = append(h.items, x.(*mergeItem)) }

func (h *mergeHeap) Pop() any {
	n := len(h.items)
	x := h.items[n-1]
	h.items = h.items[:n-1]
	return x
}

func (s *sorter) mergeSort() (err error) {
	w, err := os.OpenFile(s.path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	defer func() {
		cerr := w.Close()
		if err == nil {
			err = cerr
		}
	}()

	h := &mergeHeap{
		items:   make([]*mergeItem, 0, len(s.sortFiles)),
		cmpFunc: s.cmpFunc,
	}

	for i, f := range s.sortFiles {
		_, err = f.Seek(0, io.SeekStart)
		if err != nil {
			return err
		}
		gz, err := gzip.NewReader(bufio.NewReaderSize(f, runFileBufSize))
		if err != nil {
			return err
		}
		item := &mergeItem{
			reader: bufio.NewReaderSize(gz, runRecordBufSize),
			run:    i,
		}
		err = item.kv.Decode(item.reader)
		if err != nil {
			return err
		}
		h.items = append(h.items, item)
	}
	heap.Init(h)

	// The compressor is no longer needed; reuse the write buffer.
	s.zw = nil
	bw := s.bw
	if bw == nil {
		bw = bufio.NewWriterSize(w, runWriteBufSize)
	} else {
		bw.Reset(w)
	}
	_, err = bw.Write(s.prefix)
	if err != nil {
		return err
	}
	for first := true; h.Len() != 0; first = false {
		item := h.items[0]

		// Separators go before each line but the first, and after the last
		// one only if terminateLast.
		if !first {
			_, err = bw.Write(s.lineSep)
			if err != nil {
				return err
			}
		}
		r := item.kv.Range
		_, err = bw.Write(s.data[r.Begin:r.End])
		if err != nil {
			return err
		}

		err = item.kv.Decode(item.reader)
		if err != nil {
			if err == io.EOF {
				heap.Pop(h)
				continue
			}
			return err
		}
		heap.Fix(h, 0)
	}
	if len(s.sortFiles) != 0 && s.terminateLast {
		_, err = bw.Write(s.lineSep)
		if err != nil {
			return err
		}
	}
	_, err = bw.Write(s.suffix)
	if err != nil {
		return err
	}

	err = bw.Flush()
	if err != nil {
		return err
	}
	return w.Sync()
}

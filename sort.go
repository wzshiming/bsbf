package bsbf

import (
	"bufio"
	"bytes"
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
//
// Lines are sorted sizeFile at a time in memory. If there is more than one
// such chunk, each sorted chunk is written to a run file holding the lines
// themselves, and the runs are merged: the merge reads the runs and writes
// the output sequentially, never going back to data, so a file much larger
// than memory is not read at random.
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
	return s.sort(sizeFile)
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

	index []keyIndex
	// runs are the sorted run files not merged yet, in input order.
	runs []*os.File
	// nextRun numbers run files.
	nextRun int
	encBuf  []byte
	// bw is reused for writing every run.
	bw *bufio.Writer
}

const (
	// runWriteBufSize buffers writes to runs and to the output.
	runWriteBufSize = 64 * 1024
	// runReadBufSize buffers each run during a merge, which reads all its
	// runs at once.
	runReadBufSize = 32 * 1024
	// maxMergeRuns is the most runs merged at once, bounding open files and
	// read buffers. More runs are merged in several passes.
	maxMergeRuns = 128
)

// keyIndex points at a line's content in data, without its separator.
type keyIndex struct {
	Range Range
	Key   []byte
}

func (s *sorter) cleanup() {
	for _, f := range s.runs {
		closeAndRemove(f)
	}
	s.runs = nil
}

func closeAndRemove(f *os.File) {
	_ = f.Close()
	_ = os.Remove(f.Name())
}

func (s *sorter) sort(sizeFile int) error {
	// Allocate the index once: growing it by appending would briefly hold
	// both the old and the new array. A line takes at least a separator,
	// which bounds the count for small inputs.
	s.index = make([]keyIndex, 0, min(sizeFile, len(s.data)/len(s.lineSep)+1))

	var line []byte
	for off := 0; off != len(s.data); {
		beginOff := off
		off, line = getLine(s.data, off, s.lineSep)

		// Only the content is recorded; the separator is re-added on output,
		// so a last line without one still ends up terminated.
		k, _ := s.keySep(line)
		s.index = append(s.index, keyIndex{
			Range: Range{
				Begin: int64(beginOff),
				End:   int64(beginOff + len(line)),
			},
			Key: k,
		})

		if len(s.index) >= sizeFile && off != len(s.data) {
			err := s.writeRun()
			if err != nil {
				return err
			}
		}
	}

	if len(s.runs) == 0 {
		// Everything fit in one chunk: no runs needed.
		s.sortIndex()
		return s.writeOutput(func(emit func([]byte) error) error {
			for _, ki := range s.index {
				err := emit(s.data[ki.Range.Begin:ki.Range.End])
				if err != nil {
					return err
				}
			}
			return nil
		})
	}

	err := s.writeRun()
	if err != nil {
		return err
	}
	s.index = nil

	// Merge in passes until a single merge can produce the output.
	for len(s.runs) > maxMergeRuns {
		err = s.mergePass()
		if err != nil {
			return err
		}
	}
	return s.writeOutput(func(emit func([]byte) error) error {
		return s.merge(s.runs, emit)
	})
}

func (s *sorter) sortIndex() {
	slices.SortStableFunc(s.index, func(a, b keyIndex) int {
		return s.cmpFunc(a.Key, b.Key)
	})
}

// createRun creates an empty run file.
func (s *sorter) createRun() (*os.File, error) {
	name := s.path + ".run." + strconv.Itoa(s.nextRun)
	s.nextRun++
	return os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0600)
}

// writeRun sorts the index and writes its lines to a new run.
func (s *sorter) writeRun() error {
	if len(s.index) == 0 {
		return nil
	}
	s.sortIndex()

	f, err := s.createRun()
	if err != nil {
		return err
	}
	// Track the file right away so cleanup removes it on any error below.
	s.runs = append(s.runs, f)

	err = s.writeRecords(f, func(emit func([]byte) error) error {
		for _, ki := range s.index {
			err := emit(s.data[ki.Range.Begin:ki.Range.End])
			if err != nil {
				return err
			}
		}
		return nil
	})
	s.index = s.index[:0]
	return err
}

// mergePass merges the first maxMergeRuns runs into one, keeping the input
// order of runs so that equal keys stay in their original order.
func (s *sorter) mergePass() error {
	f, err := s.createRun()
	if err != nil {
		return err
	}
	group := s.runs[:maxMergeRuns]
	err = s.writeRecords(f, func(emit func([]byte) error) error {
		return s.merge(group, emit)
	})
	if err != nil {
		closeAndRemove(f)
		return err
	}
	for _, r := range group {
		closeAndRemove(r)
	}
	s.runs = append([]*os.File{f}, s.runs[maxMergeRuns:]...)
	return nil
}

// writeRecords writes the lines produced by gen to f as run records:
// uvarint(len(line)) line.
func (s *sorter) writeRecords(f *os.File, gen func(emit func([]byte) error) error) error {
	if s.bw == nil {
		s.bw = bufio.NewWriterSize(f, runWriteBufSize)
	} else {
		s.bw.Reset(f)
	}
	bw := s.bw
	err := gen(func(line []byte) error {
		s.encBuf = binary.AppendUvarint(s.encBuf[:0], uint64(len(line)))
		_, err := bw.Write(s.encBuf)
		if err != nil {
			return err
		}
		_, err = bw.Write(line)
		return err
	})
	if err != nil {
		return err
	}
	return bw.Flush()
}

// writeOutput writes prefix, the lines produced by gen with their
// separators, and suffix to the output file.
func (s *sorter) writeOutput(gen func(emit func([]byte) error) error) (err error) {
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
	// Separators go before each line but the first, and after the last one
	// only if terminateLast.
	first := true
	err = gen(func(line []byte) error {
		if !first {
			_, err := bw.Write(s.lineSep)
			if err != nil {
				return err
			}
		}
		first = false
		_, err := bw.Write(line)
		return err
	})
	if err != nil {
		return err
	}
	if !first && s.terminateLast {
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

// runReader reads the records of a run.
type runReader struct {
	r    *bufio.Reader
	line []byte
	key  []byte
	// run is the position of the run in input order; ties are broken by it
	// so equal keys keep their original order.
	run int
}

// next reads the next record, reusing the line buffer. It returns io.EOF
// at the end of the run.
func (rr *runReader) next(keySep KeySepFunc) error {
	n, err := binary.ReadUvarint(rr.r)
	if err != nil {
		return err
	}
	rr.line = slices.Grow(rr.line[:0], int(n))[:n]
	_, err = io.ReadFull(rr.r, rr.line)
	if err != nil {
		return unexpectedEOF(err)
	}
	rr.key, _ = keySep(rr.line)
	return nil
}

// unexpectedEOF turns io.EOF in the middle of a record into io.ErrUnexpectedEOF.
func unexpectedEOF(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

type mergeHeap struct {
	items   []*runReader
	cmpFunc CmpFunc
}

func (h *mergeHeap) Len() int { return len(h.items) }

func (h *mergeHeap) Less(i, j int) bool {
	c := h.cmpFunc(h.items[i].key, h.items[j].key)
	if c != 0 {
		return c < 0
	}
	return h.items[i].run < h.items[j].run
}

func (h *mergeHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }

func (h *mergeHeap) Push(x any) { h.items = append(h.items, x.(*runReader)) }

func (h *mergeHeap) Pop() any {
	n := len(h.items)
	x := h.items[n-1]
	h.items = h.items[:n-1]
	return x
}

// merge emits the lines of runs in key order.
func (s *sorter) merge(runs []*os.File, emit func([]byte) error) error {
	h := &mergeHeap{
		items:   make([]*runReader, 0, len(runs)),
		cmpFunc: s.cmpFunc,
	}
	for i, f := range runs {
		_, err := f.Seek(0, io.SeekStart)
		if err != nil {
			return err
		}
		rr := &runReader{
			r:   bufio.NewReaderSize(f, runReadBufSize),
			run: i,
		}
		err = rr.next(s.keySep)
		if err == io.EOF {
			continue
		}
		if err != nil {
			return err
		}
		h.items = append(h.items, rr)
	}
	heap.Init(h)

	for h.Len() != 0 {
		rr := h.items[0]
		err := emit(rr.line)
		if err != nil {
			return err
		}
		err = rr.next(s.keySep)
		if err == io.EOF {
			heap.Pop(h)
			continue
		}
		if err != nil {
			return err
		}
		heap.Fix(h, 0)
	}
	return nil
}

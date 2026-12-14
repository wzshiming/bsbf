package bsbf

import (
	"bytes"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
)

var onceInit sync.Once

func initTestdata() {
	err := os.MkdirAll("./testdata", 0700)
	if err != nil {
		panic(err)
	}
	w, err := os.OpenFile("./testdata/data.txt", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		panic(err)
	}
	defer w.Close()

	for i := 0; i < 100000; i++ {
		k := strconv.Itoa(i)
		w.WriteString(strconv.Itoa(i))
		w.Write(keySep)
		v := []byte(k)
		slices.Reverse(v)
		w.Write(v)
		w.Write(lineSep)
	}
}

// benchLines is the number of lines in testdata/data.txt.
const benchLines = 100000

// benchCacheLevels are the cache settings the search benchmarks run with.
var benchCacheLevels = []struct {
	name  string
	level int
}{
	{"NoCache", 0},
	{"Cache10", 10},
	{"FullCache", -1},
}

// benchKey returns the i-th key searched: keys cycle over every line, in a
// scattered order so consecutive searches do not take the same path.
func benchKey(i int) []byte {
	return []byte(strconv.Itoa((i * 7919) % benchLines))
}

func checkBenchHit(b *testing.B, bs *BSBF, k []byte) {
	iter, ok, err := bs.Search(k)
	if err != nil {
		b.Fatal(err)
	}
	if !ok {
		b.Fatalf("%q not found", k)
	}
	val := iter.Value()
	slices.Reverse(k)
	if !bytes.Equal(val, k) {
		b.Fatalf("%q != %q", val, k)
	}
}

// BenchmarkBSBF searches for keys that are all present.
func BenchmarkBSBF(b *testing.B) {
	onceInit.Do(initTestdata)
	for _, c := range benchCacheLevels {
		b.Run(c.name, func(b *testing.B) {
			bs := NewBSBF(
				WithPath("./testdata/data.txt"),
				WithCacheLevel(c.level),
			)
			defer bs.Close()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				checkBenchHit(b, bs, benchKey(i))
			}
		})
	}
}

// BenchmarkBSBFMiss searches for keys that are all absent.
func BenchmarkBSBFMiss(b *testing.B) {
	onceInit.Do(initTestdata)
	for _, c := range benchCacheLevels {
		b.Run(c.name, func(b *testing.B) {
			bs := NewBSBF(
				WithPath("./testdata/data.txt"),
				WithCacheLevel(c.level),
			)
			defer bs.Close()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				// A present key with a suffix falls between present keys.
				k := append(benchKey(i), 'a')
				_, ok, err := bs.Search(k)
				if err != nil {
					b.Fatal(err)
				}
				if ok {
					b.Fatalf("%q found", k)
				}
			}
		})
	}
}

func BenchmarkParallelBSBF(b *testing.B) {
	onceInit.Do(initTestdata)
	for _, c := range benchCacheLevels {
		b.Run(c.name, func(b *testing.B) {
			bs := NewBSBF(
				WithPath("./testdata/data.txt"),
				WithCacheLevel(c.level),
			)
			defer bs.Close()
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for i := 0; pb.Next(); i++ {
					checkBenchHit(b, bs, benchKey(i))
				}
			})
		})
	}
}

// BenchmarkSort sorts 200k lines in one chunk, in a few runs merged at
// once, and in more runs than one merge takes.
func BenchmarkSort(b *testing.B) {
	const n = 200000
	var buf bytes.Buffer
	for i := 0; i < n; i++ {
		k := strconv.Itoa((i * 7919) % n)
		buf.WriteString(k)
		buf.Write(keySep)
		buf.WriteString("value-")
		buf.WriteString(k)
		buf.Write(lineSep)
	}
	data := buf.Bytes()

	for _, c := range []struct {
		name  string
		chunk int
	}{
		{"OneChunk", n},
		{"Runs13", 1 << 14},
		{"Runs196", 1 << 10},
	} {
		b.Run(c.name, func(b *testing.B) {
			out := b.TempDir() + "/sorted"
			b.SetBytes(int64(len(data)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				err := sortSource(out, data, lineSep, c.chunk, KeySeparator(keySep), Compare, nil, nil)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

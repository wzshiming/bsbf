//go:build linux || darwin || freebsd

package bsbf

import (
	"os"

	"golang.org/x/sys/unix"
)

var pageSize = int64(os.Getpagesize())

// adviseRandom tells the kernel that m, a whole mapping, is read at random,
// so that a page fault reads only that page instead of the pages around it.
func adviseRandom(m []byte) {
	_ = unix.Madvise(m, unix.MADV_RANDOM)
}

// adviseWillNeed asks the kernel to start reading m[begin:end] of the
// mapping m in the background.
func adviseWillNeed(m []byte, begin, end int64) {
	// madvise takes a page-aligned address; m starts on a page.
	begin &^= pageSize - 1
	_ = unix.Madvise(m[begin:end], unix.MADV_WILLNEED)
}

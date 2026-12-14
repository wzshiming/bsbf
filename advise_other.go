//go:build !(linux || darwin || freebsd)

package bsbf

func adviseRandom(m []byte) {}

func adviseWillNeed(m []byte, begin, end int64) {}

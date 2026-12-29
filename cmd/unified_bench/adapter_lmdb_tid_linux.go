//go:build lmdb && linux

package main

import "golang.org/x/sys/unix"

func lmdbCurrentOSThreadID() uint64 {
	return uint64(unix.Gettid())
}

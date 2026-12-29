//go:build lmdb && windows

package main

import "golang.org/x/sys/windows"

func lmdbCurrentOSThreadID() uint64 {
	return uint64(windows.GetCurrentThreadId())
}

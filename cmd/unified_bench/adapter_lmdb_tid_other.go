//go:build lmdb && !linux && !darwin && !windows

package main

/*
#include <pthread.h>
#include <stdint.h>

static uintptr_t lmdb_posix_tid(void) {
	return (uintptr_t)pthread_self();
}
*/
import "C"

func lmdbCurrentOSThreadID() uint64 {
	return uint64(C.lmdb_posix_tid())
}

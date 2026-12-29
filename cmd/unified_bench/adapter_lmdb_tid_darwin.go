//go:build lmdb && darwin

package main

/*
#include <pthread.h>
#include <stdint.h>

static uint64_t lmdb_darwin_tid(void) {
	uint64_t tid = 0;
	pthread_threadid_np(NULL, &tid);
	return tid;
}
*/
import "C"

func lmdbCurrentOSThreadID() uint64 {
	return uint64(C.lmdb_darwin_tid())
}

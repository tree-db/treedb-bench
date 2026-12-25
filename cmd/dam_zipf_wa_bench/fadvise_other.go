//go:build !linux

package main

import "os"

func fadviseDontNeedFile(f *os.File) error {
	_ = f
	return nil
}

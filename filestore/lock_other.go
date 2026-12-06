//go:build !(darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd)
// +build !darwin,!dragonfly,!freebsd,!illumos,!linux,!netbsd,!openbsd

package filestore

import "os"

// Cross-process file locking is not implemented on this platform. Calls from a
// single process are still serialized by processLock.
func lockFile(file *os.File) error {
	return nil
}

func unlockFile(file *os.File) error {
	return nil
}

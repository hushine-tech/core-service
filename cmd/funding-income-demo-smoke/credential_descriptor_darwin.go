//go:build darwin

package main

import (
	"errors"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

func validateAnonymousPipeDescriptor(fd int) error {
	var path [1024]byte
	_, _, errno := syscall.Syscall(
		syscall.SYS_FCNTL,
		uintptr(fd),
		uintptr(unix.F_GETPATH),
		uintptr(unsafe.Pointer(&path[0])),
	)
	if errno == 0 {
		return errors.New("credential FIFO is filesystem-backed")
	}
	if errno != syscall.ENOENT && errno != syscall.EBADF {
		return errno
	}
	return nil
}

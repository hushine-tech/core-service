//go:build darwin || linux

package main

import (
	"errors"

	"golang.org/x/sys/unix"
)

func validateAnonymousSocketDescriptor(fd int) error {
	local, err := unix.Getsockname(fd)
	if err != nil {
		return err
	}
	peer, err := unix.Getpeername(fd)
	if err != nil {
		return err
	}
	localUnix, localOK := local.(*unix.SockaddrUnix)
	peerUnix, peerOK := peer.(*unix.SockaddrUnix)
	if !localOK || !peerOK || localUnix.Name != "" || peerUnix.Name != "" {
		return errors.New("credential socket must be an anonymous Unix socketpair")
	}
	return nil
}

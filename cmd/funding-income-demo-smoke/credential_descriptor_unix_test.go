//go:build darwin || linux

package main

import (
	"net"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestValidateCredentialDescriptorAcceptsOnlyAnonymousPipeOrSocketpair(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	if err := validateCredentialDescriptor(reader); err != nil {
		t.Fatalf("anonymous pipe rejected: %v", err)
	}

	fifoPath := filepath.Join(t.TempDir(), "credential.fifo")
	if err := unix.Mkfifo(fifoPath, 0600); err != nil {
		t.Fatal(err)
	}
	fifo, err := os.OpenFile(fifoPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer fifo.Close()
	if err := validateCredentialDescriptor(fifo); err == nil {
		t.Fatal("filesystem-backed FIFO was accepted")
	}

	socketDir, err := os.MkdirTemp("/tmp", "funding-smoke-socket.")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })
	socketPath := filepath.Join(socketDir, "credential.sock")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	client, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: socketPath, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server, err := listener.AcceptUnix()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	namedSocketFile, err := client.File()
	if err != nil {
		t.Fatal(err)
	}
	defer namedSocketFile.Close()
	if err := validateCredentialDescriptor(namedSocketFile); err == nil {
		t.Fatal("filesystem-backed Unix socket was accepted")
	}

	socketFDs, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	socketA := os.NewFile(uintptr(socketFDs[0]), "anonymous-socket-a")
	socketB := os.NewFile(uintptr(socketFDs[1]), "anonymous-socket-b")
	defer socketA.Close()
	defer socketB.Close()
	if err := validateCredentialDescriptor(socketA); err != nil {
		t.Fatalf("anonymous socketpair rejected: %v", err)
	}
}

//go:build linux

package main

import (
	"errors"
	"fmt"
	"os"
	"strings"
)

func validateAnonymousPipeDescriptor(fd int) error {
	target, err := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", fd))
	if err != nil {
		return err
	}
	if !strings.HasPrefix(target, "pipe:[") || !strings.HasSuffix(target, "]") {
		return errors.New("credential FIFO is filesystem-backed")
	}
	return nil
}

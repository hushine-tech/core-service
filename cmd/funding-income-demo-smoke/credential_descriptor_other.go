//go:build !darwin && !linux

package main

import "errors"

func validateAnonymousPipeDescriptor(_ int) error {
	return errors.New("anonymous credential pipes are unsupported on this platform")
}

func validateAnonymousSocketDescriptor(_ int) error {
	return errors.New("anonymous credential sockets are unsupported on this platform")
}

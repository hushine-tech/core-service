//go:build !darwin && !linux

package main

import (
	"os"
	"testing"
)

func TestValidateCredentialDescriptorFailsClosedOnUnsupportedPlatform(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	if err := validateCredentialDescriptor(reader); err == nil {
		t.Fatal("unsupported platform accepted a credential descriptor")
	}
}

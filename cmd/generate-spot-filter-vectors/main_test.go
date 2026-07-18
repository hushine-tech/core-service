package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestGeneratorWritesAndChecksDeterministicContract(t *testing.T) {
	path := filepath.Join(t.TempDir(), "spot_filter_contract_v1.json")
	if err := run([]string{"-out", path}); err != nil {
		t.Fatalf("run -out: %v", err)
	}
	first, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read first output: %v", err)
	}
	if err := run([]string{"-out", path}); err != nil {
		t.Fatalf("second run -out: %v", err)
	}
	second, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read second output: %v", err)
	}
	if string(first) != string(second) {
		t.Fatal("generator output is not byte deterministic")
	}
	if err := run([]string{"-check", path}); err != nil {
		t.Fatalf("run -check: %v", err)
	}

	if err := os.WriteFile(path, append(first, '\n'), 0o644); err != nil {
		t.Fatalf("corrupt output: %v", err)
	}
	if err := run([]string{"-check", path}); err == nil {
		t.Fatal("-check accepted non-canonical bytes")
	}
}

func TestGeneratorRequiresExactlyOneAbsolutePath(t *testing.T) {
	for _, args := range [][]string{
		nil,
		{"-out", "relative.json"},
		{"-check", "relative.json"},
		{"-out", filepath.Join(t.TempDir(), "a.json"), "-check", filepath.Join(t.TempDir(), "b.json")},
	} {
		if err := run(args); err == nil {
			t.Fatalf("run(%q) succeeded", args)
		}
	}
}

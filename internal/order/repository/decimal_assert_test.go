package repository

import (
	"math/big"
	"testing"
)

func assertDecimalEqual(t *testing.T, label, got, want string) {
	t.Helper()
	gotRat, ok := new(big.Rat).SetString(got)
	if !ok {
		t.Fatalf("%s = %q, want a valid decimal", label, got)
	}
	wantRat, ok := new(big.Rat).SetString(want)
	if !ok {
		t.Fatalf("invalid test expectation for %s: %q", label, want)
	}
	if gotRat.Cmp(wantRat) != 0 {
		t.Fatalf("%s = %q, want exact value %q", label, got, want)
	}
}

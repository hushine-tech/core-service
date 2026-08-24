package service

import "testing"

func TestRemovedCompletedSessionStatusFailsClosed(t *testing.T) {
	if isKnownSessionStatus("completed") {
		t.Fatal("removed completed status is still accepted")
	}
	if isTerminalSessionStatus("completed") {
		t.Fatal("removed completed status is still terminal")
	}
}

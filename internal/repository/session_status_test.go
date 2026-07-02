package repository

import "testing"

func TestSessionStatusRoundTripPreservesStopFailed(t *testing.T) {
	code := sessionStatusCode("stop_failed")
	if got := sessionStatusText(code); got != "stop_failed" {
		t.Fatalf("sessionStatusText(sessionStatusCode(stop_failed)) = %q, want stop_failed", got)
	}
}

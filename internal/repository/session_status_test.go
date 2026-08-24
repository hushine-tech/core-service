package repository

import "testing"

func TestSessionStatusRoundTripPreservesStopFailed(t *testing.T) {
	code := sessionStatusCode("stop_failed")
	if got := sessionStatusText(code); got != "stop_failed" {
		t.Fatalf("sessionStatusText(sessionStatusCode(stop_failed)) = %q, want stop_failed", got)
	}
}

func TestRemovedCompletedStatusDoesNotMapToFinished(t *testing.T) {
	if got := sessionStatusCode("completed"); got == sessionStatusCode("finished") {
		t.Fatalf("removed completed status mapped to current finished code %d", got)
	}
}

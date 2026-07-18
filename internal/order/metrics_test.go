package order

import (
	"context"
	"reflect"
	"testing"
)

func TestEmitSpotOrderRejectedCounterPreservesExactLabels(t *testing.T) {
	want := SpotRejectionLabels{
		Exchange:    1,
		Market:      1,
		Environment: 2,
		Code:        "SPOT_LIVE_ROLLOUT_GUARD",
		Source:      "preflight",
		Retryable:   false,
	}

	var got SpotRejectionLabels
	restore := SetSpotRejectionCounterHookForTest(func(labels SpotRejectionLabels) {
		got = labels
	})
	t.Cleanup(restore)

	EmitSpotOrderRejected(context.Background(), want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("labels = %#v, want %#v", got, want)
	}
}

func TestEmitSpotOrderRejectedCounterRejectsInvalidSource(t *testing.T) {
	called := false
	restore := SetSpotRejectionCounterHookForTest(func(SpotRejectionLabels) {
		called = true
	})
	t.Cleanup(restore)

	EmitSpotOrderRejected(context.Background(), SpotRejectionLabels{
		Exchange: 1, Market: 1, Environment: 1,
		Code: "SPOT_TEST", Source: "unknown", Retryable: true,
	})
	if called {
		t.Fatal("invalid source emitted a counter")
	}
}

package order

import (
	"context"
	"encoding/json"
	"strings"
	"sync"

	"github.com/hushine-tech/core-service/internal/logger"
)

const MetricSpotOrderRejectedTotal = "spot_order_rejected_total"

type SpotRejectionLabels struct {
	Exchange    int32  `json:"exchange"`
	Market      int32  `json:"market"`
	Environment int32  `json:"environment"`
	Code        string `json:"code"`
	Source      string `json:"source"`
	Retryable   bool   `json:"retryable"`
}

type spotRejectionMetricEvent struct {
	Kind   string `json:"kind"`
	Metric string `json:"metric"`
	Delta  int64  `json:"delta"`
	SpotRejectionLabels
}

var spotRejectionCounterObserver struct {
	sync.RWMutex
	hook func(SpotRejectionLabels)
}

// EmitSpotOrderRejected emits exactly one structured counter increment through
// the existing log pipeline. Metrics are deliberately best effort and cannot
// change order admission or recovery behavior.
func EmitSpotOrderRejected(ctx context.Context, labels SpotRejectionLabels) {
	labels.Code = strings.TrimSpace(labels.Code)
	labels.Source = strings.TrimSpace(labels.Source)
	if labels.Code == "" || !validOrderErrorSource(labels.Source) {
		return
	}

	payload, err := json.Marshal(spotRejectionMetricEvent{
		Kind:                "counter",
		Metric:              MetricSpotOrderRejectedTotal,
		Delta:               1,
		SpotRejectionLabels: labels,
	})
	if err == nil {
		logger.Info(ctx, "system", string(payload))
	}

	spotRejectionCounterObserver.RLock()
	hook := spotRejectionCounterObserver.hook
	spotRejectionCounterObserver.RUnlock()
	if hook != nil {
		hook(labels)
	}
}

func validOrderErrorSource(source string) bool {
	switch source {
	case "preflight", "risk", "adapter", "exchange", "reconciliation", "stop":
		return true
	default:
		return false
	}
}

// SetSpotRejectionCounterHookForTest installs an in-process observer and
// returns a restore function. It is exported only so service package tests can
// assert that every rejected Spot request increments the counter once.
func SetSpotRejectionCounterHookForTest(hook func(SpotRejectionLabels)) func() {
	spotRejectionCounterObserver.Lock()
	previous := spotRejectionCounterObserver.hook
	spotRejectionCounterObserver.hook = hook
	spotRejectionCounterObserver.Unlock()
	return func() {
		spotRejectionCounterObserver.Lock()
		spotRejectionCounterObserver.hook = previous
		spotRejectionCounterObserver.Unlock()
	}
}

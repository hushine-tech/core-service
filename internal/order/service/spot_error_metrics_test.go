package service

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/hushine-tech/core-service/internal/capability"
	"github.com/hushine-tech/core-service/internal/config"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	ordermetrics "github.com/hushine-tech/core-service/internal/order"
	"github.com/hushine-tech/core-service/internal/order/executor"
	"github.com/hushine-tech/core-service/internal/order/repository"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
)

func TestSpotOrderErrorDetailAndCounterClassification(t *testing.T) {
	tests := []struct {
		name          string
		environment   int32
		policy        config.SpotUSDTFlags
		riskDecision  orderrisk.Decision
		riskErr       error
		wantCode      string
		wantFilter    string
		wantSource    string
		wantRetryable bool
	}{
		{
			name: "capability disabled", environment: environmentDemo,
			wantCode: capability.CodeSpotCapabilityDisabled, wantSource: "preflight",
		},
		{
			name: "live rollout guard", environment: environmentLive,
			policy:   config.SpotUSDTFlags{Live: true},
			wantCode: capability.CodeSpotLiveRolloutGuard, wantSource: "preflight",
		},
		{
			name: "price tick", environment: environmentDemo,
			policy:       config.SpotUSDTFlags{Demo: true},
			riskDecision: rejectedSpotDecision("SPOT_PRICE_FILTER", "price is not aligned"),
			wantCode:     "SPOT_PRICE_FILTER", wantFilter: "PRICE_FILTER", wantSource: "risk",
		},
		{
			name: "notional", environment: environmentDemo,
			policy:       config.SpotUSDTFlags{Demo: true},
			riskDecision: rejectedSpotDecision("SPOT_MIN_NOTIONAL", "notional is too small"),
			wantCode:     "SPOT_MIN_NOTIONAL", wantFilter: "MIN_NOTIONAL", wantSource: "risk",
		},
		{
			name: "network timeout", environment: environmentDemo,
			policy:   config.SpotUSDTFlags{Demo: true},
			riskErr:  adapter.Error{Code: "BINANCE_NETWORK", Message: "timeout", Retryable: true},
			wantCode: "BINANCE_NETWORK", wantSource: "adapter", wantRetryable: true,
		},
		{
			name: "http 429", environment: environmentDemo,
			policy:   config.SpotUSDTFlags{Demo: true},
			riskErr:  adapter.Error{Code: "BINANCE_HTTP", HTTPStatus: http.StatusTooManyRequests, Message: "rate limited", Retryable: true},
			wantCode: "BINANCE_HTTP", wantSource: "exchange", wantRetryable: true,
		},
		{
			name: "http 500", environment: environmentDemo,
			policy:   config.SpotUSDTFlags{Demo: true},
			riskErr:  adapter.Error{Code: "BINANCE_HTTP", HTTPStatus: http.StatusInternalServerError, Message: "unavailable", Retryable: true},
			wantCode: "BINANCE_HTTP", wantSource: "exchange", wantRetryable: true,
		},
		{
			name: "permission", environment: environmentDemo,
			policy:   config.SpotUSDTFlags{Demo: true},
			riskErr:  adapter.Error{Code: adapter.CodeSpotAccountPermission, HTTPStatus: http.StatusUnauthorized, Message: "permission denied"},
			wantCode: adapter.CodeSpotAccountPermission, wantSource: "exchange",
		},
		{
			name: "malformed schema", environment: environmentDemo,
			policy:   config.SpotUSDTFlags{Demo: true},
			riskErr:  fmt.Errorf("decode myFilters response: unexpected end of JSON input"),
			wantCode: "SPOT_RISK_FACTS_UNAVAILABLE", wantSource: "adapter",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			meta := testOrderMeta(tc.environment)
			meta.Market = marketSpot
			metaGetter := &stubMetaGetter{meta: meta}
			router := &stubRouterExec{result: executor.OrderResult{ExchangeOrderID: "must-not-run"}}
			repo := &stubRepo{}
			gate := &stubRiskGate{decision: tc.riskDecision, err: tc.riskErr}
			svc := NewOrderGRPCService(metaGetter, router, repo)
			svc.SetRiskGate(gate)
			setTrustedUSDTSpotFacts(svc, "ETHUSDT")
			svc.SetProductCapabilityPolicy(capability.NewPolicy(tc.policy))

			var counters []ordermetrics.SpotRejectionLabels
			restore := ordermetrics.SetSpotRejectionCounterHookForTest(func(labels ordermetrics.SpotRejectionLabels) {
				counters = append(counters, labels)
			})
			t.Cleanup(restore)

			req := testPlaceOrderRequest()
			req.Market = marketSpot
			resp, err := svc.PlaceOrder(context.Background(), req)
			if err != nil {
				t.Fatalf("PlaceOrder: %v", err)
			}
			detail := resp.GetError()
			if detail.GetCode() != tc.wantCode || detail.GetFilterType() != tc.wantFilter || detail.GetSource() != tc.wantSource || detail.GetRetryable() != tc.wantRetryable {
				t.Fatalf("detail = %#v", detail)
			}
			if detail.GetVenueId() != meta.VenueID || detail.GetExchange() != meta.Exchange || detail.GetMarket() != meta.Market || detail.GetEnvironment() != meta.Environment || detail.GetSymbol() != "ETHUSDT" {
				t.Fatalf("route detail = %#v, meta = %#v", detail, meta)
			}
			if len(counters) != 1 {
				t.Fatalf("counter count = %d, want 1", len(counters))
			}
			got := counters[0]
			if got.Exchange != meta.Exchange || got.Market != meta.Market || got.Environment != meta.Environment || got.Code != tc.wantCode || got.Source != tc.wantSource || got.Retryable != tc.wantRetryable {
				t.Fatalf("counter = %#v", got)
			}
			if router.executeCalls != 0 || len(repo.intents) != 0 || len(repo.attempts) != 0 {
				t.Fatalf("rejection side effects: execute=%d intents=%d attempts=%d", router.executeCalls, len(repo.intents), len(repo.attempts))
			}
		})
	}
}

func rejectedSpotDecision(code, message string) orderrisk.Decision {
	return orderrisk.Decision{
		Status:     orderrisk.DecisionReject,
		ReasonCode: code,
		Violations: []orderrisk.Violation{{Code: code, Message: message}},
	}
}

func TestBuildPlaceOrderResponseClassifiesPersistedSpotFailures(t *testing.T) {
	tests := []struct {
		name          string
		status        string
		message       string
		wantCode      string
		wantFilter    string
		wantSource    string
		wantRetryable bool
	}{
		{name: "risk", status: attemptStatusRiskRejected, message: "SPOT_LOT_SIZE", wantCode: "SPOT_LOT_SIZE", wantFilter: "LOT_SIZE", wantSource: "risk"},
		{name: "rate limit", status: attemptStatusFailed, message: "BINANCE_HTTP: method=POST endpoint=/api/v3/order status=429: rate limited", wantCode: "BINANCE_HTTP", wantSource: "exchange", wantRetryable: true},
		{name: "server failure", status: attemptStatusFailed, message: "BINANCE_HTTP: method=POST endpoint=/api/v3/order status=503: unavailable", wantCode: "BINANCE_HTTP", wantSource: "exchange", wantRetryable: true},
		{name: "permission", status: attemptStatusFailed, message: "SPOT_ACCOUNT_PERMISSION status=401: denied", wantCode: "SPOT_ACCOUNT_PERMISSION", wantSource: "exchange"},
		{name: "schema", status: attemptStatusFailed, message: "BINANCE_RESPONSE_SCHEMA: malformed JSON", wantCode: "BINANCE_RESPONSE_SCHEMA", wantSource: "adapter"},
		{name: "ambiguous acceptance", status: attemptStatusRecoveryFailed, message: "recovery query failed", wantCode: "ORDER_ACCEPTANCE_RECOVERY_REQUIRED", wantSource: "reconciliation", wantRetryable: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp := buildPlaceOrderResponse(repository.OrderAttempt{
				Status: tc.status, ErrorMessage: tc.message,
				VenueID: 10, Exchange: exchangeBinance, Market: marketSpot,
				Environment: environmentDemo, Symbol: "BTCUSDT",
			}, nil, nil)
			detail := resp.GetError()
			if detail.GetCode() != tc.wantCode || detail.GetFilterType() != tc.wantFilter || detail.GetSource() != tc.wantSource || detail.GetRetryable() != tc.wantRetryable {
				t.Fatalf("detail = %#v", detail)
			}
			if resp.GetErrorMessage() != tc.message {
				t.Fatalf("legacy error_message = %q, want %q", resp.GetErrorMessage(), tc.message)
			}
		})
	}
}

func TestRejectedSpotExchangeResultEmitsOneCounter(t *testing.T) {
	meta := testOrderMeta(environmentDemo)
	meta.Market = marketSpot
	gate := &stubRiskGate{decision: orderrisk.Decision{Status: orderrisk.DecisionAllow}}
	router := &stubRouterExec{result: executor.OrderResult{
		Status:       attemptStatusFailed,
		ErrorMessage: "BINANCE_HTTP: method=POST endpoint=/api/v3/order status=429: rate limited",
	}}
	svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, router, &stubRepo{})
	svc.SetRiskGate(gate)
	setTrustedUSDTSpotFacts(svc, "ETHUSDT")
	svc.SetProductCapabilityPolicy(capability.NewPolicy(config.SpotUSDTFlags{Demo: true}))

	var counters []ordermetrics.SpotRejectionLabels
	restore := ordermetrics.SetSpotRejectionCounterHookForTest(func(labels ordermetrics.SpotRejectionLabels) {
		counters = append(counters, labels)
	})
	t.Cleanup(restore)

	req := testPlaceOrderRequest()
	req.Market = marketSpot
	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if resp.GetError().GetCode() != "BINANCE_HTTP" || !resp.GetError().GetRetryable() || resp.GetError().GetSource() != "exchange" {
		t.Fatalf("error = %#v", resp.GetError())
	}
	if len(counters) != 1 || counters[0].Code != "BINANCE_HTTP" || !counters[0].Retryable {
		t.Fatalf("counters = %#v", counters)
	}
}

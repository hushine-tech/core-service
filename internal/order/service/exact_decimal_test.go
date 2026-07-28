package service

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/gen/orderv1"
	"github.com/hushine-tech/core-service/internal/capability"
	"github.com/hushine-tech/core-service/internal/config"
	"github.com/hushine-tech/core-service/internal/domain"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/order/executor"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
	"github.com/hushine-tech/core-service/internal/order/repository"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
)

func TestSpotOrderUsesExactDecimalEndToEnd(t *testing.T) {
	meta := testOrderMeta(environmentBacktest)
	meta.Market = marketPerpetualFutures
	metaGetter := &stubMetaGetter{meta: meta}
	router := &stubRouterExec{result: executor.OrderResult{
		ExchangeOrderID: "exact-1",
		Symbol:          "BTCUSDT",
		Side:            "BUY",
		Status:          "NEW",
	}}
	repo := &stubRepo{}
	svc := NewOrderGRPCService(metaGetter, router, repo)
	priceDecimal := "49999.990000000000000000"
	req := &orderv1.PlaceOrderRequest{
		PortfolioId:      1,
		Exchange:         exchangeBinance,
		Market:           marketPerpetualFutures,
		Symbol:           "BTCUSDT",
		Side:             "BUY",
		OrderType:        "LIMIT",
		QtyDecimal:       "9007199254740993.00000000",
		PriceDecimal:     &priceDecimal,
		MarkPriceDecimal: "50000.000000000000000000",
	}

	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if resp.GetError() != nil {
		t.Fatalf("response error = %+v", resp.GetError())
	}
	if router.executeCalls != 1 {
		t.Fatalf("execute calls=%d, want 1", router.executeCalls)
	}
	if router.lastReq.QtyDecimal != req.GetQtyDecimal() || router.lastReq.PriceDecimal == nil || *router.lastReq.PriceDecimal != priceDecimal || router.lastReq.MarkPriceDecimal != req.GetMarkPriceDecimal() {
		t.Fatalf("executor exact decimals=%+v", router.lastReq)
	}
	if len(repo.intents) != 1 || repo.intents[0].RequestedQtyDecimal != req.GetQtyDecimal() || repo.intents[0].RequestedPriceDecimal == nil || *repo.intents[0].RequestedPriceDecimal != priceDecimal {
		t.Fatalf("intent exact decimals=%+v", repo.intents)
	}
	if len(repo.attempts) != 1 || repo.attempts[0].RequestedQtyDecimal != req.GetQtyDecimal() || repo.attempts[0].MarkPriceDecimal != req.GetMarkPriceDecimal() {
		t.Fatalf("attempt exact decimals=%+v", repo.attempts)
	}
}

func TestSpotExactExecutionFactsSurvivePersistenceAndProtoMapping(t *testing.T) {
	price := "0.00000001"
	meta := testOrderMeta(environmentDemo)
	attempt := repository.OrderAttempt{
		AttemptID: "attempt-exact-result", IntentID: "intent-exact-result", PortfolioID: 1,
		VenueID: meta.VenueID, UserID: meta.UserID, Environment: environmentDemo,
		Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot),
		Symbol: "ETHUSDT", Side: "BUY", RequestedQty: 9007199254740992,
		RequestedQtyDecimal: "9007199254740993.00000000",
	}
	result := executor.OrderResult{
		ExchangeOrderID: "exact-order", Symbol: "ETHUSDT", Side: "BUY", Status: "FILLED",
		OrigQty: 9007199254740992, OrigQtyDecimal: "9007199254740993.00000000",
		ExecutedQty: 9007199254740992, ExecutedQtyDecimal: "9007199254740993.00000000",
		RemainingQtyDecimal: "0", AvgPrice: 0.00000001, AvgPriceDecimal: "0.00000001",
		Price: 0.00000001, PriceDecimal: &price, CumulativeQuoteQtyDecimal: "90071992.547409930000000000",
		Fills: []executor.FillResult{{
			ExchangeTradeID: "exact-trade", Qty: 9007199254740992, QtyDecimal: "9007199254740993.00000000",
			FillPrice: 0.00000001, FillPriceDecimal: "0.00000001", Fee: 0.00000001,
			FeeDecimal: "0.00000001", QuoteQty: 90071992.54740992,
			QuoteQtyDecimal: "90071992.547409930000000000", FeeAsset: "BNB",
		}},
	}
	order, fills := buildPersistedExecution(meta, attempt, 9, "sess-exact", int32(domain.MarketSpot), result, time.Unix(1, 0).UTC())
	if order.OrigQtyDecimal != result.OrigQtyDecimal || order.ExecutedQtyDecimal != result.ExecutedQtyDecimal ||
		order.PriceDecimal == nil || *order.PriceDecimal != price || order.CumulativeQuoteQtyDecimal != result.CumulativeQuoteQtyDecimal {
		t.Fatalf("persisted order = %#v", order)
	}
	if len(fills) != 1 || fills[0].QtyDecimal != result.Fills[0].QtyDecimal ||
		fills[0].FeeDecimal != result.Fills[0].FeeDecimal || fills[0].QuoteQtyDecimal != result.Fills[0].QuoteQtyDecimal || fills[0].FeeAsset != "BNB" {
		t.Fatalf("persisted fills = %#v", fills)
	}
	orderProto := toProtoOrder(*order)
	fillProto := toProtoFill(fills[0])
	if orderProto.GetOrigQtyDecimal() != result.OrigQtyDecimal || orderProto.GetPriceDecimal() != price ||
		orderProto.GetCumulativeQuoteQtyDecimal() != result.CumulativeQuoteQtyDecimal ||
		fillProto.GetQtyDecimal() != result.Fills[0].QtyDecimal || fillProto.GetFeeAsset() != "BNB" ||
		fillProto.GetQuoteQtyDecimal() != result.Fills[0].QuoteQtyDecimal {
		t.Fatalf("proto order=%#v fill=%#v", orderProto, fillProto)
	}
	lifecycleProto := toProtoLifecycleEvent(lifecycle.Event{
		FillDelta: lifecycle.FillDelta{
			QtyDecimal: result.Fills[0].QtyDecimal, FillPriceDecimal: result.Fills[0].FillPriceDecimal,
			FeeDecimal: result.Fills[0].FeeDecimal, QuoteQtyDecimal: result.Fills[0].QuoteQtyDecimal,
		},
		OrderState: lifecycle.OrderState{
			OrigQtyDecimal: result.OrigQtyDecimal, ExecutedQtyDecimal: result.ExecutedQtyDecimal,
			RemainingQtyDecimal: result.RemainingQtyDecimal, AvgPriceDecimal: result.AvgPriceDecimal,
			PriceDecimal: result.PriceDecimal, CumulativeQuoteQtyDecimal: result.CumulativeQuoteQtyDecimal,
		},
	})
	if lifecycleProto.GetFillDelta().GetQuoteQtyDecimal() != result.Fills[0].QuoteQtyDecimal ||
		lifecycleProto.GetOrderState().GetCumulativeQuoteQtyDecimal() != result.CumulativeQuoteQtyDecimal {
		t.Fatalf("lifecycle proto = %#v", lifecycleProto)
	}
}

func TestPlaceOrderRejectsLiveSpotBeforeRiskAuditOrExecution(t *testing.T) {
	meta := testOrderMeta(environmentLive)
	meta.Market = marketSpot
	metaGetter := &stubMetaGetter{meta: meta}
	router := &stubRouterExec{}
	repo := &stubRepo{}
	gate := &stubRiskGate{decision: orderrisk.Decision{Status: orderrisk.DecisionAllow}}
	svc := NewOrderGRPCService(metaGetter, router, repo)
	svc.SetRiskGate(gate)
	svc.SetProductCapabilityPolicy(capability.NewPolicy(config.SpotUSDTFlags{Live: true}))
	req := testPlaceOrderRequest()
	req.Market = marketSpot

	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if resp.GetError().GetCode() != capability.CodeSpotLiveRolloutGuard || resp.GetError().GetEnvironment() != environmentLive || resp.GetError().GetSource() != "preflight" {
		t.Fatalf("error=%+v", resp.GetError())
	}
	if metaGetter.getCalls != 1 || len(metaGetter.validatedSessions) != 0 || gate.calls != 0 || router.executeCalls != 0 || len(repo.intents) != 0 || len(repo.attempts) != 0 {
		t.Fatalf("side effects: meta=%d sessions=%d risk=%d execute=%d intents=%d attempts=%d", metaGetter.getCalls, len(metaGetter.validatedSessions), gate.calls, router.executeCalls, len(repo.intents), len(repo.attempts))
	}
}

func TestPlaceOrderCapabilityPolicyAndFuturesIsolation(t *testing.T) {
	t.Run("demo spot disabled for running session", func(t *testing.T) {
		meta := testOrderMeta(environmentDemo)
		meta.Market = marketSpot
		metaGetter := &stubMetaGetter{meta: meta}
		router := &stubRouterExec{}
		repo := &stubRepo{}
		svc := NewOrderGRPCService(metaGetter, router, repo)
		req := testPlaceOrderRequest()
		req.Market = marketSpot
		req.SessionId = "still-running"

		resp, err := svc.PlaceOrder(context.Background(), req)
		if err != nil {
			t.Fatalf("PlaceOrder: %v", err)
		}
		if resp.GetError().GetCode() != capability.CodeSpotCapabilityDisabled {
			t.Fatalf("error=%+v", resp.GetError())
		}
		if len(metaGetter.validatedSessions) != 0 || router.executeCalls != 0 || len(repo.intents) != 0 {
			t.Fatalf("disabled order had side effects")
		}
	})

	t.Run("live futures remains admitted", func(t *testing.T) {
		metaGetter := &stubMetaGetter{meta: testOrderMeta(environmentLive)}
		router := &stubRouterExec{result: executor.OrderResult{ExchangeOrderID: "f-live", Symbol: "ETHUSDT", Side: "BUY", Status: "NEW"}}
		repo := &stubRepo{}
		svc := NewOrderGRPCService(metaGetter, router, repo)

		resp, err := svc.PlaceOrder(context.Background(), testPlaceOrderRequest())
		if err != nil {
			t.Fatalf("PlaceOrder: %v", err)
		}
		if resp.GetError() != nil || router.executeCalls != 1 || len(repo.intents) != 1 {
			t.Fatalf("response=%+v execute=%d intents=%d", resp, router.executeCalls, len(repo.intents))
		}
	})
}

func TestSpotCapabilityGuardPrecedesAuditableContractFailure(t *testing.T) {
	for _, environment := range []int32{environmentDemo, environmentLive} {
		t.Run(fmt.Sprintf("environment_%d", environment), func(t *testing.T) {
			meta := testOrderMeta(environment)
			meta.Market = marketSpot
			metaGetter := &stubMetaGetter{meta: meta}
			router := &stubRouterExec{}
			repo := &stubRepo{}
			svc := NewOrderGRPCService(metaGetter, router, repo)
			if environment == environmentLive {
				svc.SetProductCapabilityPolicy(capability.NewPolicy(config.SpotUSDTFlags{Live: true}))
			}
			req := testPlaceOrderRequest()
			req.Market = marketSpot
			req.OrderType = "LIMIT"
			req.TimeInForce = "GTX"
			price := 2500.0
			req.Price = &price

			resp, err := svc.PlaceOrder(context.Background(), req)
			if err != nil {
				t.Fatalf("PlaceOrder: %v", err)
			}
			wantCode := capability.CodeSpotCapabilityDisabled
			if environment == environmentLive {
				wantCode = capability.CodeSpotLiveRolloutGuard
			}
			if resp.GetError().GetCode() != wantCode {
				t.Fatalf("error = %#v, want %s", resp.GetError(), wantCode)
			}
			if router.executeCalls != 0 || len(repo.intents) != 0 || len(repo.attempts) != 0 {
				t.Fatalf("guard side effects: execute=%d intents=%d attempts=%d", router.executeCalls, len(repo.intents), len(repo.attempts))
			}
		})
	}
}

func TestPlaceOrderRejectsSpotRiskBeforeOrderAudit(t *testing.T) {
	meta := testOrderMeta(environmentDemo)
	meta.Market = marketSpot
	metaGetter := &stubMetaGetter{meta: meta}
	router := &stubRouterExec{}
	repo := &stubRepo{}
	gate := &stubRiskGate{decision: orderrisk.Decision{
		Status: orderrisk.DecisionReject, ReasonCode: "SPOT_LOT_SIZE",
		Violations: []orderrisk.Violation{{Code: "SPOT_LOT_SIZE", Message: "quantity is not aligned"}},
	}}
	svc := NewOrderGRPCService(metaGetter, router, repo)
	svc.SetRiskGate(gate)
	setTrustedUSDTSpotFacts(svc, "ETHUSDT")
	svc.SetProductCapabilityPolicy(capability.NewPolicy(config.SpotUSDTFlags{Demo: true}))
	req := testPlaceOrderRequest()
	req.Market = marketSpot

	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if resp.GetError().GetCode() != "SPOT_LOT_SIZE" || resp.GetError().GetSource() != "risk" {
		t.Fatalf("response=%+v", resp)
	}
	if gate.calls != 1 || router.executeCalls != 0 || len(repo.intents) != 0 || len(repo.attempts) != 0 {
		t.Fatalf("risk=%d execute=%d intents=%d attempts=%d", gate.calls, router.executeCalls, len(repo.intents), len(repo.attempts))
	}
}

func TestPlaceOrderEnforcesTrustedSpotQuoteBeforeCustomRiskGate(t *testing.T) {
	for _, tc := range []struct {
		name        string
		environment int32
		flags       config.SpotUSDTFlags
	}{
		{
			name:        "backtest",
			environment: environmentBacktest,
			flags:       config.SpotUSDTFlags{Backtest: true},
		},
		{
			name:        "demo",
			environment: environmentDemo,
			flags:       config.SpotUSDTFlags{Demo: true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := testOrderMeta(tc.environment)
			meta.Market = marketSpot
			metaGetter := &stubMetaGetter{meta: meta}
			router := &stubRouterExec{}
			repo := &stubRepo{}
			gate := &stubRiskGate{
				decision: orderrisk.Decision{
					Status: orderrisk.DecisionAllow,
				},
			}
			svc := NewOrderGRPCService(metaGetter, router, repo)
			svc.SetRiskGate(gate)
			svc.SetSpotFactsReader(orderSpotFactsReader{
				facts: orderrisk.SpotRiskFacts{
					Metadata: exchangeadapter.SpotSymbolRule{
						Symbol:     "BTCUSDC",
						BaseAsset:  "BTC",
						QuoteAsset: "USDC",
					},
				},
			})
			svc.SetProductCapabilityPolicy(capability.NewPolicy(tc.flags))
			req := testPlaceOrderRequest()
			req.Market = marketSpot
			req.Symbol = "BTCUSDC"

			resp, err := svc.PlaceOrder(context.Background(), req)
			if err != nil {
				t.Fatalf("PlaceOrder: %v", err)
			}
			if resp.GetError().GetCode() != "SPOT_QUOTE_UNSUPPORTED" ||
				resp.GetError().GetSource() != "preflight" {
				t.Fatalf(
					"response error=%+v, want SPOT_QUOTE_UNSUPPORTED from preflight",
					resp.GetError(),
				)
			}
			if gate.calls != 0 || router.executeCalls != 0 ||
				len(repo.intents) != 0 || len(repo.attempts) != 0 {
				t.Fatalf(
					"non-USDT admission side effects: risk=%d execute=%d intents=%d attempts=%d",
					gate.calls,
					router.executeCalls,
					len(repo.intents),
					len(repo.attempts),
				)
			}
		})
	}
}

func TestPlaceOrderEnforcesTrustedSpotTradingCapabilityBeforeCustomRiskGate(t *testing.T) {
	for _, tc := range []struct {
		name     string
		mutate   func(*exchangeadapter.SpotSymbolRule)
		wantCode string
	}{
		{
			name: "symbol is not trading",
			mutate: func(rule *exchangeadapter.SpotSymbolRule) {
				rule.Status = "BREAK"
			},
			wantCode: "SPOT_SYMBOL_NOT_TRADING",
		},
		{
			name: "spot trading is disabled",
			mutate: func(rule *exchangeadapter.SpotSymbolRule) {
				rule.SpotTradingAllowed = false
			},
			wantCode: "SPOT_TRADING_DISABLED",
		},
		{
			name: "market order is unsupported",
			mutate: func(rule *exchangeadapter.SpotSymbolRule) {
				rule.OrderTypes = []string{"LIMIT"}
			},
			wantCode: "SPOT_ORDER_TYPE_UNSUPPORTED",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := testOrderMeta(environmentDemo)
			meta.Market = marketSpot
			metaGetter := &stubMetaGetter{meta: meta}
			router := &stubRouterExec{}
			repo := &stubRepo{}
			gate := &stubRiskGate{
				decision: orderrisk.Decision{Status: orderrisk.DecisionAllow},
			}
			rule := exchangeadapter.SpotSymbolRule{
				Symbol:             "ETHUSDT",
				Status:             "TRADING",
				BaseAsset:          "ETH",
				QuoteAsset:         "USDT",
				SpotTradingAllowed: true,
				OrderTypes:         []string{"MARKET"},
			}
			tc.mutate(&rule)

			svc := NewOrderGRPCService(metaGetter, router, repo)
			svc.SetRiskGate(gate)
			svc.SetSpotFactsReader(orderSpotFactsReader{
				facts: orderrisk.SpotRiskFacts{Metadata: rule},
			})
			svc.SetProductCapabilityPolicy(capability.NewPolicy(
				config.SpotUSDTFlags{Demo: true},
			))
			req := testPlaceOrderRequest()
			req.Market = marketSpot

			resp, err := svc.PlaceOrder(context.Background(), req)
			if err != nil {
				t.Fatalf("PlaceOrder: %v", err)
			}
			if resp.GetError().GetCode() != tc.wantCode ||
				resp.GetError().GetSource() != "preflight" {
				t.Fatalf(
					"response error=%+v, want %s from preflight",
					resp.GetError(),
					tc.wantCode,
				)
			}
			if gate.calls != 0 || router.executeCalls != 0 ||
				len(repo.intents) != 0 || len(repo.attempts) != 0 {
				t.Fatalf(
					"capability admission side effects: risk=%d execute=%d intents=%d attempts=%d",
					gate.calls,
					router.executeCalls,
					len(repo.intents),
					len(repo.attempts),
				)
			}
		})
	}
}

func TestPlaceOrderRequiresTrustedSpotFactsBeforeCustomRiskGate(t *testing.T) {
	meta := testOrderMeta(environmentDemo)
	meta.Market = marketSpot
	metaGetter := &stubMetaGetter{meta: meta}
	router := &stubRouterExec{}
	repo := &stubRepo{}
	gate := &stubRiskGate{
		decision: orderrisk.Decision{Status: orderrisk.DecisionAllow},
	}
	svc := NewOrderGRPCService(metaGetter, router, repo)
	svc.SetRiskGate(gate)
	svc.SetProductCapabilityPolicy(capability.NewPolicy(
		config.SpotUSDTFlags{Demo: true},
	))
	req := testPlaceOrderRequest()
	req.Market = marketSpot

	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if resp.GetError().GetCode() != "SPOT_RISK_FACTS_UNAVAILABLE" ||
		resp.GetError().GetSource() != "preflight" ||
		!resp.GetError().GetRetryable() {
		t.Fatalf(
			"response error=%+v, want retryable trusted-facts rejection",
			resp.GetError(),
		)
	}
	if gate.calls != 0 || router.executeCalls != 0 ||
		len(repo.intents) != 0 || len(repo.attempts) != 0 {
		t.Fatalf(
			"missing-facts admission side effects: risk=%d execute=%d intents=%d attempts=%d",
			gate.calls,
			router.executeCalls,
			len(repo.intents),
			len(repo.attempts),
		)
	}
}

func TestPlaceOrderReusesTrustedSpotFactsForRiskReview(t *testing.T) {
	meta := testOrderMeta(environmentDemo)
	meta.Market = marketSpot
	metaGetter := &stubMetaGetter{meta: meta}
	router := &stubRouterExec{result: executor.OrderResult{
		ExchangeOrderID: "spot-trusted-facts",
		Symbol:          "ETHUSDT",
		Side:            "BUY",
		Status:          "NEW",
	}}
	repo := &stubRepo{}
	reader := &countingOrderSpotFactsReader{
		facts: orderrisk.SpotRiskFacts{
			Metadata: exchangeadapter.SpotSymbolRule{
				Symbol:              "ETHUSDT",
				Status:              "TRADING",
				BaseAsset:           "ETH",
				QuoteAsset:          "USDT",
				BaseAssetPrecision:  8,
				QuoteAssetPrecision: 8,
				SpotTradingAllowed:  true,
				OrderTypes:          []string{"MARKET"},
				Filters: []exchangeadapter.SymbolFilter{
					{
						FilterType: "LOT_SIZE",
						MinQty:     "0.00001",
						MaxQty:     "9000",
						StepSize:   "0.00001",
					},
					{
						FilterType:    "MIN_NOTIONAL",
						MinNotional:   "5",
						ApplyToMarket: true,
					},
				},
			},
			ReferencePriceDecimal: "2500",
		},
	}
	svc := NewOrderGRPCService(metaGetter, router, repo)
	svc.SetSpotFactsReader(reader)
	svc.SetRiskGate(orderrisk.NewDefaultGate(orderrisk.DefaultGateConfig{
		SnapshotReader: orderSnapshotReader{snapshot: orderrisk.Snapshot{
			Balances: []orderrisk.Balance{{
				Asset:            "USDT",
				AvailableDecimal: "10000",
			}},
		}},
		SpotFactsReader: reader,
	}))
	svc.SetProductCapabilityPolicy(capability.NewPolicy(
		config.SpotUSDTFlags{Demo: true},
	))
	req := testPlaceOrderRequest()
	req.Market = marketSpot

	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if resp.GetError() != nil || router.executeCalls != 1 {
		t.Fatalf(
			"response=%+v execute=%d",
			resp,
			router.executeCalls,
		)
	}
	if reader.calls != 1 {
		t.Fatalf(
			"trusted Spot facts reads=%d, want exactly one",
			reader.calls,
		)
	}
}

type orderSnapshotReader struct {
	snapshot orderrisk.Snapshot
}

func (r orderSnapshotReader) ReadSnapshot(
	context.Context,
	orderrisk.SnapshotRequest,
) (orderrisk.Snapshot, error) {
	return r.snapshot, nil
}

type orderSpotFactsReader struct {
	facts orderrisk.SpotRiskFacts
}

func (r orderSpotFactsReader) ReadSpotRiskFacts(context.Context, orderrisk.ReviewRequest) (orderrisk.SpotRiskFacts, error) {
	return r.facts, nil
}

type countingOrderSpotFactsReader struct {
	facts orderrisk.SpotRiskFacts
	calls int
}

func (r *countingOrderSpotFactsReader) ReadSpotRiskFacts(
	context.Context,
	orderrisk.ReviewRequest,
) (orderrisk.SpotRiskFacts, error) {
	r.calls++
	return r.facts, nil
}

func setTrustedUSDTSpotFacts(
	svc *OrderGRPCService,
	symbol string,
) {
	svc.SetSpotFactsReader(orderSpotFactsReader{
		facts: orderrisk.SpotRiskFacts{
			Metadata: exchangeadapter.SpotSymbolRule{
				Symbol:             symbol,
				Status:             "TRADING",
				BaseAsset:          "TEST_ASSET",
				QuoteAsset:         "USDT",
				SpotTradingAllowed: true,
				OrderTypes:         []string{"MARKET", "LIMIT"},
			},
		},
	})
}

func TestPlaceOrderRejectsDecimalConflictBeforeSideEffects(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*orderv1.PlaceOrderRequest)
		code   string
	}{
		{name: "quantity conflict", mutate: func(req *orderv1.PlaceOrderRequest) {
			req.QtyDecimal = "1.25"
			req.Qty = 1.5
		}, code: "ORDER_DECIMAL_CONFLICT"},
		{name: "price conflict", mutate: func(req *orderv1.PlaceOrderRequest) {
			exact := "100.00"
			legacy := 101.0
			req.OrderType = "LIMIT"
			req.PriceDecimal = &exact
			req.Price = &legacy
		}, code: "ORDER_DECIMAL_CONFLICT"},
		{name: "mark conflict", mutate: func(req *orderv1.PlaceOrderRequest) {
			req.MarkPriceDecimal = "2500.00"
			req.MarkPrice = 2501
		}, code: "ORDER_DECIMAL_CONFLICT"},
		{name: "numeric 38 18 overflow", mutate: func(req *orderv1.PlaceOrderRequest) {
			req.Qty = 0
			req.QtyDecimal = "999999999999999999999"
		}, code: "ORDER_DECIMAL_OUT_OF_RANGE"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			metaGetter := &stubMetaGetter{meta: testOrderMeta(environmentBacktest)}
			router := &stubRouterExec{}
			repo := &stubRepo{}
			svc := NewOrderGRPCService(metaGetter, router, repo)
			req := testPlaceOrderRequest()
			tc.mutate(req)

			resp, err := svc.PlaceOrder(context.Background(), req)
			if err != nil {
				t.Fatalf("PlaceOrder: %v", err)
			}
			if resp.GetError().GetCode() != tc.code {
				t.Fatalf("error=%+v, want code %s", resp.GetError(), tc.code)
			}
			if metaGetter.getCalls != 0 || len(metaGetter.validatedSessions) != 0 || router.executeCalls != 0 || len(repo.intents) != 0 || len(repo.attempts) != 0 {
				t.Fatalf("side effects: meta=%d sessions=%d execute=%d intents=%d attempts=%d", metaGetter.getCalls, len(metaGetter.validatedSessions), router.executeCalls, len(repo.intents), len(repo.attempts))
			}
		})
	}
}

func TestPlaceOrderLegacyDecimalsAreConvertedOnce(t *testing.T) {
	metaGetter := &stubMetaGetter{meta: testOrderMeta(environmentBacktest)}
	router := &stubRouterExec{result: executor.OrderResult{ExchangeOrderID: "legacy-1", Symbol: "ETHUSDT", Side: "BUY", Status: "NEW"}}
	repo := &stubRepo{}
	svc := NewOrderGRPCService(metaGetter, router, repo)
	req := testPlaceOrderRequest()

	if _, err := svc.PlaceOrder(context.Background(), req); err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if router.lastReq.QtyDecimal != "1" || router.lastReq.MarkPriceDecimal != "2500" {
		t.Fatalf("executor decimals=%+v", router.lastReq)
	}
	if repo.intents[0].RequestedQtyDecimal != "1" || repo.attempts[0].MarkPriceDecimal != "2500" {
		t.Fatalf("repository decimals intent=%+v attempt=%+v", repo.intents[0], repo.attempts[0])
	}
}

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
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestSpotOrderUsesExactDecimalEndToEnd(t *testing.T) {
	meta := testOrderMeta(environmentBacktest)
	meta.Market = marketPerpetualFutures
	metaGetter := &stubMetaGetter{meta: meta}
	priceDecimal := "49999.990000000000000000"
	router := &stubRouterExec{result: executor.OrderResult{
		ExchangeOrderID:           "exact-1",
		ClientOrderID:             exchangeEchoClientOrderID,
		Symbol:                    "BTCUSDT",
		Side:                      "BUY",
		Status:                    "NEW",
		OrigQtyDecimal:            "9007199254740993.00000000",
		ExecutedQtyDecimal:        "0",
		RemainingQtyDecimal:       "9007199254740993.00000000",
		AvgPriceDecimal:           "0",
		PriceDecimal:              &priceDecimal,
		CumulativeQuoteQtyDecimal: "0",
	}}
	repo := &stubRepo{}
	svc := NewOrderGRPCService(metaGetter, router, repo)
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

func TestExactDecimalPlaceOrderRequestContainsNoParallelFloatFields(t *testing.T) {
	fields := (&orderv1.PlaceOrderRequest{}).ProtoReflect().Descriptor().Fields()

	for _, name := range []protoreflect.Name{"qty_decimal", "price_decimal", "mark_price_decimal"} {
		if fields.ByName(name) == nil {
			t.Errorf("PlaceOrderRequest lost exact field %s", name)
		}
	}
	for _, name := range []protoreflect.Name{"qty", "price", "mark_price"} {
		if fields.ByName(name) != nil {
			t.Errorf("PlaceOrderRequest still exposes parallel legacy field %s", name)
		}
	}
}

func TestSpotExactExecutionFactsSurvivePersistenceAndProtoMapping(t *testing.T) {
	price := "0.00000001"
	meta := testOrderMeta(environmentDemo)
	attempt := repository.OrderAttempt{
		AttemptID: "attempt-exact-result", IntentID: "intent-exact-result", PortfolioID: 1,
		VenueID: meta.VenueID, UserID: meta.UserID, Environment: environmentDemo,
		Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot),
		Symbol: "ETHUSDT", Side: "BUY", ClientOrderID: "exact-client",
		RequestedQtyDecimal: "9007199254740993.00000000",
	}
	result := executor.OrderResult{
		ExchangeOrderID: "exact-order", ClientOrderID: "exact-client", Symbol: "ETHUSDT", Side: "BUY", Status: "FILLED",
		OrigQtyDecimal: "9007199254740993.00000000", ExecutedQtyDecimal: "9007199254740993.00000000",
		RemainingQtyDecimal: "0", AvgPriceDecimal: "0.00000001",
		PriceDecimal: &price, CumulativeQuoteQtyDecimal: "90071992.547409930000000000",
		Fills: []executor.FillResult{{
			ExchangeTradeID: "exact-trade", ExchangeOrderID: "exact-order", Symbol: "ETHUSDT", QtyDecimal: "9007199254740993.00000000",
			FillPriceDecimal: "0.00000001", FeeDecimal: "0.00000001",
			QuoteQtyDecimal: "90071992.547409930000000000", FeeAsset: "BNB",
			TradeTime: time.UnixMilli(1700000000001).UTC(),
		}},
	}
	order, fills, err := buildPersistedExecution(attempt, 9, "sess-exact", int32(domain.MarketSpot), result, time.Unix(1, 0).UTC())
	if err != nil {
		t.Fatalf("buildPersistedExecution: %v", err)
	}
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
		router := &stubRouterExec{result: executor.OrderResult{
			ExchangeOrderID: "f-live", ClientOrderID: exchangeEchoClientOrderID, Symbol: "ETHUSDT", Side: "BUY", Status: "NEW",
			OrigQtyDecimal: "1", ExecutedQtyDecimal: "0", RemainingQtyDecimal: "1",
			AvgPriceDecimal: "0", CumulativeQuoteQtyDecimal: "0",
		}}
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
			price := "2500"
			req.PriceDecimal = &price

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
		ExchangeOrderID: "spot-trusted-facts", ClientOrderID: exchangeEchoClientOrderID, Symbol: "ETHUSDT", Side: "BUY", Status: "NEW",
		OrigQtyDecimal: "1", ExecutedQtyDecimal: "0", RemainingQtyDecimal: "1",
		AvgPriceDecimal: "0", CumulativeQuoteQtyDecimal: "0",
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

func TestExactDecimalRequestRejectsMissingBusinessValues(t *testing.T) {
	metaGetter := &stubMetaGetter{meta: testOrderMeta(environmentBacktest)}
	router := &stubRouterExec{}
	repo := &stubRepo{}
	svc := NewOrderGRPCService(metaGetter, router, repo)
	req := testPlaceOrderRequest()
	req.QtyDecimal = ""
	req.MarkPriceDecimal = ""

	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if resp.GetError().GetCode() != "ORDER_DECIMAL_OUT_OF_RANGE" {
		t.Fatalf("request without exact decimals was not rejected: response=%+v", resp)
	}
	if metaGetter.getCalls != 0 || router.executeCalls != 0 || len(repo.intents) != 0 || len(repo.attempts) != 0 {
		t.Fatalf("request without exact decimals had side effects: meta=%d execute=%d intents=%d attempts=%d",
			metaGetter.getCalls, router.executeCalls, len(repo.intents), len(repo.attempts))
	}
}

func TestExactDecimalRequestRejectsMissingOrInvalidValuesWithoutSideEffects(t *testing.T) {
	invalidPrice := "1e3"
	emptyPrice := ""
	for _, tc := range []struct {
		name   string
		mutate func(*orderv1.PlaceOrderRequest)
	}{
		{name: "missing quantity", mutate: func(req *orderv1.PlaceOrderRequest) { req.QtyDecimal = "" }},
		{name: "invalid quantity", mutate: func(req *orderv1.PlaceOrderRequest) { req.QtyDecimal = "1e-3" }},
		{name: "missing optional price text when present", mutate: func(req *orderv1.PlaceOrderRequest) {
			req.PriceDecimal = &emptyPrice
		}},
		{name: "invalid price", mutate: func(req *orderv1.PlaceOrderRequest) { req.PriceDecimal = &invalidPrice }},
		{name: "missing mark price", mutate: func(req *orderv1.PlaceOrderRequest) { req.MarkPriceDecimal = "" }},
		{name: "invalid mark price", mutate: func(req *orderv1.PlaceOrderRequest) { req.MarkPriceDecimal = " 2500" }},
	} {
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
			if resp.GetError().GetCode() != "ORDER_DECIMAL_OUT_OF_RANGE" {
				t.Fatalf("response=%+v, want exact decimal rejection", resp)
			}
			if metaGetter.getCalls != 0 || router.executeCalls != 0 || len(repo.intents) != 0 || len(repo.attempts) != 0 {
				t.Fatalf("invalid exact value had side effects: meta=%d execute=%d intents=%d attempts=%d",
					metaGetter.getCalls, router.executeCalls, len(repo.intents), len(repo.attempts))
			}
		})
	}
}

func TestExecutionResultInvalidExactDecimalsFailClosed(t *testing.T) {
	validOrder := executor.OrderResult{
		ExchangeOrderID: "exchange-invalid-exact", ClientOrderID: exchangeEchoClientOrderID, Symbol: "ETHUSDT", Side: "BUY", Status: "FILLED",
		OrigQtyDecimal: "1", ExecutedQtyDecimal: "1", RemainingQtyDecimal: "0",
		AvgPriceDecimal: "2500", CumulativeQuoteQtyDecimal: "2500",
	}
	invalidOrder := validOrder
	invalidOrder.OrigQtyDecimal = ""
	invalidFill := validOrder
	invalidFill.Fills = []executor.FillResult{{
		ExchangeTradeID: "trade-invalid-exact", ExchangeOrderID: "exchange-invalid-exact", Symbol: "ETHUSDT", QtyDecimal: "1", FillPriceDecimal: "2500",
		FeeDecimal: "", QuoteQtyDecimal: "2500", FeeAsset: "USDT",
		TradeTime: time.UnixMilli(1700000000002).UTC(),
	}}

	for _, tc := range []struct {
		name          string
		result        executor.OrderResult
		wantTrustedID bool
	}{
		{name: "missing order quantity", result: invalidOrder},
		{name: "missing fill fee", result: invalidFill, wantTrustedID: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router := &stubRouterExec{result: tc.result, resolveResult: tc.result}
			repo := &stubRepo{}
			svc := NewOrderGRPCService(&stubMetaGetter{meta: testOrderMeta(environmentBacktest)}, router, repo)

			resp, err := svc.PlaceOrder(context.Background(), testPlaceOrderRequest())
			if err != nil {
				t.Fatalf("PlaceOrder: %v", err)
			}
			if resp.GetAttemptStatus() != attemptStatusRecovering || router.resolveCalls != 1 || !resp.GetError().GetRetryable() {
				t.Fatalf("response=%+v resolve_calls=%d, want retryable fail-closed recovery", resp, router.resolveCalls)
			}
			if len(repo.orders) != 0 || len(repo.fills) != 0 || resp.GetOrder() != nil || len(resp.GetFillDeltas()) != 0 {
				t.Fatalf("invalid exact execution was persisted: orders=%+v fills=%+v response=%+v", repo.orders, repo.fills, resp)
			}
			wantExchangeOrderID := ""
			if tc.wantTrustedID {
				wantExchangeOrderID = tc.result.ExchangeOrderID
			}
			if len(repo.attempts) != 1 || repo.attempts[0].ExchangeOrderID != wantExchangeOrderID {
				t.Fatalf("trusted exchange identity=%q attempts=%+v", wantExchangeOrderID, repo.attempts)
			}
		})
	}
}

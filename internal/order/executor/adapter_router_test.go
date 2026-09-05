package executor

import (
	"context"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

type stubAdapterFactory struct {
	orderExecutor    exchangeadapter.OrderExecutor
	orderStateReader exchangeadapter.OrderStateReader
	orderCanceller   exchangeadapter.OrderCanceller
}

func (f stubAdapterFactory) CredentialValidator() (exchangeadapter.CredentialValidator, error) {
	return nil, exchangeadapter.CapabilityUnsupported("credential_validator")
}

func (f stubAdapterFactory) PortfolioSnapshotReader() (exchangeadapter.PortfolioSnapshotReader, error) {
	return nil, exchangeadapter.CapabilityUnsupported("portfolio_snapshot_reader")
}

func (f stubAdapterFactory) SymbolRulesReader() (exchangeadapter.SymbolRulesReader, error) {
	return nil, exchangeadapter.CapabilityUnsupported("symbol_rules_reader")
}

func (f stubAdapterFactory) OrderExecutor() (exchangeadapter.OrderExecutor, error) {
	return f.orderExecutor, nil
}

func (f stubAdapterFactory) OrderCapabilityProvider() (exchangeadapter.OrderCapabilityProvider, error) {
	return nil, exchangeadapter.CapabilityUnsupported("order_capability_provider")
}

func (f stubAdapterFactory) OrderStateReader() (exchangeadapter.OrderStateReader, error) {
	if f.orderStateReader == nil {
		return nil, exchangeadapter.CapabilityUnsupported("order_state_reader")
	}
	return f.orderStateReader, nil
}

func (f stubAdapterFactory) OrderCanceller() (exchangeadapter.OrderCanceller, error) {
	if f.orderCanceller == nil {
		return nil, exchangeadapter.CapabilityUnsupported("order_canceller")
	}
	return f.orderCanceller, nil
}

type recordingAdapterOrderExecutor struct {
	lastReq exchangeadapter.OrderRequest
	result  exchangeadapter.OrderResult
}

func (e *recordingAdapterOrderExecutor) PlaceOrder(_ context.Context, req exchangeadapter.OrderRequest) (exchangeadapter.OrderResult, error) {
	e.lastReq = req
	if e.result.Status != "" {
		return e.result, nil
	}
	return exchangeadapter.OrderResult{
		ExchangeOrderID:           "adapter-order-1",
		Symbol:                    req.Symbol,
		Status:                    "NEW",
		OrigQtyDecimal:            req.QtyDecimal,
		ExecutedQtyDecimal:        "0",
		RemainingQtyDecimal:       req.QtyDecimal,
		AvgPriceDecimal:           "0",
		CumulativeQuoteQtyDecimal: "0",
	}, nil
}

func TestAdapterRouterPreservesSpotExactFillsAndCommissionAsset(t *testing.T) {
	price := "0.00000001"
	adapterExec := &recordingAdapterOrderExecutor{result: exchangeadapter.OrderResult{
		ExchangeOrderID:           "adapter-spot-1",
		ClientOrderID:             "spot-client-1",
		Symbol:                    "BTCUSDT",
		Side:                      "BUY",
		Status:                    "FILLED",
		OrigQtyDecimal:            "9007199254740993.00000000",
		ExecutedQtyDecimal:        "9007199254740993.00000000",
		RemainingQtyDecimal:       "0.00000000",
		AvgPriceDecimal:           "0.00000001",
		PriceDecimal:              &price,
		CumulativeQuoteQtyDecimal: "90071992.547409930000000000",
		Fills: []exchangeadapter.FillDelta{{
			ExchangeTradeID:  "trade-7",
			ExchangeOrderID:  "adapter-spot-1",
			Symbol:           "BTCUSDT",
			QtyDecimal:       "9007199254740993.00000000",
			FillPriceDecimal: "0.00000001",
			FeeDecimal:       "0.00000001",
			QuoteQtyDecimal:  "90071992.547409930000000000",
			FeeAsset:         "BNB",
			TradeTime:        time.UnixMilli(1700000000007).UTC(),
		}},
	}}
	registry := exchangeadapter.NewRegistry()
	registry.Register(exchangeadapter.ImplementationRoute{
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentBacktest, Market: domain.MarketSpot,
	}, stubAdapterFactory{orderExecutor: adapterExec})
	router := NewAdapterRouter(registry)

	got, err := router.Execute(context.Background(), OrderRequest{
		PortfolioID: 1, Symbol: "BTCUSDT", Side: "BUY", OrderType: "LIMIT",
		QtyDecimal: "9007199254740993.00000000", PriceDecimal: &price, ClientOrderID: "spot-client-1",
	}, portfoliometa.Meta{
		PortfolioID: 1, VenueID: 10, UserID: 77,
		Environment: int32(domain.EnvironmentBacktest), Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot),
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if got.OrigQtyDecimal != adapterExec.result.OrigQtyDecimal ||
		got.ExecutedQtyDecimal != adapterExec.result.ExecutedQtyDecimal ||
		got.CumulativeQuoteQtyDecimal != adapterExec.result.CumulativeQuoteQtyDecimal ||
		got.PriceDecimal == nil || *got.PriceDecimal != price {
		t.Fatalf("exact order result = %#v", got)
	}
	if len(got.Fills) != 1 || got.Fills[0].FeeAsset != "BNB" ||
		got.Fills[0].QtyDecimal != adapterExec.result.Fills[0].QtyDecimal ||
		got.Fills[0].QuoteQtyDecimal != adapterExec.result.Fills[0].QuoteQtyDecimal {
		t.Fatalf("exact fill result = %#v", got.Fills)
	}
}

func TestAdapterRouterPreservesExecutionMarkOnEachFill(t *testing.T) {
	firstObserved := time.UnixMilli(1700000000000).UTC()
	secondObserved := time.UnixMilli(1700000001000).UTC()
	adapterExec := &recordingAdapterOrderExecutor{result: exchangeadapter.OrderResult{
		ExchangeOrderID: "exchange-1", ClientOrderID: "client-1", Symbol: "BTCUSDT", Side: "BUY", Status: "FILLED",
		OrigQtyDecimal: "2", ExecutedQtyDecimal: "2", RemainingQtyDecimal: "0", AvgPriceDecimal: "100.5", CumulativeQuoteQtyDecimal: "201",
		Fills: []exchangeadapter.FillDelta{
			{ExchangeTradeID: "trade-1", ExchangeOrderID: "exchange-1", Symbol: "BTCUSDT", QtyDecimal: "1", FillPriceDecimal: "100", FeeDecimal: "0", QuoteQtyDecimal: "100", FeeAsset: "USDT", TradeTime: firstObserved.Add(500 * time.Millisecond), ExecutionMark: &exchangeadapter.ExecutionMark{PriceDecimal: "99.5", ObservedAt: firstObserved, ReceivedAt: firstObserved.Add(5 * time.Millisecond), Source: "binance_mark_price_stream_1s"}},
			{ExchangeTradeID: "trade-2", ExchangeOrderID: "exchange-1", Symbol: "BTCUSDT", QtyDecimal: "1", FillPriceDecimal: "101", FeeDecimal: "0", QuoteQtyDecimal: "101", FeeAsset: "USDT", TradeTime: secondObserved.Add(500 * time.Millisecond), ExecutionMark: &exchangeadapter.ExecutionMark{PriceDecimal: "100.5", ObservedAt: secondObserved, ReceivedAt: secondObserved.Add(5 * time.Millisecond), Source: "binance_mark_price_stream_1s"}},
		},
	}}
	registry := exchangeadapter.NewRegistry()
	registry.Register(exchangeadapter.ImplementationRoute{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentBacktest, Market: domain.MarketPerpetualFutures}, stubAdapterFactory{orderExecutor: adapterExec})
	got, err := NewAdapterRouter(registry).Execute(context.Background(), OrderRequest{PortfolioID: 1, Symbol: "BTCUSDT", Side: "BUY", OrderType: "MARKET", QtyDecimal: "2", ClientOrderID: "client-1"}, portfoliometa.Meta{PortfolioID: 1, VenueID: 10, UserID: 77, Environment: int32(domain.EnvironmentBacktest), Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketPerpetualFutures)})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Fills) != 2 || got.Fills[0].ExecutionMark == nil || got.Fills[1].ExecutionMark == nil || got.Fills[0].ExecutionMark.PriceDecimal != "99.5" || got.Fills[1].ExecutionMark.PriceDecimal != "100.5" {
		t.Fatalf("execution marks = %+v, want distinct per-fill facts", got.Fills)
	}
}

type stubAdapterOrderStateReader struct {
	state  exchangeadapter.OrderState
	trades []exchangeadapter.FillDelta
}

type snapshotAdapterOrderStateReader struct {
	state         exchangeadapter.OrderState
	trades        []exchangeadapter.FillDelta
	snapshotCalls int
}

func (r *snapshotAdapterOrderStateReader) QueryRecoverySnapshot(context.Context, exchangeadapter.RecoverySnapshotRequest) (exchangeadapter.OrderState, []exchangeadapter.FillDelta, error) {
	r.snapshotCalls++
	return r.state, r.trades, nil
}

func (r stubAdapterOrderStateReader) QueryRecoverySnapshot(context.Context, exchangeadapter.RecoverySnapshotRequest) (exchangeadapter.OrderState, []exchangeadapter.FillDelta, error) {
	return r.state, r.trades, nil
}

type recordingAdapterCanceller struct {
	lastReq exchangeadapter.CancelOrderRequest
}

func (c *recordingAdapterCanceller) CancelOrder(_ context.Context, req exchangeadapter.CancelOrderRequest) (exchangeadapter.CancelOrderResult, error) {
	c.lastReq = req
	return exchangeadapter.CancelOrderResult{
		ExchangeOrderID: req.ExchangeOrderID,
		ClientOrderID:   req.ClientOrderID,
		Symbol:          req.Symbol,
		Status:          "CANCELED",
		CancelledAt:     time.Now().UTC(),
	}, nil
}

type recoveryMetaGetterStub struct {
	meta portfoliometa.Meta
}

func (g recoveryMetaGetterStub) Get(context.Context, int64, int32, int32) (portfoliometa.Meta, error) {
	return g.meta, nil
}

func (g recoveryMetaGetterStub) GetForVenue(context.Context, int64, int64, int32, int32, int32) (portfoliometa.Meta, error) {
	return g.meta, nil
}

func TestAdapterRouter_ForwardsAdvancedOrderContractFields(t *testing.T) {
	adapterExec := &recordingAdapterOrderExecutor{}
	registry := exchangeadapter.NewRegistry()
	registry.Register(exchangeadapter.ImplementationRoute{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentBacktest,
		Market:      domain.MarketPerpetualFutures,
	}, stubAdapterFactory{orderExecutor: adapterExec})
	router := NewAdapterRouter(registry)

	goodTillDate := time.Unix(1893456000, 0).UTC()
	price := "2499"
	_, err := router.Execute(context.Background(), OrderRequest{
		PortfolioID:      1,
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		OrderType:        "LIMIT",
		TimeInForce:      "GTD",
		PostOnly:         true,
		GoodTillDate:     &goodTillDate,
		ReduceOnly:       true,
		QtyDecimal:       "1",
		PriceDecimal:     &price,
		MarkPriceDecimal: "2500",
	}, portfoliometa.Meta{
		PortfolioID:    1,
		VenueID:        10,
		UserID:         77,
		Environment:    int32(domain.EnvironmentBacktest),
		Exchange:       int32(domain.ExchangeBinance),
		Market:         int32(domain.MarketPerpetualFutures),
		DefaultFeeRate: 0.0004,
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if !adapterExec.lastReq.PostOnly {
		t.Fatalf("post_only was not forwarded")
	}
	if !adapterExec.lastReq.ReduceOnly {
		t.Fatalf("reduce_only was not forwarded")
	}
	if adapterExec.lastReq.GoodTillDate == nil || adapterExec.lastReq.GoodTillDate.Unix() != 1893456000 {
		t.Fatalf("good_till_date = %v, want 1893456000", adapterExec.lastReq.GoodTillDate)
	}
}

func TestAdapterRecoveryClientCancelOrderUsesAdapterCapability(t *testing.T) {
	canceller := &recordingAdapterCanceller{}
	registry := exchangeadapter.NewRegistry()
	registry.Register(exchangeadapter.ImplementationRoute{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentBacktest,
		Market:      domain.MarketPerpetualFutures,
	}, stubAdapterFactory{orderCanceller: canceller})
	client := NewAdapterRecoveryClient(registry, recoveryMetaGetterStub{meta: portfoliometa.Meta{
		PortfolioID: 1,
		VenueID:     10,
		UserID:      77,
		Environment: int32(domain.EnvironmentBacktest),
		Exchange:    int32(domain.ExchangeBinance),
		Market:      int32(domain.MarketPerpetualFutures),
	}})

	result, err := client.CancelOrder(context.Background(), lifecycle.OpenOrder{
		PortfolioID:     1,
		VenueID:         10,
		UserID:          77,
		Exchange:        int32(domain.ExchangeBinance),
		Market:          int32(domain.MarketPerpetualFutures),
		Symbol:          "ETHUSDT",
		ClientOrderID:   "client-1",
		ExchangeOrderID: "exchange-1",
	})
	if err != nil {
		t.Fatalf("CancelOrder: %v", err)
	}
	if result.Status != "CANCELED" || result.ExchangeOrderID != "exchange-1" {
		t.Fatalf("cancel result = %+v", result)
	}
	if canceller.lastReq.Symbol != "ETHUSDT" || canceller.lastReq.ClientOrderID != "client-1" || canceller.lastReq.ExchangeOrderID != "exchange-1" {
		t.Fatalf("adapter cancel request = %+v", canceller.lastReq)
	}
}

func TestAdapterRecoveryClientPreservesExactSpotStateAndFills(t *testing.T) {
	price := "0.00000001"
	reader := stubAdapterOrderStateReader{
		state: exchangeadapter.OrderState{
			ExchangeOrderID: "exact-order", ClientOrderID: "exact-client", Symbol: "ETHUSDT", Side: "BUY", Status: "FILLED",
			OrigQtyDecimal: "9007199254740993.00000000", ExecutedQtyDecimal: "9007199254740993.00000000",
			RemainingQtyDecimal: "0", AvgPriceDecimal: "0.00000001", PriceDecimal: &price,
			CumulativeQuoteQtyDecimal: "90071992.547409930000000000",
		},
		trades: []exchangeadapter.FillDelta{{
			ExchangeTradeID: "exact-trade", ExchangeOrderID: "exact-order", Symbol: "ETHUSDT",
			QtyDecimal: "9007199254740993.00000000", FillPriceDecimal: "0.00000001",
			FeeDecimal: "0.00000001", QuoteQtyDecimal: "90071992.547409930000000000", FeeAsset: "BNB",
			TradeTime: time.UnixMilli(1700000000008).UTC(),
		}},
	}
	registry := exchangeadapter.NewRegistry()
	registry.Register(exchangeadapter.ImplementationRoute{
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentBacktest, Market: domain.MarketSpot,
	}, stubAdapterFactory{orderStateReader: reader})
	client := NewAdapterRecoveryClient(registry, recoveryMetaGetterStub{meta: portfoliometa.Meta{
		PortfolioID: 1, VenueID: 10, UserID: 77, Environment: int32(domain.EnvironmentBacktest),
		Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot),
	}})
	open := lifecycle.OpenOrder{PortfolioID: 1, VenueID: 10, UserID: 77, Exchange: 1, Market: 1, Symbol: "ETHUSDT", Side: "BUY", OrigQtyDecimal: "9007199254740993.00000000", ClientOrderID: "exact-client", ExchangeOrderID: "exact-order"}
	state, trades, err := client.QueryRecoverySnapshot(context.Background(), open)
	if err != nil {
		t.Fatal(err)
	}
	if state.OrigQtyDecimal != reader.state.OrigQtyDecimal || state.PriceDecimal == nil || *state.PriceDecimal != price ||
		state.CumulativeQuoteQtyDecimal != reader.state.CumulativeQuoteQtyDecimal {
		t.Fatalf("state = %#v", state)
	}
	if len(trades) != 1 || trades[0].QtyDecimal != reader.trades[0].QtyDecimal ||
		trades[0].QuoteQtyDecimal != reader.trades[0].QuoteQtyDecimal || trades[0].FeeAsset != "BNB" {
		t.Fatalf("trades = %#v", trades)
	}
}

func TestAdapterRecoveryClientRejectsPersistedOwnerMismatchBeforeSnapshot(t *testing.T) {
	reader := &snapshotAdapterOrderStateReader{}
	registry := exchangeadapter.NewRegistry()
	registry.Register(exchangeadapter.ImplementationRoute{
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentBacktest, Market: domain.MarketSpot,
	}, stubAdapterFactory{orderStateReader: reader})
	client := NewAdapterRecoveryClient(registry, recoveryMetaGetterStub{meta: portfoliometa.Meta{
		PortfolioID: 1, VenueID: 10, UserID: 88, Environment: int32(domain.EnvironmentBacktest),
		Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot),
	}})
	open := lifecycle.OpenOrder{
		PortfolioID: 1, VenueID: 10, UserID: 77, Environment: int32(domain.EnvironmentBacktest),
		Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot), Symbol: "ETHUSDT",
		Side: "BUY", OrigQtyDecimal: "0.2", ClientOrderID: "client-1", ExchangeOrderID: "order-1",
	}

	state, fills, err := client.QueryRecoverySnapshot(context.Background(), open)
	if err == nil {
		t.Fatalf("state=%+v fills=%+v, want persisted owner mismatch rejection", state, fills)
	}
	if reader.snapshotCalls != 0 {
		t.Fatalf("snapshot calls = %d, want 0 before owner validation", reader.snapshotCalls)
	}
}

func TestAdapterRouter_ResolveMarksInconsistentRecoveredTradesFillPending(t *testing.T) {
	registry := exchangeadapter.NewRegistry()
	registry.Register(exchangeadapter.ImplementationRoute{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentBacktest,
		Market:      domain.MarketSpot,
	}, stubAdapterFactory{
		orderStateReader: stubAdapterOrderStateReader{
			state: exchangeadapter.OrderState{
				ExchangeOrderID:           "spot-order-1",
				ClientOrderID:             "spot-client-1",
				Symbol:                    "ETHUSDT",
				Status:                    "FILLED",
				OrigQtyDecimal:            "0.2",
				ExecutedQtyDecimal:        "0.2",
				RemainingQtyDecimal:       "0",
				AvgPriceDecimal:           "2500",
				CumulativeQuoteQtyDecimal: "500",
			},
			trades: []exchangeadapter.FillDelta{{
				ExchangeTradeID:  "spot-trade-1",
				QtyDecimal:       "0.3",
				FillPriceDecimal: "2500",
				FeeDecimal:       "0",
				QuoteQtyDecimal:  "750",
			}},
		},
	})
	router := NewAdapterRouter(registry)

	result, err := router.Resolve(context.Background(), RecoveryRequest{
		PortfolioID:     1,
		Symbol:          "ETHUSDT",
		ClientOrderID:   "spot-client-1",
		ExchangeOrderID: "spot-order-1",
	}, portfoliometa.Meta{
		PortfolioID: 1,
		VenueID:     10,
		UserID:      77,
		Environment: int32(domain.EnvironmentBacktest),
		Exchange:    int32(domain.ExchangeBinance),
		Market:      int32(domain.MarketSpot),
	})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if !result.FillPending {
		t.Fatal("FillPending = false, want true for inconsistent recovered trades")
	}
	if len(result.Fills) != 0 {
		t.Fatalf("fills = %+v, want no settleable recovered fills", result.Fills)
	}
	if result.ErrorMessage == "" {
		t.Fatal("ErrorMessage is empty, want inconsistency reason")
	}
}

func TestAdapterRouterResolveUsesOneCoherentRecoverySnapshot(t *testing.T) {
	reader := &snapshotAdapterOrderStateReader{
		state: exchangeadapter.OrderState{
			ExchangeOrderID: "snapshot-order", ClientOrderID: "snapshot-client", Symbol: "ETHUSDT", Side: "BUY", Status: "FILLED",
			OrigQtyDecimal: "0.5", ExecutedQtyDecimal: "0.5", RemainingQtyDecimal: "0",
			AvgPriceDecimal: "2399.96", CumulativeQuoteQtyDecimal: "1199.98",
		},
		trades: []exchangeadapter.FillDelta{{
			ExchangeTradeID: "snapshot-trade", ExchangeOrderID: "snapshot-order", Symbol: "ETHUSDT",
			QtyDecimal: "0.5", FillPriceDecimal: "2400", QuoteQtyDecimal: "1199.98",
			FeeDecimal: "0.08", FeeAsset: "USDT",
			TradeTime: time.UnixMilli(1700000000009).UTC(),
		}},
	}
	registry := exchangeadapter.NewRegistry()
	registry.Register(exchangeadapter.ImplementationRoute{
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentBacktest, Market: domain.MarketPerpetualFutures,
	}, stubAdapterFactory{orderStateReader: reader})
	result, err := NewAdapterRouter(registry).Resolve(context.Background(), RecoveryRequest{
		PortfolioID: 1, Symbol: "ETHUSDT", Side: "BUY", OrigQtyDecimal: "0.5", ClientOrderID: "snapshot-client", ExchangeOrderID: "snapshot-order",
	}, portfoliometa.Meta{
		PortfolioID: 1, VenueID: 10, UserID: 77, Environment: int32(domain.EnvironmentBacktest),
		Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketPerpetualFutures),
	})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if result.FillPending || len(result.Fills) != 1 {
		t.Fatalf("snapshot result = %+v", result)
	}
	if reader.snapshotCalls != 1 {
		t.Fatalf("recovery snapshot calls = %d, want 1", reader.snapshotCalls)
	}
}

func TestAdapterRouterResolveRejectsIncompleteExactRecoveryFacts(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*exchangeadapter.OrderState, *[]exchangeadapter.FillDelta)
	}{
		{
			name: "raw quote totals disagree",
			mutate: func(_ *exchangeadapter.OrderState, trades *[]exchangeadapter.FillDelta) {
				(*trades)[0].QuoteQtyDecimal = "499.98"
			},
		},
		{
			name: "trade id is missing",
			mutate: func(_ *exchangeadapter.OrderState, trades *[]exchangeadapter.FillDelta) {
				(*trades)[0].ExchangeTradeID = ""
			},
		},
		{
			name: "nonzero fee asset is missing",
			mutate: func(_ *exchangeadapter.OrderState, trades *[]exchangeadapter.FillDelta) {
				(*trades)[0].FeeAsset = ""
			},
		},
		{
			name: "original and remaining quantities disagree",
			mutate: func(state *exchangeadapter.OrderState, _ *[]exchangeadapter.FillDelta) {
				state.RemainingQtyDecimal = "0.1"
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := exchangeadapter.OrderState{
				ExchangeOrderID: "spot-order-2", ClientOrderID: "spot-client-2", Symbol: "ETHUSDT", Side: "BUY", Status: "FILLED",
				OrigQtyDecimal: "0.2", ExecutedQtyDecimal: "0.2", RemainingQtyDecimal: "0",
				AvgPriceDecimal: "2499.95", CumulativeQuoteQtyDecimal: "499.99",
			}
			trades := []exchangeadapter.FillDelta{{
				ExchangeTradeID: "spot-trade-2", ExchangeOrderID: "spot-order-2", Symbol: "ETHUSDT",
				QtyDecimal: "0.2", FillPriceDecimal: "2500", QuoteQtyDecimal: "499.99",
				FeeDecimal: "0.01", FeeAsset: "USDT",
				TradeTime: time.UnixMilli(1700000000010).UTC(),
			}}
			tt.mutate(&state, &trades)
			registry := exchangeadapter.NewRegistry()
			registry.Register(exchangeadapter.ImplementationRoute{
				Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentBacktest, Market: domain.MarketSpot,
			}, stubAdapterFactory{orderStateReader: stubAdapterOrderStateReader{state: state, trades: trades}})
			result, err := NewAdapterRouter(registry).Resolve(context.Background(), RecoveryRequest{
				PortfolioID: 1, Symbol: "ETHUSDT", Side: "BUY", OrigQtyDecimal: "0.2", ClientOrderID: "spot-client-2", ExchangeOrderID: "spot-order-2",
			}, portfoliometa.Meta{
				PortfolioID: 1, VenueID: 10, UserID: 77, Environment: int32(domain.EnvironmentBacktest),
				Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot),
			})
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}
			if !result.FillPending || len(result.Fills) != 0 || result.ErrorMessage == "" {
				t.Fatalf("incomplete recovery became settleable: %+v", result)
			}
		})
	}
}

func TestRecoveredFillPendingUsesExactDecimals(t *testing.T) {
	state := exchangeadapter.OrderState{
		ExecutedQtyDecimal: "9007199254740993.00000000",
	}
	trades := []exchangeadapter.FillDelta{{
		QtyDecimal: "9007199254740992.00000000",
	}}
	if got := recoveredFillPendingMessage(RecoveryRequest{}, state, trades); got == "" {
		t.Fatal("binary-float-equal but exact-decimal-different recovery was accepted")
	}
}

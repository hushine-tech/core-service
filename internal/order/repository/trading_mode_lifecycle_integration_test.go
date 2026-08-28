package repository

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	exchangebinance "github.com/hushine-tech/core-service/internal/exchange/binance"
	"github.com/hushine-tech/core-service/internal/exchange/binance/mockserver"
	"github.com/hushine-tech/core-service/internal/logger"
	orderexecutor "github.com/hushine-tech/core-service/internal/order/executor"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

type tradingMatrixRecoveryMeta struct {
	meta portfoliometa.Meta
}

type tradingMatrixScopedScannerStore struct {
	*TimescaleRepository
	order lifecycle.OpenOrder
}

func (s tradingMatrixScopedScannerStore) ListDueOpenOrders(context.Context, int) ([]lifecycle.OpenOrder, error) {
	return []lifecycle.OpenOrder{s.order}, nil
}

func (g tradingMatrixRecoveryMeta) GetForVenue(
	_ context.Context,
	portfolioID, venueID int64,
	exchange, environment, market int32,
) (portfoliometa.Meta, error) {
	if portfolioID != g.meta.PortfolioID || venueID != g.meta.VenueID ||
		exchange != g.meta.Exchange || environment != g.meta.Environment || market != g.meta.Market {
		return portfoliometa.Meta{}, fmt.Errorf("unexpected recovery route")
	}
	return g.meta, nil
}

func TestBinanceDelayedGTCWebsocketThenRESTRecoveryIsExactlyOnceInRepository(t *testing.T) {
	repo, ctx := lifecycleTestRepo(t)
	sessionID := fmt.Sprintf("matrix-delayed-%d", time.Now().UnixNano())
	clientOrderID := "cid-" + sessionID
	venueID := int64(900_000_000 + time.Now().UnixNano()%100_000_000)
	mock := mockserver.New()
	server := mock.StartHTTP(t)
	defer server.Close()

	route := exchangeadapter.Route{
		VenueID: venueID, Exchange: domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
	}
	factory := exchangebinance.NewFactoryWithEndpoints(route, logger.Instance(), exchangebinance.Endpoints{
		RESTBaseURL: server.URL,
		WSBaseURL:   "ws" + strings.TrimPrefix(server.URL, "http"),
	})
	registry := exchangeadapter.NewRegistry()
	registry.Register(route.Implementation(), factory)
	mock.EnqueueScenario(mockserver.BinanceScenario{
		Market: domain.MarketPerpetualFutures, Symbol: "ETHUSDT", Side: "BUY",
		PositionSide: "LONG", OrderType: "LIMIT", TimeInForce: "GTC",
		OrigQty: 0.5, Price: 3000,
		Events: []mockserver.BinanceOrderEventStep{{Kind: mockserver.EventAcceptNew}},
	})

	exchangeExecutor, err := factory.OrderExecutor()
	if err != nil {
		t.Fatal(err)
	}
	price := "3000"
	placed, err := exchangeExecutor.PlaceOrder(ctx, exchangeadapter.OrderRequest{
		PortfolioID: 101, VenueID: route.VenueID,
		Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
		Symbol: "ETHUSDT", Side: "BUY", PositionSide: "LONG",
		MarginMode: domain.MarginModeCross, PositionMode: domain.PositionModeHedge,
		OrderType: "LIMIT", TimeInForce: "GTC", QtyDecimal: "0.5", PriceDecimal: &price,
		ClientOrderID: clientOrderID,
		Credential: exchangeadapter.ParsedCredential{Metadata: map[string]string{
			"api_key": "key", "api_secret": "secret",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if placed.Status != "NEW" || placed.ExchangeOrderID == "" {
		t.Fatalf("REST placement = %+v, want NEW with exchange order identity", placed)
	}

	seedTradingMatrixOpenOrder(t, repo, ctx, sessionID, clientOrderID, venueID, placed.ExchangeOrderID)
	ingestor := lifecycle.NewUserDataIngestor(repo)
	stream, err := factory.UserDataStream()
	if err != nil {
		t.Fatal(err)
	}
	streamCtx, cancelStream := context.WithCancel(ctx)
	defer cancelStream()
	ingested := make(chan error, 1)
	streamDone := make(chan error, 1)
	go func() {
		streamDone <- stream.Listen(streamCtx, exchangeadapter.UserDataStreamRequest{
			PortfolioID: 101, VenueID: route.VenueID,
			Credential: exchangeadapter.ParsedCredential{Metadata: map[string]string{
				"api_key": "key", "api_secret": "secret",
			}},
		}, func(eventCtx context.Context, event exchangeadapter.UserDataEvent) error {
			if event.Order == nil {
				return nil
			}
			err := ingestor.Ingest(eventCtx, route.VenueID, int32(route.Exchange), int32(route.Market), *event.Order)
			ingested <- err
			return err
		})
	}()
	waitForTradingMatrixSubscriber(t, mock)
	partialAt := time.Now().UTC().Truncate(time.Millisecond)
	mock.EmitFuturesOrderEvent(mockserver.BinanceOrderEvent{
		Symbol: "ETHUSDT", ClientOrderID: clientOrderID, ExchangeOrderID: placed.ExchangeOrderID,
		ExchangeTradeID: "7001", Side: "BUY", PositionSide: "LONG", OrderType: "LIMIT", TimeInForce: "GTC",
		ExecutionType: "TRADE", OrderStatus: "PARTIALLY_FILLED",
		OrigQtyDecimal: "0.5", PriceDecimal: "3000", AveragePriceDecimal: "2990",
		LastFilledQtyDecimal: "0.2", LastFilledPriceDecimal: "2990", LastQuoteQtyDecimal: "598",
		AccumulatedFilledQtyDecimal: "0.2", CumulativeQuoteQtyDecimal: "598",
		FeeDecimal: "0.1196", FeeAsset: "USDT", EventTime: partialAt,
	})
	select {
	case err := <-ingested:
		if err != nil {
			t.Fatalf("websocket ingest: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for websocket partial fill ingest")
	}
	cancelStream()
	select {
	case <-streamDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out stopping mock user-data stream")
	}

	if err := mock.ApplyOrderEventStep(placed.ExchangeOrderID, mockserver.BinanceOrderEventStep{
		Kind: mockserver.EventRESTTradesComplete,
		Fills: []mockserver.BinanceFill{
			{TradeID: "7001", Qty: 0.2, Price: 2990, Fee: 0.1196, FeeAsset: "USDT", Time: partialAt},
			{TradeID: "7002", Qty: 0.3, Price: 3010, Fee: 0.1806, FeeAsset: "USDT", Time: partialAt.Add(time.Second)},
		},
	}); err != nil {
		t.Fatal(err)
	}
	meta := portfoliometa.Meta{
		PortfolioID: 101, VenueID: route.VenueID, UserID: 1101,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		MarginMode: "cross", PositionMode: "hedge", APIKey: "key", APISecret: "secret",
	}
	recovery := orderexecutor.NewAdapterRecoveryClient(registry, tradingMatrixRecoveryMeta{meta: meta})
	due, err := repo.ListDueOpenOrders(ctx, 500)
	if err != nil {
		t.Fatal(err)
	}
	var dueOrder lifecycle.OpenOrder
	for _, order := range due {
		if order.OrderID == "order-"+sessionID {
			dueOrder = order
			state, fills, snapshotErr := recovery.QueryRecoverySnapshot(ctx, order)
			if snapshotErr != nil {
				t.Fatalf("authoritative recovery snapshot: %v", snapshotErr)
			}
			if state.Status != "FILLED" || state.ExecutedQtyDecimal != "0.5" || len(fills) != 2 {
				t.Fatalf("authoritative recovery snapshot state=%+v fills=%+v", state, fills)
			}
		}
	}
	if dueOrder.OrderID == "" {
		t.Fatalf("newly ingested partial order is not due for REST recovery; due_orders=%d", len(due))
	}
	scannerStore := tradingMatrixScopedScannerStore{TimescaleRepository: repo, order: dueOrder}
	written, err := lifecycle.NewScanner(scannerStore, recovery, lifecycle.ScannerConfig{}).ScanOnce(ctx, partialAt.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if written != 3 {
		t.Fatalf("recovery writes=%d, want duplicate 7001 + new 7002 + terminal attempts", written)
	}

	events, err := repo.ListLifecycleEvents(ctx, sessionID, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 3 {
		t.Fatalf("persisted lifecycle events=%d, want 2 unique fills + terminal: %+v", len(events), events)
	}
	fills := map[string]lifecycle.Event{}
	terminalCount := 0
	for _, event := range events {
		if event.EventType == "fill" {
			fills[event.ExchangeTradeID] = event
		}
		if event.EventType == "terminal" {
			terminalCount++
			if event.OrderStatus != "FILLED" || event.OrderState.ExecutedQtyDecimal != "0.5" {
				t.Fatalf("terminal event = %+v", event)
			}
		}
	}
	if len(fills) != 2 || fills["7001"].FillDelta.QtyDecimal != "0.2" || fills["7002"].FillDelta.QtyDecimal != "0.3" || terminalCount != 1 {
		t.Fatalf("unique fills=%+v terminal_count=%d", fills, terminalCount)
	}
	if fills["7001"].EventSource != lifecycle.EventSourceWebsocket || fills["7002"].EventSource != lifecycle.EventSourceRESTRecovery {
		t.Fatalf("fill sources 7001=%s 7002=%s", fills["7001"].EventSource, fills["7002"].EventSource)
	}
}

func seedTradingMatrixOpenOrder(t *testing.T, repo *TimescaleRepository, ctx context.Context, sessionID, clientOrderID string, venueID int64, exchangeOrderID string) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Microsecond)
	price := "3000"
	intent := OrderIntent{
		IntentID: "intent-" + sessionID, Time: now.Add(-3 * time.Second),
		PortfolioID: 101, VenueID: venueID, UserID: 1101, SessionID: sessionID,
		Environment: int32(domain.EnvironmentDemo), Exchange: int32(domain.ExchangeBinance),
		Market: int32(domain.MarketPerpetualFutures), PositionSide: 1, OrderType: 2,
		Symbol: "ETHUSDT", Side: "BUY", RequestedQtyDecimal: "0.5", RequestedPriceDecimal: &price,
		Status: "REQUESTED",
	}
	if err := repo.UpsertOrderIntent(ctx, intent); err != nil {
		t.Fatal(err)
	}
	attempt := OrderAttempt{
		AttemptID: "attempt-" + sessionID, IntentID: intent.IntentID, Time: now.Add(-2 * time.Second),
		PortfolioID: intent.PortfolioID, VenueID: intent.VenueID, UserID: intent.UserID,
		SessionID: sessionID, Environment: int32(domain.EnvironmentDemo), Exchange: int32(domain.ExchangeBinance),
		Market: int32(domain.MarketPerpetualFutures), PositionSide: 1, OrderType: 2,
		Symbol: "ETHUSDT", Side: "BUY", RequestedQtyDecimal: "0.5", RequestedPriceDecimal: &price,
		MarkPriceDecimal: "3000", Status: "PENDING", ClientOrderID: clientOrderID,
	}
	if err := repo.CreateOrderAttempt(ctx, attempt); err != nil {
		t.Fatal(err)
	}
	attempt.Status, attempt.OrderID, attempt.ExchangeOrderID = "ACCEPTED", "order-"+sessionID, exchangeOrderID
	order := &Order{
		OrderID: attempt.OrderID, ExchangeOrderID: exchangeOrderID, ClientOrderID: attempt.ClientOrderID,
		AttemptID: attempt.AttemptID, IntentID: intent.IntentID, Time: now.Add(-time.Second),
		PortfolioID: 101, VenueID: venueID, UserID: 1101, SessionID: sessionID,
		Environment: int32(domain.EnvironmentDemo), Exchange: int32(domain.ExchangeBinance),
		Market: int32(domain.MarketPerpetualFutures), PositionSide: 1,
		Symbol: "ETHUSDT", Side: "BUY", OrigQtyDecimal: "0.5", ExecutedQtyDecimal: "0",
		RemainingQtyDecimal: "0.5", AvgPriceDecimal: "0", PriceDecimal: &price,
		CumulativeQuoteQtyDecimal: "0", Status: "NEW", RecoveryStatus: "OPEN",
	}
	if err := repo.FinalizeOrderAttempt(ctx, attempt, order, nil); err != nil {
		t.Fatal(err)
	}
}

func waitForTradingMatrixSubscriber(t *testing.T, mock *mockserver.Server) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if mock.SubscriberCount() > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("mock user-data stream did not subscribe")
}

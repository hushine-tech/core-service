package binance

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderexecutor "github.com/hushine-tech/core-service/internal/order/executor"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

func TestExecutionMarkCacheUsesNewestSampleAtOrBeforeFill(t *testing.T) {
	cache := newExecutionMarkCache()
	insertExecutionMark(t, cache, "BTCUSDT", "100", 1000, 1010)
	insertExecutionMark(t, cache, "BTCUSDT", "101", 2000, 2010)

	got := cache.lookup("btcusdt", time.UnixMilli(1500))
	if got == nil || got.PriceDecimal != "100" || got.ObservedAt.UnixMilli() != 1000 {
		t.Fatalf("lookup at 1500ms = %+v, want the 1000ms sample at price 100", got)
	}
}

func TestExecutionMarkCollectorUsesCaseSensitiveMarkPrice(t *testing.T) {
	// Actual Demo messages include p (mark) and P (estimated settlement).
	// encoding/json's struct matching is case-insensitive when no exact tag
	// exists; P must never overwrite or substitute for the required p fact.
	for _, payload := range []string{
		`{"e":"markPriceUpdate","E":1788669109000,"s":"ZECUSDT","p":"1069.93000000","ap":"1069.93000000","P":"1071.18449879","i":"1071.16780088","r":"-0.00014874","T":1788681600000,"st":1}`,
		`{"e":"markPriceUpdate","E":1788669109000,"s":"ZECUSDT","P":"1071.18449879","p":"1069.93000000"}`,
	} {
		collector := newExecutionMarkCollector(context.Background(), "ws://unused.invalid", nil, func() time.Time { return time.UnixMilli(1788669109500) })
		consumed, err := collector.consume([]byte(payload))
		if err != nil || !consumed {
			t.Fatalf("consume = %v, %v", consumed, err)
		}
		got := collector.lookup("ZECUSDT", time.UnixMilli(1788669109500))
		if got == nil || got.PriceDecimal != "1069.93000000" {
			t.Fatalf("mark = %+v; must use lowercase p, never uppercase P", got)
		}
	}
}

func TestExecutionMarkCollectorRejectsSettlementPriceWithoutMark(t *testing.T) {
	collector := newExecutionMarkCollector(context.Background(), "ws://unused.invalid", nil, func() time.Time { return time.UnixMilli(1500) })
	consumed, err := collector.consume([]byte(`{"e":"markPriceUpdate","E":1000,"s":"BTCUSDT","P":"123.45"}`))
	if err == nil || consumed || collector.lookup("BTCUSDT", time.UnixMilli(1500)) != nil {
		t.Fatalf("missing lowercase p accepted: consumed=%v err=%v", consumed, err)
	}
}

func TestExecutionMarkCacheRejectsStaleFutureAndInvalidSamples(t *testing.T) {
	cache := newExecutionMarkCache()
	insertExecutionMark(t, cache, "BTCUSDT", "100", 1000, 1010)
	insertExecutionMark(t, cache, "ETHUSDT", "200", 3900, 3910)

	if got := cache.lookup("BTCUSDT", time.UnixMilli(4000)); got != nil {
		t.Fatalf("stale lookup = %+v, want nil", got)
	}
	if got := cache.lookup("BTCUSDT", time.UnixMilli(500)); got != nil {
		t.Fatalf("future-only lookup = %+v, want nil", got)
	}
	if got := cache.lookup("ETHUSDT", time.UnixMilli(4000)); got == nil || got.PriceDecimal != "200" {
		t.Fatalf("symbol-isolated lookup = %+v, want ETH sample", got)
	}

	for _, mark := range []adapter.ExecutionMark{
		{PriceDecimal: "0", ObservedAt: time.UnixMilli(1000), ReceivedAt: time.UnixMilli(1010), Source: executionMarkSource},
		{PriceDecimal: "not-a-price", ObservedAt: time.UnixMilli(1000), ReceivedAt: time.UnixMilli(1010), Source: executionMarkSource},
		{PriceDecimal: "100", ReceivedAt: time.UnixMilli(1010), Source: executionMarkSource},
		{PriceDecimal: "100", ObservedAt: time.UnixMilli(1000), Source: executionMarkSource},
	} {
		if err := cache.insert("BTCUSDT", mark); err == nil {
			t.Fatalf("insert invalid mark %+v succeeded", mark)
		}
	}
}

func TestExecutionMarkCachesAreEnvironmentIsolated(t *testing.T) {
	demo := newExecutionMarkCache()
	live := newExecutionMarkCache()
	insertExecutionMark(t, demo, "BTCUSDT", "100", 1000, 1010)
	insertExecutionMark(t, live, "BTCUSDT", "200", 1000, 1010)

	if got := demo.lookup("BTCUSDT", time.UnixMilli(1500)); got == nil || got.PriceDecimal != "100" {
		t.Fatalf("demo lookup = %+v", got)
	}
	if got := live.lookup("BTCUSDT", time.UnixMilli(1500)); got == nil || got.PriceDecimal != "200" {
		t.Fatalf("live lookup = %+v", got)
	}
}

func TestExecutionMarkWarmRequiresSampleFreshAtTransmissionTime(t *testing.T) {
	now := time.UnixMilli(4000).UTC()
	collectorCtx, cancelCollector := context.WithCancel(context.Background())
	cancelCollector()
	collector := newExecutionMarkCollector(collectorCtx, "ws://unused.invalid", websocket.DefaultDialer, func() time.Time { return now })
	insertExecutionMark(t, collector.cache, "BTCUSDT", "100", 1000, 1010)

	warmCtx, cancelWarm := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelWarm()
	if err := collector.warm(warmCtx, "BTCUSDT"); err == nil {
		t.Fatal("warm accepted a stale sample")
	}
}

func TestExecutionMarkCollectorSubscribesLocallyAndStopsOnCancel(t *testing.T) {
	var connections atomic.Int32
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		connections.Add(1)
		var request struct {
			Method string   `json:"method"`
			Params []string `json:"params"`
		}
		if err := conn.ReadJSON(&request); err != nil {
			return
		}
		if request.Method != "SUBSCRIBE" || len(request.Params) != 1 || request.Params[0] != "btcusdt@markPrice@1s" {
			t.Errorf("subscription = %+v", request)
			return
		}
		_ = conn.WriteJSON(map[string]any{"e": "markPriceUpdate", "E": int64(1000), "s": "BTCUSDT", "p": "100.25"})
		_, _, _ = conn.ReadMessage()
	}))
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	collector := newExecutionMarkCollector(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), websocket.DefaultDialer, func() time.Time { return time.UnixMilli(1500).UTC() })
	warmCtx, warmCancel := context.WithTimeout(context.Background(), time.Second)
	defer warmCancel()
	if err := collector.warm(warmCtx, "BTCUSDT"); err != nil {
		t.Fatalf("warm: %v", err)
	}
	if got := collector.lookup("BTCUSDT", time.UnixMilli(1500)); got == nil || got.PriceDecimal != "100.25" {
		t.Fatalf("collector lookup = %+v", got)
	}
	cancel()
	if err := collector.close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if connections.Load() != 1 {
		t.Fatalf("connections = %d, want 1", connections.Load())
	}
}

func TestExecutionMarkCollectorReconnectsAndResubscribes(t *testing.T) {
	var connections atomic.Int32
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		connection := connections.Add(1)
		var request struct {
			Params []string `json:"params"`
		}
		if err := conn.ReadJSON(&request); err != nil || len(request.Params) != 1 || request.Params[0] != "ethusdt@markPrice@1s" {
			return
		}
		if connection == 1 {
			return
		}
		_ = conn.WriteJSON(map[string]any{"e": "markPriceUpdate", "E": int64(2000), "s": "ETHUSDT", "p": "200.25"})
		_, _, _ = conn.ReadMessage()
	}))
	defer server.Close()

	collector := newExecutionMarkCollector(context.Background(), "ws"+strings.TrimPrefix(server.URL, "http"), websocket.DefaultDialer, func() time.Time { return time.UnixMilli(2500).UTC() })
	collector.reconnectIn = 10 * time.Millisecond
	defer collector.close()
	warmCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := collector.warm(warmCtx, "ETHUSDT"); err != nil {
		t.Fatalf("warm after reconnect: %v", err)
	}
	if connections.Load() < 2 {
		t.Fatalf("connections = %d, want reconnect", connections.Load())
	}
}

func TestExecutionMarkCollectorReconnectsWhenSocketStaysOpenButSilent(t *testing.T) {
	var connections atomic.Int32
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		connection := connections.Add(1)
		var request struct {
			Params []string `json:"params"`
		}
		if err := conn.ReadJSON(&request); err != nil || len(request.Params) != 1 || request.Params[0] != "btcusdt@markPrice@1s" {
			return
		}
		price := "100.25"
		if connection > 1 {
			price = "100.50"
		}
		_ = conn.WriteJSON(map[string]any{"e": "markPriceUpdate", "E": int64(1000), "s": "BTCUSDT", "p": price})
		_, _, _ = conn.ReadMessage()
	}))
	defer server.Close()

	collector := newExecutionMarkCollector(context.Background(), "ws"+strings.TrimPrefix(server.URL, "http"), websocket.DefaultDialer, func() time.Time { return time.UnixMilli(1500).UTC() })
	collector.readTimeout = 40 * time.Millisecond
	collector.reconnectIn = 10 * time.Millisecond
	defer collector.close()
	warmCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := collector.warm(warmCtx, "BTCUSDT"); err != nil {
		t.Fatalf("initial warm: %v", err)
	}
	deadline := time.Now().Add(time.Second)
	for connections.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if connections.Load() < 2 {
		t.Fatalf("connections = %d, want reconnect after mark stream stayed silent", connections.Load())
	}
}

func TestExecutionMarkCollectorStalledLazySubscribeSerializesSecondSubscriberAndReconnects(t *testing.T) {
	var connections atomic.Int32
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		connection := connections.Add(1)
		var request struct {
			Params []string `json:"params"`
		}
		if err := conn.ReadJSON(&request); err != nil {
			return
		}
		if connection == 1 {
			_ = conn.WriteJSON(map[string]any{"e": "markPriceUpdate", "E": int64(1000), "s": "BTCUSDT", "p": "100.25"})
			_, _, _ = conn.ReadMessage()
			return
		}
		if len(request.Params) != 3 || request.Params[0] != "btcusdt@markPrice@1s" || request.Params[1] != "ethusdt@markPrice@1s" || request.Params[2] != "solusdt@markPrice@1s" {
			t.Errorf("reconnect subscription = %+v", request.Params)
			return
		}
		_ = conn.WriteJSON(map[string]any{"e": "markPriceUpdate", "E": int64(1000), "s": "ETHUSDT", "p": "200.25"})
		_, _, _ = conn.ReadMessage()
	}))
	defer server.Close()

	collector := newExecutionMarkCollector(context.Background(), "ws"+strings.TrimPrefix(server.URL, "http"), websocket.DefaultDialer, func() time.Time { return time.UnixMilli(1500).UTC() })
	collector.writeTimeout = 40 * time.Millisecond
	collector.reconnectIn = 10 * time.Millisecond
	writeEntered := make(chan struct{})
	writeRelease := make(chan struct{})
	writeReleased := false
	var writes atomic.Int32
	var writersInFlight atomic.Int32
	var concurrentWrite atomic.Bool
	collector.writeJSON = func(conn *websocket.Conn, value any) error {
		if writes.Add(1) == 2 {
			if writersInFlight.Add(1) != 1 {
				concurrentWrite.Store(true)
			}
			close(writeEntered)
			<-writeRelease
			writersInFlight.Add(-1)
			return context.DeadlineExceeded
		}
		if writersInFlight.Load() != 0 {
			concurrentWrite.Store(true)
		}
		return conn.WriteJSON(value)
	}
	defer collector.close()
	defer func() {
		if !writeReleased {
			close(writeRelease)
		}
	}()

	warmCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := collector.warm(warmCtx, "BTCUSDT"); err != nil {
		t.Fatalf("initial warm: %v", err)
	}
	firstResult := make(chan error, 1)
	go func() {
		_, err := collector.start("ETHUSDT")
		firstResult <- err
	}()
	select {
	case <-writeEntered:
	case <-time.After(time.Second):
		t.Fatal("first lazy subscription did not enter held writer")
	}
	secondCtx, secondCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer secondCancel()
	if _, err := collector.startWithContext(secondCtx, "SOLUSDT"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second subscriber err=%v, want its own context deadline while writer remains held", err)
	}
	if writes.Load() != 2 || concurrentWrite.Load() {
		t.Fatalf("writes=%d concurrent=%v, want second subscriber excluded from held writer", writes.Load(), concurrentWrite.Load())
	}
	close(writeRelease)
	writeReleased = true
	if err := <-firstResult; err == nil {
		t.Fatal("held lazy subscription unexpectedly succeeded")
	}
	ethWarmCtx, ethCancel := context.WithTimeout(context.Background(), time.Second)
	defer ethCancel()
	if err := collector.warm(ethWarmCtx, "ETHUSDT"); err != nil {
		t.Fatalf("warm after lazy-subscribe recovery: %v", err)
	}
	if got := collector.lookup("ETHUSDT", time.UnixMilli(1500)); got == nil || got.PriceDecimal != "200.25" {
		t.Fatalf("ETH mark after lazy-subscribe recovery = %+v", got)
	}
	if connections.Load() < 2 {
		t.Fatalf("connections = %d, want reconnect after held lazy subscription exits", connections.Load())
	}
	if concurrentWrite.Load() {
		t.Fatal("second lazy subscriber wrote concurrently with the held writer")
	}
}

func TestExecutionMarkCacheBoundsHistoryToTenMinutes(t *testing.T) {
	cache := newExecutionMarkCache()
	insertExecutionMark(t, cache, "BTCUSDT", "90", 1000, 1010)
	insertExecutionMark(t, cache, "BTCUSDT", "100", int64((11*time.Minute)/time.Millisecond)+1000, int64((11*time.Minute)/time.Millisecond)+1010)
	if got := cache.lookup("BTCUSDT", time.UnixMilli(1500)); got != nil {
		t.Fatalf("pruned sample lookup = %+v, want nil", got)
	}
}

func insertExecutionMark(t *testing.T, cache *executionMarkCache, symbol, price string, observedMS, receivedMS int64) {
	t.Helper()
	if err := cache.insert(symbol, adapter.ExecutionMark{
		PriceDecimal: price,
		ObservedAt:   time.UnixMilli(observedMS).UTC(),
		ReceivedAt:   time.UnixMilli(receivedMS).UTC(),
		Source:       executionMarkSource,
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}
}

type executionMarkRecordingExecutor struct {
	calls  int
	result orderexecutor.OrderResult
}

func (e *executionMarkRecordingExecutor) Execute(context.Context, orderexecutor.OrderRequest, portfoliometa.Meta) (orderexecutor.OrderResult, error) {
	e.calls++
	return e.result, nil
}

func TestIsolatedNonReduceOnlyOrderRequiresWarmMarkBeforeTransmission(t *testing.T) {
	collectorCtx, cancel := context.WithCancel(context.Background())
	cancel()
	collector := newExecutionMarkCollector(collectorCtx, "ws://unused.invalid", websocket.DefaultDialer, time.Now)
	recording := &executionMarkRecordingExecutor{}
	exec := orderExecutor{route: adapter.Route{Market: domain.MarketPerpetualFutures}, exec: recording, executionMarks: collector}

	got, err := exec.PlaceOrder(context.Background(), adapter.OrderRequest{
		Market: domain.MarketPerpetualFutures, MarginMode: domain.MarginModeIsolated,
		Symbol: "BTCUSDT", Side: "BUY", PositionSide: "LONG", OrderType: "MARKET", QtyDecimal: "1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if recording.calls != 0 {
		t.Fatalf("exchange transmission calls = %d, want 0", recording.calls)
	}
	if got.Status != "FAILED" || !strings.Contains(got.ErrorMessage, "EXECUTION_MARK_UNAVAILABLE") {
		t.Fatalf("result = %+v, want definite pre-transmission failure", got)
	}
}

func TestExecutedFillWithoutUsableMarkIsNotRejectedOrLost(t *testing.T) {
	collectorCtx, cancel := context.WithCancel(context.Background())
	cancel()
	collector := newExecutionMarkCollector(collectorCtx, "ws://unused.invalid", websocket.DefaultDialer, time.Now)
	tradeTime := time.UnixMilli(4000).UTC()
	recording := &executionMarkRecordingExecutor{result: orderexecutor.OrderResult{
		ExchangeOrderID: "order-1", ClientOrderID: "client-1", Symbol: "BTCUSDT", Side: "SELL", Status: "FILLED",
		OrigQtyDecimal: "1", ExecutedQtyDecimal: "1", RemainingQtyDecimal: "0", AvgPriceDecimal: "100", CumulativeQuoteQtyDecimal: "100",
		Fills: []orderexecutor.FillResult{{ExchangeTradeID: "trade-1", ExchangeOrderID: "order-1", Symbol: "BTCUSDT", QtyDecimal: "1", FillPriceDecimal: "100", FeeDecimal: "0", QuoteQtyDecimal: "100", FeeAsset: "USDT", TradeTime: tradeTime}},
	}}
	exec := orderExecutor{route: adapter.Route{Market: domain.MarketPerpetualFutures}, exec: recording, executionMarks: collector}

	got, err := exec.PlaceOrder(context.Background(), adapter.OrderRequest{
		Market: domain.MarketPerpetualFutures, MarginMode: domain.MarginModeCross,
		Symbol: "BTCUSDT", Side: "SELL", PositionSide: "BOTH", OrderType: "MARKET", QtyDecimal: "1", ClientOrderID: "client-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if recording.calls != 1 || got.Status != "FILLED" || len(got.Fills) != 1 || got.Fills[0].ExecutionMark != nil {
		t.Fatalf("result = %+v calls=%d, want executed fill preserved with nil mark", got, recording.calls)
	}
}

func TestSynchronousExecutedFillUsesHistoricalSampleNotLaterSample(t *testing.T) {
	collector := newExecutionMarkCollector(context.Background(), "ws://unused.invalid", websocket.DefaultDialer, time.Now)
	defer collector.close()
	insertExecutionMark(t, collector.cache, "BTCUSDT", "100", 1000, 1010)
	insertExecutionMark(t, collector.cache, "BTCUSDT", "101", 2000, 2010)
	tradeTime := time.UnixMilli(1500).UTC()
	recording := &executionMarkRecordingExecutor{result: orderexecutor.OrderResult{
		ExchangeOrderID: "order-1", ClientOrderID: "client-1", Symbol: "BTCUSDT", Side: "BUY", Status: "FILLED",
		OrigQtyDecimal: "1", ExecutedQtyDecimal: "1", RemainingQtyDecimal: "0", AvgPriceDecimal: "100", CumulativeQuoteQtyDecimal: "100",
		Fills: []orderexecutor.FillResult{{ExchangeTradeID: "trade-1", ExchangeOrderID: "order-1", Symbol: "BTCUSDT", QtyDecimal: "1", FillPriceDecimal: "100", FeeDecimal: "0", QuoteQtyDecimal: "100", FeeAsset: "USDT", TradeTime: tradeTime}},
	}}
	exec := orderExecutor{route: adapter.Route{Market: domain.MarketPerpetualFutures}, exec: recording, executionMarks: collector}
	got, err := exec.PlaceOrder(context.Background(), adapter.OrderRequest{Market: domain.MarketPerpetualFutures, MarginMode: domain.MarginModeCross, Symbol: "BTCUSDT", Side: "BUY", PositionSide: "BOTH", OrderType: "MARKET", QtyDecimal: "1", ClientOrderID: "client-1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Fills) != 1 || got.Fills[0].ExecutionMark == nil || got.Fills[0].ExecutionMark.PriceDecimal != "100" {
		t.Fatalf("sync execution mark = %+v, want price 100 from sample before trade", got.Fills)
	}
}

func TestFuturesUserDataFillGetsExecutionMarkButSpotDoesNot(t *testing.T) {
	collector := newExecutionMarkCollector(context.Background(), "ws://unused.invalid", nil, time.Now)
	insertExecutionMark(t, collector.cache, "BTCUSDT", "99.5", 1000, 1010)
	insertExecutionMark(t, collector.cache, "BTCUSDT", "101", 1600, 1610)
	futuresPayload := []byte(`{"e":"ORDER_TRADE_UPDATE","E":1600,"o":{"s":"BTCUSDT","c":"client-1","S":"BUY","ps":"LONG","o":"MARKET","f":"GTC","x":"TRADE","X":"FILLED","i":1,"t":2,"T":1500,"q":"1","p":"0","ap":"100","l":"1","L":"100","z":"1","n":"0","N":"USDT","R":false}}`)
	event, known, err := (UserDataStreamParser{Market: domain.MarketPerpetualFutures, executionMarks: collector}).ParseEvent(futuresPayload)
	if err != nil || !known {
		t.Fatalf("parse futures fill: known=%v err=%v", known, err)
	}
	if event.Order == nil || event.Order.ExecutionMark == nil || event.Order.ExecutionMark.PriceDecimal != "99.5" {
		t.Fatalf("futures execution mark = %+v", event.Order)
	}

	spotPayload := []byte(`{"e":"executionReport","E":1500,"s":"BTCUSDT","c":"client-1","S":"BUY","o":"MARKET","f":"GTC","x":"TRADE","X":"FILLED","i":1,"t":2,"q":"1","l":"1","L":"100","Y":"100","z":"1","Z":"100","n":"0","N":"USDT"}`)
	spotEvent, known, err := (UserDataStreamParser{Market: domain.MarketSpot, executionMarks: collector}).ParseEvent(spotPayload)
	if err != nil || !known {
		t.Fatalf("parse spot fill: known=%v err=%v", known, err)
	}
	if spotEvent.Order == nil || spotEvent.Order.ExecutionMark != nil {
		t.Fatalf("spot unexpectedly received execution mark: %+v", spotEvent.Order)
	}
}

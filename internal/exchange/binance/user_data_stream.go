package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/logger"
)

const MetricBinanceUserDataIgnoredTotal = "binance_user_data_ignored_total"

type UserDataStreamParser struct {
	Market         domain.Market
	executionMarks *executionMarkCollector
}

func NewUserDataStreamParser(market domain.Market) UserDataStreamParser {
	return UserDataStreamParser{Market: market}
}

func (p UserDataStreamParser) ParseEvent(payload []byte) (adapter.UserDataEvent, bool, error) {
	eventType, err := binanceUserDataEventType(payload)
	if err != nil {
		return adapter.UserDataEvent{}, false, err
	}
	switch p.Market {
	case domain.MarketSpot:
		switch eventType {
		case "executionReport":
			raw, err := ParseSpotUserDataOrderEvent(payload)
			if err != nil {
				return adapter.UserDataEvent{}, false, err
			}
			order := toAdapterUserDataOrderEvent(raw)
			return adapter.UserDataEvent{Kind: adapter.UserDataEventOrderUpdate, EventTime: order.EventTime, Order: &order}, true, nil
		case "ACCOUNT_UPDATE":
			return adapter.UserDataEvent{}, false, fmt.Errorf("binance Spot user data stream rejects Futures ACCOUNT_UPDATE")
		default:
			return adapter.UserDataEvent{}, false, nil
		}
	case domain.MarketPerpetualFutures:
		switch eventType {
		case "ORDER_TRADE_UPDATE":
			raw, err := ParseFuturesUserDataOrderEvent(payload)
			if err != nil {
				return adapter.UserDataEvent{}, false, err
			}
			order := toAdapterUserDataOrderEvent(raw)
			order.ExecutionMark = p.executionMarks.lookup(order.Symbol, order.TradeTime)
			return adapter.UserDataEvent{Kind: adapter.UserDataEventOrderUpdate, EventTime: order.EventTime, Order: &order}, true, nil
		case "ACCOUNT_UPDATE":
			event, err := ParseFuturesUserDataAccountEvent(payload)
			return event, err == nil, err
		default:
			return adapter.UserDataEvent{}, false, nil
		}
	default:
		return adapter.UserDataEvent{}, false, fmt.Errorf("unsupported binance user data stream market: %s", p.Market.String())
	}
}

func binanceUserDataEventType(payload []byte) (string, error) {
	var header struct {
		EventType string          `json:"e"`
		EventTime json.RawMessage `json:"E"`
	}
	if err := json.Unmarshal(payload, &header); err != nil {
		return "", fmt.Errorf("decode binance user data event header: %w", err)
	}
	eventType := strings.TrimSpace(header.EventType)
	if eventType == "" {
		return "", fmt.Errorf("binance user data event missing event type")
	}
	return eventType, nil
}

type ignoredUserDataMetric struct {
	Kind      string `json:"kind"`
	Metric    string `json:"metric"`
	Delta     int64  `json:"delta"`
	EventType string `json:"event_type"`
}

var ignoredUserDataMetricObserver struct {
	sync.RWMutex
	hook func(string)
}

func emitUserDataIgnoredEvent(ctx context.Context, eventType string) {
	eventType = strings.TrimSpace(eventType)
	if eventType == "" {
		return
	}
	payload, err := json.Marshal(ignoredUserDataMetric{Kind: "counter", Metric: MetricBinanceUserDataIgnoredTotal, Delta: 1, EventType: eventType})
	if err == nil {
		logger.Info(ctx, "system", string(payload))
	}
	ignoredUserDataMetricObserver.RLock()
	hook := ignoredUserDataMetricObserver.hook
	ignoredUserDataMetricObserver.RUnlock()
	if hook != nil {
		hook(eventType)
	}
}

func SetUserDataIgnoredEventMetricHookForTest(hook func(string)) func() {
	ignoredUserDataMetricObserver.Lock()
	previous := ignoredUserDataMetricObserver.hook
	ignoredUserDataMetricObserver.hook = hook
	ignoredUserDataMetricObserver.Unlock()
	return func() {
		ignoredUserDataMetricObserver.Lock()
		ignoredUserDataMetricObserver.hook = previous
		ignoredUserDataMetricObserver.Unlock()
	}
}

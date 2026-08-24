package binance

import (
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"
)

const userDataEventSourceWebsocket = "websocket"

type UserDataOrderEvent struct {
	EventSource                 string
	EventTime                   time.Time
	Symbol                      string
	ClientOrderID               string
	ExchangeOrderID             string
	ExchangeTradeID             string
	Side                        string
	PositionSide                string
	OrderType                   string
	TimeInForce                 string
	OrderStatus                 string
	ExecutionType               string
	LastFilledQtyDecimal        string
	LastFilledPriceDecimal      string
	LastQuoteQtyDecimal         string
	AccumulatedFilledQtyDecimal string
	CumulativeQuoteQtyDecimal   string
	OrigQtyDecimal              string
	RemainingQtyDecimal         string
	FeeDecimal                  string
	FeeAsset                    string
	ReduceOnly                  bool
	Liquidation                 bool
	LiquidationReason           string
}

type spotUserDataOrderPayload struct {
	EventType            string `json:"e"`
	EventTime            int64  `json:"E"`
	Symbol               string `json:"s"`
	ClientOrderID        string `json:"c"`
	Side                 string `json:"S"`
	OrderType            string `json:"o"`
	TimeInForce          string `json:"f"`
	ExecutionType        string `json:"x"`
	OrderStatus          string `json:"X"`
	ExchangeOrderID      *int64 `json:"i"`
	ExchangeTradeID      *int64 `json:"t"`
	OrigQty              string `json:"q"`
	LastFilledQty        string `json:"l"`
	LastFilledPrice      string `json:"L"`
	LastQuoteQty         string `json:"Y"`
	AccumulatedFilledQty string `json:"z"`
	CumulativeQuoteQty   string `json:"Z"`
	Fee                  string `json:"n"`
	FeeAsset             string `json:"N"`
}

type futuresUserDataOrderEnvelope struct {
	EventType string                      `json:"e"`
	EventTime int64                       `json:"E"`
	Order     futuresUserDataOrderPayload `json:"o"`
}

type futuresUserDataOrderPayload struct {
	Symbol               string `json:"s"`
	ClientOrderID        string `json:"c"`
	Side                 string `json:"S"`
	PositionSide         string `json:"ps"`
	OrderType            string `json:"o"`
	TimeInForce          string `json:"f"`
	ExecutionType        string `json:"x"`
	OrderStatus          string `json:"X"`
	ExchangeOrderID      *int64 `json:"i"`
	ExchangeTradeID      *int64 `json:"t"`
	OrigQty              string `json:"q"`
	Price                string `json:"p"`
	AveragePrice         string `json:"ap"`
	LastFilledQty        string `json:"l"`
	LastFilledPrice      string `json:"L"`
	AccumulatedFilledQty string `json:"z"`
	Fee                  string `json:"n"`
	FeeAsset             string `json:"N"`
	ReduceOnly           bool   `json:"R"`
}

func ParseSpotUserDataOrderEvent(payload []byte) (UserDataOrderEvent, error) {
	var raw spotUserDataOrderPayload
	if err := json.Unmarshal(payload, &raw); err != nil {
		return UserDataOrderEvent{}, fmt.Errorf("decode spot user data order event: %w", err)
	}
	if strings.TrimSpace(raw.EventType) != "executionReport" {
		return UserDataOrderEvent{}, fmt.Errorf("unsupported spot user data event type: %s", raw.EventType)
	}
	event, err := normalizeSpotUserDataOrder(raw)
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	if err := validateUserDataOrderEvent(event); err != nil {
		return UserDataOrderEvent{}, err
	}
	return event, nil
}

func ParseFuturesUserDataOrderEvent(payload []byte) (UserDataOrderEvent, error) {
	var raw futuresUserDataOrderEnvelope
	if err := json.Unmarshal(payload, &raw); err != nil {
		return UserDataOrderEvent{}, fmt.Errorf("decode futures user data order event: %w", err)
	}
	if strings.TrimSpace(raw.EventType) != "ORDER_TRADE_UPDATE" {
		return UserDataOrderEvent{}, fmt.Errorf("unsupported futures user data event type: %s", raw.EventType)
	}
	event, err := normalizeFuturesUserDataOrder(raw.EventTime, raw.Order)
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	if err := validateUserDataOrderEvent(event); err != nil {
		return UserDataOrderEvent{}, err
	}
	return event, nil
}

func normalizeSpotUserDataOrder(raw spotUserDataOrderPayload) (UserDataOrderEvent, error) {
	if err := validateUserDataIDs(raw.ExchangeOrderID, raw.ExchangeTradeID, normalizeUserDataText(raw.ExecutionType) == "TRADE"); err != nil {
		return UserDataOrderEvent{}, err
	}
	origQtyDecimal, origQtyRat, err := parseUserDataDecimal(raw.OrigQty, "orig qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	lastFilledQtyDecimal, _, err := parseUserDataDecimal(raw.LastFilledQty, "last filled qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	lastFilledPriceDecimal, _, err := parseUserDataDecimal(raw.LastFilledPrice, "last filled price")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	lastQuoteQtyDecimal, _, err := parseUserDataDecimal(raw.LastQuoteQty, "last quote qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	accumulatedFilledQtyDecimal, accumulatedFilledQtyRat, err := parseUserDataDecimal(raw.AccumulatedFilledQty, "accumulated filled qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	cumulativeQuoteQtyDecimal, _, err := parseUserDataDecimal(raw.CumulativeQuoteQty, "cumulative quote qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	remainingQtyDecimal, err := userDataRemainingQty(origQtyRat, accumulatedFilledQtyRat)
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	feeDecimal, feeRat, err := parseUserDataDecimal(raw.Fee, "fee")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	feeAsset := normalizeUserDataText(raw.FeeAsset)
	if feeRat.Sign() > 0 && feeAsset == "" {
		return UserDataOrderEvent{}, fmt.Errorf("fee asset is required for nonzero fee")
	}
	return UserDataOrderEvent{
		EventSource:                 userDataEventSourceWebsocket,
		EventTime:                   time.UnixMilli(raw.EventTime).UTC(),
		Symbol:                      normalizeUserDataText(raw.Symbol),
		ClientOrderID:               strings.TrimSpace(raw.ClientOrderID),
		ExchangeOrderID:             formatUserDataID(raw.ExchangeOrderID),
		ExchangeTradeID:             formatUserDataID(raw.ExchangeTradeID),
		Side:                        normalizeUserDataText(raw.Side),
		OrderType:                   normalizeUserDataText(raw.OrderType),
		TimeInForce:                 normalizeUserDataText(raw.TimeInForce),
		OrderStatus:                 normalizeUserDataText(raw.OrderStatus),
		ExecutionType:               normalizeUserDataText(raw.ExecutionType),
		LastFilledQtyDecimal:        lastFilledQtyDecimal,
		LastFilledPriceDecimal:      lastFilledPriceDecimal,
		LastQuoteQtyDecimal:         lastQuoteQtyDecimal,
		AccumulatedFilledQtyDecimal: accumulatedFilledQtyDecimal,
		CumulativeQuoteQtyDecimal:   cumulativeQuoteQtyDecimal,
		OrigQtyDecimal:              origQtyDecimal,
		RemainingQtyDecimal:         remainingQtyDecimal,
		FeeDecimal:                  feeDecimal,
		FeeAsset:                    feeAsset,
	}, nil
}

func normalizeFuturesUserDataOrder(eventTime int64, raw futuresUserDataOrderPayload) (UserDataOrderEvent, error) {
	liquidation, liquidationReason := futuresLiquidationReason(raw)
	if err := validateUserDataIDs(raw.ExchangeOrderID, raw.ExchangeTradeID, normalizeUserDataText(raw.ExecutionType) == "TRADE" || liquidation); err != nil {
		return UserDataOrderEvent{}, err
	}
	origQtyDecimal, origQtyRat, err := parseUserDataDecimal(raw.OrigQty, "orig qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	if _, _, err := parseUserDataDecimal(raw.Price, "order price"); err != nil {
		return UserDataOrderEvent{}, err
	}
	if _, _, err := parseUserDataDecimal(raw.AveragePrice, "average price"); err != nil {
		return UserDataOrderEvent{}, err
	}
	lastFilledQtyDecimal, _, err := parseUserDataDecimal(raw.LastFilledQty, "last filled qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	lastFilledPriceDecimal, _, err := parseUserDataDecimal(raw.LastFilledPrice, "last filled price")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	accumulatedFilledQtyDecimal, accumulatedFilledQtyRat, err := parseUserDataDecimal(raw.AccumulatedFilledQty, "accumulated filled qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	remainingQtyDecimal, err := userDataRemainingQty(origQtyRat, accumulatedFilledQtyRat)
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	feeDecimal, feeRat, err := parseUserDataDecimal(raw.Fee, "fee")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	feeAsset := normalizeUserDataText(raw.FeeAsset)
	if feeRat.Sign() > 0 && feeAsset == "" {
		return UserDataOrderEvent{}, fmt.Errorf("fee asset is required for nonzero fee")
	}
	return UserDataOrderEvent{
		EventSource:                 userDataEventSourceWebsocket,
		EventTime:                   time.UnixMilli(eventTime).UTC(),
		Symbol:                      normalizeUserDataText(raw.Symbol),
		ClientOrderID:               strings.TrimSpace(raw.ClientOrderID),
		ExchangeOrderID:             formatUserDataID(raw.ExchangeOrderID),
		ExchangeTradeID:             formatUserDataID(raw.ExchangeTradeID),
		Side:                        normalizeUserDataText(raw.Side),
		PositionSide:                normalizeUserDataText(raw.PositionSide),
		OrderType:                   normalizeUserDataText(raw.OrderType),
		TimeInForce:                 normalizeUserDataText(raw.TimeInForce),
		OrderStatus:                 normalizeUserDataText(raw.OrderStatus),
		ExecutionType:               normalizeUserDataText(raw.ExecutionType),
		LastFilledQtyDecimal:        lastFilledQtyDecimal,
		LastFilledPriceDecimal:      lastFilledPriceDecimal,
		LastQuoteQtyDecimal:         "",
		AccumulatedFilledQtyDecimal: accumulatedFilledQtyDecimal,
		CumulativeQuoteQtyDecimal:   "",
		OrigQtyDecimal:              origQtyDecimal,
		RemainingQtyDecimal:         remainingQtyDecimal,
		FeeDecimal:                  feeDecimal,
		FeeAsset:                    feeAsset,
		ReduceOnly:                  raw.ReduceOnly,
		Liquidation:                 liquidation,
		LiquidationReason:           liquidationReason,
	}, nil
}

func futuresLiquidationReason(raw futuresUserDataOrderPayload) (bool, string) {
	clientOrderID := strings.ToLower(strings.TrimSpace(raw.ClientOrderID))
	orderType := normalizeUserDataText(raw.OrderType)
	execType := normalizeUserDataText(raw.ExecutionType)
	if strings.HasPrefix(clientOrderID, "autoclose-") {
		return true, "AUTO_CLOSE"
	}
	switch orderType {
	case "LIQUIDATION":
		return true, "LIQUIDATION"
	case "ADL":
		return true, "ADL"
	}
	if execType == "CALCULATED" {
		return true, "CALCULATED"
	}
	return false, ""
}

func parseUserDataDecimal(raw, label string) (string, *big.Rat, error) {
	exact, _, value, err := parseExactBinanceDecimal(raw, label, false)
	return exact, value, err
}

func userDataRemainingQty(origQty, accumulatedFilledQty *big.Rat) (string, error) {
	if origQty.Sign() == 0 {
		return "0", nil
	}
	exact, _, err := exactDecimalSubtract(origQty, accumulatedFilledQty, "remaining qty")
	return exact, err
}

func validateUserDataOrderEvent(event UserDataOrderEvent) error {
	if event.TimeInForce == "FOK" && event.OrderStatus == "PARTIALLY_FILLED" {
		return fmt.Errorf("invalid websocket order update: FOK order cannot be PARTIALLY_FILLED")
	}
	return nil
}

func normalizeUserDataText(value string) string {
	return strings.ToUpper(strings.TrimSpace(value))
}

func validateUserDataIDs(orderID, tradeID *int64, requireTrade bool) error {
	if orderID == nil || *orderID <= 0 {
		return fmt.Errorf("exchange order id is required and must be positive")
	}
	if tradeID == nil {
		return fmt.Errorf("exchange trade id presence is required")
	}
	if requireTrade && *tradeID < 0 {
		return fmt.Errorf("exchange trade id is required for fill event")
	}
	return nil
}

func formatUserDataID(value *int64) string {
	if value == nil || *value < 0 {
		return ""
	}
	return strconv.FormatInt(*value, 10)
}

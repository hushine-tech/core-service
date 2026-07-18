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
	LastFilledQty               float64
	LastFilledQtyDecimal        string
	LastFilledPrice             float64
	LastFilledPriceDecimal      string
	LastQuoteQty                float64
	LastQuoteQtyDecimal         string
	AccumulatedFilledQty        float64
	AccumulatedFilledQtyDecimal string
	CumulativeQuoteQty          float64
	CumulativeQuoteQtyDecimal   string
	OrigQty                     float64
	OrigQtyDecimal              string
	RemainingQty                float64
	RemainingQtyDecimal         string
	Fee                         float64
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
	ExchangeOrderID      int64  `json:"i"`
	ExchangeTradeID      int64  `json:"t"`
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
	ExchangeOrderID      int64  `json:"i"`
	ExchangeTradeID      int64  `json:"t"`
	OrigQty              string `json:"q"`
	LastFilledQty        string `json:"l"`
	LastFilledPrice      string `json:"L"`
	LastQuoteQty         string `json:"Y"`
	AccumulatedFilledQty string `json:"z"`
	CumulativeQuoteQty   string `json:"Z"`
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
	origQtyDecimal, origQty, origQtyRat, err := parseUserDataDecimal(raw.OrigQty, "orig qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	lastFilledQtyDecimal, lastFilledQty, lastFilledQtyRat, err := parseUserDataDecimal(raw.LastFilledQty, "last filled qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	lastFilledPriceDecimal, lastFilledPrice, lastFilledPriceRat, err := parseUserDataDecimal(raw.LastFilledPrice, "last filled price")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	lastQuoteQtyDecimal, lastQuoteQty, err := userDataQuoteDecimal(raw.LastQuoteQty, lastFilledQtyRat, lastFilledPriceRat, "last quote qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	accumulatedFilledQtyDecimal, accumulatedFilledQty, accumulatedFilledQtyRat, err := parseUserDataDecimal(raw.AccumulatedFilledQty, "accumulated filled qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	cumulativeQuoteQtyDecimal, cumulativeQuoteQty, _, err := parseUserDataDecimal(raw.CumulativeQuoteQty, "cumulative quote qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	remainingQtyDecimal, remainingQty, err := userDataRemainingQty(origQtyRat, accumulatedFilledQtyRat)
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	feeDecimal, fee, _, err := parseUserDataDecimal(raw.Fee, "fee")
	if err != nil {
		return UserDataOrderEvent{}, err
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
		LastFilledQty:               lastFilledQty,
		LastFilledQtyDecimal:        lastFilledQtyDecimal,
		LastFilledPrice:             lastFilledPrice,
		LastFilledPriceDecimal:      lastFilledPriceDecimal,
		LastQuoteQty:                lastQuoteQty,
		LastQuoteQtyDecimal:         lastQuoteQtyDecimal,
		AccumulatedFilledQty:        accumulatedFilledQty,
		AccumulatedFilledQtyDecimal: accumulatedFilledQtyDecimal,
		CumulativeQuoteQty:          cumulativeQuoteQty,
		CumulativeQuoteQtyDecimal:   cumulativeQuoteQtyDecimal,
		OrigQty:                     origQty,
		OrigQtyDecimal:              origQtyDecimal,
		RemainingQty:                remainingQty,
		RemainingQtyDecimal:         remainingQtyDecimal,
		Fee:                         fee,
		FeeDecimal:                  feeDecimal,
		FeeAsset:                    normalizeUserDataText(raw.FeeAsset),
	}, nil
}

func normalizeFuturesUserDataOrder(eventTime int64, raw futuresUserDataOrderPayload) (UserDataOrderEvent, error) {
	origQtyDecimal, origQty, origQtyRat, err := parseUserDataDecimal(raw.OrigQty, "orig qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	lastFilledQtyDecimal, lastFilledQty, lastFilledQtyRat, err := parseUserDataDecimal(raw.LastFilledQty, "last filled qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	lastFilledPriceDecimal, lastFilledPrice, lastFilledPriceRat, err := parseUserDataDecimal(raw.LastFilledPrice, "last filled price")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	lastQuoteQtyDecimal, lastQuoteQty, err := userDataQuoteDecimal(raw.LastQuoteQty, lastFilledQtyRat, lastFilledPriceRat, "last quote qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	accumulatedFilledQtyDecimal, accumulatedFilledQty, accumulatedFilledQtyRat, err := parseUserDataDecimal(raw.AccumulatedFilledQty, "accumulated filled qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	cumulativeQuoteQtyDecimal, cumulativeQuoteQty, _, err := parseUserDataDecimal(raw.CumulativeQuoteQty, "cumulative quote qty")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	remainingQtyDecimal, remainingQty, err := userDataRemainingQty(origQtyRat, accumulatedFilledQtyRat)
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	feeDecimal, fee, _, err := parseUserDataDecimal(raw.Fee, "fee")
	if err != nil {
		return UserDataOrderEvent{}, err
	}
	liquidation, liquidationReason := futuresLiquidationReason(raw)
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
		LastFilledQty:               lastFilledQty,
		LastFilledQtyDecimal:        lastFilledQtyDecimal,
		LastFilledPrice:             lastFilledPrice,
		LastFilledPriceDecimal:      lastFilledPriceDecimal,
		LastQuoteQty:                lastQuoteQty,
		LastQuoteQtyDecimal:         lastQuoteQtyDecimal,
		AccumulatedFilledQty:        accumulatedFilledQty,
		AccumulatedFilledQtyDecimal: accumulatedFilledQtyDecimal,
		CumulativeQuoteQty:          cumulativeQuoteQty,
		CumulativeQuoteQtyDecimal:   cumulativeQuoteQtyDecimal,
		OrigQty:                     origQty,
		OrigQtyDecimal:              origQtyDecimal,
		RemainingQty:                remainingQty,
		RemainingQtyDecimal:         remainingQtyDecimal,
		Fee:                         fee,
		FeeDecimal:                  feeDecimal,
		FeeAsset:                    normalizeUserDataText(raw.FeeAsset),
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

func parseUserDataDecimal(raw, label string) (string, float64, *big.Rat, error) {
	if raw == "" {
		raw = "0"
	}
	return parseExactBinanceDecimal(raw, label, false)
}

func userDataQuoteDecimal(raw string, qty, price *big.Rat, label string) (string, float64, error) {
	derived := new(big.Rat).Mul(qty, price)
	if raw == "" {
		return exactDecimalFromRat(derived, label)
	}
	exact, display, value, err := parseUserDataDecimal(raw, label)
	if err != nil {
		return "", 0, err
	}
	if value.Cmp(derived) != 0 {
		return "", 0, fmt.Errorf("inconsistent %s: value=%s derived=%s", label, exact, exactDecimalText(derived))
	}
	return exact, display, nil
}

func userDataRemainingQty(origQty, accumulatedFilledQty *big.Rat) (string, float64, error) {
	if origQty.Sign() == 0 {
		return "0", 0, nil
	}
	return exactDecimalSubtract(origQty, accumulatedFilledQty, "remaining qty")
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

func formatUserDataID(value int64) string {
	if value < 0 {
		return ""
	}
	return strconv.FormatInt(value, 10)
}

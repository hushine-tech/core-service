package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/hushine-tech/core-service/internal/domain"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderfacts "github.com/hushine-tech/core-service/internal/order"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

// AdapterRouter dispatches order operations through the exchange capability registry.
type AdapterRouter struct {
	registry *exchangeadapter.Registry
}

func NewAdapterRouter(registry *exchangeadapter.Registry) *AdapterRouter {
	return &AdapterRouter{registry: registry}
}

func (r *AdapterRouter) Execute(ctx context.Context, req OrderRequest, meta portfoliometa.Meta) (OrderResult, error) {
	route := routeFromMeta(meta)
	exec, err := r.registry.OrderExecutor(route)
	if err != nil {
		return failedOrderResult(err), nil
	}
	credential, err := r.ParseCredential(ctx, route, meta)
	if err != nil {
		return failedOrderResult(err), nil
	}
	adapterRequest, err := toAdapterOrderRequest(req, meta, credential)
	if err != nil {
		return failedOrderResult(err), nil
	}
	result, err := exec.PlaceOrder(ctx, adapterRequest)
	if err != nil {
		return OrderResult{}, err
	}
	return ensureCompleteOrderResult(req, fromAdapterOrderResult(result)), nil
}

func (r *AdapterRouter) Resolve(ctx context.Context, req RecoveryRequest, meta portfoliometa.Meta) (OrderResult, error) {
	route := routeFromMeta(meta)
	reader, err := r.registry.OrderStateReader(route)
	if err != nil {
		return OrderResult{}, err
	}
	credential, err := r.ParseCredential(ctx, route, meta)
	if err != nil {
		return OrderResult{}, err
	}

	query := exchangeadapter.RecoverySnapshotRequest{
		PortfolioID:     req.PortfolioID,
		VenueID:         meta.VenueID,
		Exchange:        route.Exchange,
		Environment:     route.Environment,
		Market:          route.Market,
		Symbol:          req.Symbol,
		Side:            req.Side,
		OrigQtyDecimal:  req.OrigQtyDecimal,
		ClientOrderID:   req.ClientOrderID,
		ExchangeOrderID: req.ExchangeOrderID,
		Credential:      credential,
	}
	state, trades, err := reader.QueryRecoverySnapshot(ctx, query)
	if err != nil {
		if strings.TrimSpace(state.ExchangeOrderID) == "" {
			return OrderResult{}, err
		}
		out := fromAdapterOrderState(state, nil)
		out.FillPending = true
		out.ErrorMessage = err.Error()
		return out, nil
	}
	if pendingMsg := recoveredFillPendingMessage(req, state, trades); pendingMsg != "" {
		out := fromAdapterOrderState(state, nil)
		out.FillPending = true
		out.ErrorMessage = pendingMsg
		return out, nil
	}
	return fromAdapterOrderState(state, trades), nil
}

func (r *AdapterRouter) ParseCredential(ctx context.Context, route exchangeadapter.Route, meta portfoliometa.Meta) (exchangeadapter.ParsedCredential, error) {
	if route.Environment == domain.EnvironmentBacktest {
		return exchangeadapter.ParsedCredential{Exchange: route.Exchange, Environment: route.Environment}, nil
	}
	raw, metadata, err := credentialPayload(meta)
	if err != nil {
		return exchangeadapter.ParsedCredential{}, err
	}
	validator, err := r.registry.CredentialValidator(route)
	if err != nil {
		return exchangeadapter.ParsedCredential{}, err
	}
	parsed, err := validator.ValidateCredential(ctx, raw)
	if err != nil {
		return exchangeadapter.ParsedCredential{}, err
	}
	if parsed.Metadata == nil {
		parsed.Metadata = metadata
	}
	for key, value := range metadata {
		if strings.TrimSpace(parsed.Metadata[key]) == "" {
			parsed.Metadata[key] = value
		}
	}
	return parsed, nil
}

func credentialPayload(meta portfoliometa.Meta) (json.RawMessage, map[string]string, error) {
	payload := map[string]any{}
	if raw := strings.TrimSpace(meta.CredentialJSON); raw != "" {
		if err := json.Unmarshal([]byte(raw), &payload); err != nil {
			return nil, nil, fmt.Errorf("invalid credential json: %w", err)
		}
	}
	if strings.TrimSpace(meta.APIKey) != "" {
		payload["api_key"] = strings.TrimSpace(meta.APIKey)
	}
	if strings.TrimSpace(meta.APISecret) != "" {
		payload["api_secret"] = strings.TrimSpace(meta.APISecret)
	}
	apiKey, _ := payload["api_key"].(string)
	apiSecret, _ := payload["api_secret"].(string)
	if strings.TrimSpace(apiKey) == "" || strings.TrimSpace(apiSecret) == "" {
		return nil, nil, fmt.Errorf("credential requires api_key and api_secret")
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, nil, fmt.Errorf("marshal credential json: %w", err)
	}
	return raw, map[string]string{
		"api_key":    strings.TrimSpace(apiKey),
		"api_secret": strings.TrimSpace(apiSecret),
	}, nil
}

func routeFromMeta(meta portfoliometa.Meta) exchangeadapter.Route {
	return exchangeadapter.Route{
		VenueID:     meta.VenueID,
		Exchange:    domain.Exchange(meta.Exchange),
		Environment: domain.Environment(meta.Environment),
		Market:      domain.Market(meta.Market),
	}
}

func toAdapterOrderRequest(req OrderRequest, meta portfoliometa.Meta, credential exchangeadapter.ParsedCredential) (exchangeadapter.OrderRequest, error) {
	positionSide, err := domain.FuturesPositionSideLabel(req.PositionSide)
	if err != nil {
		return exchangeadapter.OrderRequest{}, err
	}
	return exchangeadapter.OrderRequest{
		UserID:           meta.UserID,
		PortfolioID:      req.PortfolioID,
		VenueID:          meta.VenueID,
		Exchange:         domain.Exchange(meta.Exchange),
		Environment:      domain.Environment(meta.Environment),
		Market:           domain.Market(meta.Market),
		Symbol:           req.Symbol,
		Side:             req.Side,
		PositionSide:     positionSide,
		MarginMode:       marginModeDomain(meta.MarginMode),
		PositionMode:     positionModeDomain(meta.PositionMode),
		OrderType:        req.OrderType,
		TimeInForce:      req.TimeInForce,
		PostOnly:         req.PostOnly,
		GoodTillDate:     req.GoodTillDate,
		ReduceOnly:       req.ReduceOnly,
		QtyDecimal:       req.QtyDecimal,
		PriceDecimal:     req.PriceDecimal,
		MarkPriceDecimal: req.MarkPriceDecimal,
		DefaultFeeRate:   meta.DefaultFeeRate,
		SlippageBps:      meta.SlippageBps,
		ClientOrderID:    req.ClientOrderID,
		Credential:       credential,
	}, nil
}

func fromAdapterOrderResult(result exchangeadapter.OrderResult) OrderResult {
	fills := make([]FillResult, 0, len(result.Fills))
	for _, fill := range result.Fills {
		fills = append(fills, FillResult{
			ExchangeTradeID:  fill.ExchangeTradeID,
			ExchangeOrderID:  fill.ExchangeOrderID,
			Symbol:           fill.Symbol,
			QtyDecimal:       fill.QtyDecimal,
			FillPriceDecimal: fill.FillPriceDecimal,
			FeeDecimal:       fill.FeeDecimal,
			QuoteQtyDecimal:  fill.QuoteQtyDecimal,
			FeeAsset:         fill.FeeAsset,
			FeeMissing:       fill.FeeMissing,
			TradeTime:        fill.TradeTime,
			ExecutionMark:    executionMarkFromAdapter(fill.ExecutionMark),
		})
	}
	return OrderResult{
		ExchangeOrderID:           result.ExchangeOrderID,
		ClientOrderID:             result.ClientOrderID,
		Symbol:                    result.Symbol,
		Side:                      result.Side,
		OrderType:                 result.OrderType,
		TimeInForce:               result.TimeInForce,
		Status:                    result.Status,
		OrigQtyDecimal:            result.OrigQtyDecimal,
		ExecutedQtyDecimal:        result.ExecutedQtyDecimal,
		RemainingQtyDecimal:       result.RemainingQtyDecimal,
		AvgPriceDecimal:           result.AvgPriceDecimal,
		PriceDecimal:              cloneStringPointer(result.PriceDecimal),
		CumulativeQuoteQtyDecimal: result.CumulativeQuoteQtyDecimal,
		Fills:                     fills,
		ErrorMessage:              result.ErrorMessage,
		FillPending:               result.FillPending,
	}
}

func fromAdapterOrderState(state exchangeadapter.OrderState, trades []exchangeadapter.FillDelta) OrderResult {
	fills := make([]FillResult, 0, len(trades))
	for _, fill := range trades {
		fills = append(fills, FillResult{
			ExchangeTradeID:  fill.ExchangeTradeID,
			ExchangeOrderID:  fill.ExchangeOrderID,
			Symbol:           fill.Symbol,
			QtyDecimal:       fill.QtyDecimal,
			FillPriceDecimal: fill.FillPriceDecimal,
			FeeDecimal:       fill.FeeDecimal,
			QuoteQtyDecimal:  fill.QuoteQtyDecimal,
			FeeAsset:         fill.FeeAsset,
			FeeMissing:       fill.FeeMissing,
			TradeTime:        fill.TradeTime,
			ExecutionMark:    executionMarkFromAdapter(fill.ExecutionMark),
		})
	}
	return OrderResult{
		ExchangeOrderID:           state.ExchangeOrderID,
		ClientOrderID:             state.ClientOrderID,
		Symbol:                    state.Symbol,
		Side:                      state.Side,
		Status:                    state.Status,
		OrigQtyDecimal:            state.OrigQtyDecimal,
		ExecutedQtyDecimal:        state.ExecutedQtyDecimal,
		RemainingQtyDecimal:       state.RemainingQtyDecimal,
		AvgPriceDecimal:           state.AvgPriceDecimal,
		PriceDecimal:              cloneStringPointer(state.PriceDecimal),
		CumulativeQuoteQtyDecimal: state.CumulativeQuoteQtyDecimal,
		Fills:                     fills,
	}
}

func cloneStringPointer(value *string) *string {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func executionMarkFromAdapter(mark *exchangeadapter.ExecutionMark) *lifecycle.ExecutionMark {
	if mark == nil {
		return nil
	}
	return &lifecycle.ExecutionMark{PriceDecimal: mark.PriceDecimal, ObservedAt: mark.ObservedAt, ReceivedAt: mark.ReceivedAt, Source: mark.Source}
}

func recoveredFillPendingMessage(expected RecoveryRequest, state exchangeadapter.OrderState, trades []exchangeadapter.FillDelta) string {
	fills := make([]orderfacts.RecoveryFillFacts, 0, len(trades))
	for _, fill := range trades {
		fills = append(fills, orderfacts.RecoveryFillFacts{
			ExchangeTradeID: fill.ExchangeTradeID, ExchangeOrderID: fill.ExchangeOrderID, Symbol: fill.Symbol, QtyDecimal: fill.QtyDecimal,
			FillPriceDecimal: fill.FillPriceDecimal, FeeDecimal: fill.FeeDecimal,
			QuoteQtyDecimal: fill.QuoteQtyDecimal, FeeAsset: fill.FeeAsset, FeeMissing: fill.FeeMissing, TradeTime: fill.TradeTime,
		})
	}
	if err := orderfacts.ValidateRecoveryCompleteness(orderfacts.RecoveryExpectedFacts{
		ExchangeOrderID: expected.ExchangeOrderID, ClientOrderID: expected.ClientOrderID,
		Symbol: expected.Symbol, Side: expected.Side, OrigQtyDecimal: expected.OrigQtyDecimal,
	}, orderfacts.RecoveryOrderFacts{
		ExchangeOrderID: state.ExchangeOrderID, ClientOrderID: state.ClientOrderID,
		Symbol: state.Symbol, Side: state.Side, Status: state.Status,
		OrigQtyDecimal: state.OrigQtyDecimal, ExecutedQtyDecimal: state.ExecutedQtyDecimal,
		RemainingQtyDecimal: state.RemainingQtyDecimal, AvgPriceDecimal: state.AvgPriceDecimal,
		PriceDecimal: state.PriceDecimal, CumulativeQuoteQtyDecimal: state.CumulativeQuoteQtyDecimal,
	}, fills); err != nil {
		return err.Error()
	}
	return ""
}

func ensureCompleteOrderResult(expected OrderRequest, result OrderResult) OrderResult {
	if strings.TrimSpace(result.ExchangeOrderID) == "" || isFailedOrderStatus(result.Status) {
		return result
	}
	fills := make([]orderfacts.RecoveryFillFacts, 0, len(result.Fills))
	for _, fill := range result.Fills {
		fills = append(fills, orderfacts.RecoveryFillFacts{
			ExchangeTradeID: fill.ExchangeTradeID, ExchangeOrderID: fill.ExchangeOrderID, Symbol: fill.Symbol, QtyDecimal: fill.QtyDecimal,
			FillPriceDecimal: fill.FillPriceDecimal, FeeDecimal: fill.FeeDecimal,
			QuoteQtyDecimal: fill.QuoteQtyDecimal, FeeAsset: fill.FeeAsset, FeeMissing: fill.FeeMissing, TradeTime: fill.TradeTime,
		})
	}
	if err := orderfacts.ValidateRecoveryCompleteness(orderfacts.RecoveryExpectedFacts{
		ClientOrderID: expected.ClientOrderID, Symbol: expected.Symbol, Side: expected.Side, OrigQtyDecimal: expected.QtyDecimal,
	}, orderfacts.RecoveryOrderFacts{
		ExchangeOrderID: result.ExchangeOrderID, ClientOrderID: result.ClientOrderID,
		Symbol: result.Symbol, Side: result.Side, Status: result.Status,
		OrigQtyDecimal: result.OrigQtyDecimal, ExecutedQtyDecimal: result.ExecutedQtyDecimal,
		RemainingQtyDecimal: result.RemainingQtyDecimal, AvgPriceDecimal: result.AvgPriceDecimal,
		PriceDecimal: result.PriceDecimal, CumulativeQuoteQtyDecimal: result.CumulativeQuoteQtyDecimal,
	}, fills); err != nil {
		result.Fills = nil
		result.FillPending = true
		result.ErrorMessage = err.Error()
	}
	return result
}

func isFailedOrderStatus(status string) bool {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "FAILED", "REJECTED":
		return true
	default:
		return false
	}
}

func failedOrderResult(err error) OrderResult {
	return OrderResult{Status: "FAILED", ErrorMessage: err.Error()}
}

func marginModeDomain(value string) domain.MarginMode {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "cross":
		return domain.MarginModeCross
	case "isolated":
		return domain.MarginModeIsolated
	default:
		return domain.MarginModeNone
	}
}

func positionModeDomain(value string) domain.PositionMode {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "one_way":
		return domain.PositionModeOneWay
	case "hedge":
		return domain.PositionModeHedge
	default:
		return domain.PositionModeNone
	}
}

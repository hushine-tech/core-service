package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderexecutor "github.com/hushine-tech/core-service/internal/order/executor"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

type orderStateReader struct {
	exec interface {
		Resolve(context.Context, orderexecutor.RecoveryRequest, portfoliometa.Meta) (orderexecutor.OrderResult, error)
	}
}

func (r orderStateReader) QueryOrder(ctx context.Context, req adapter.QueryOrderRequest) (adapter.OrderState, error) {
	result, err := r.exec.Resolve(ctx, orderexecutor.RecoveryRequest{
		PortfolioID:     req.PortfolioID,
		Symbol:          req.Symbol,
		ClientOrderID:   req.ClientOrderID,
		ExchangeOrderID: req.ExchangeOrderID,
	}, portfoliometa.Meta{
		PortfolioID:    req.PortfolioID,
		VenueID:        req.VenueID,
		APIKey:         req.Credential.Metadata["api_key"],
		APISecret:      req.Credential.Metadata["api_secret"],
		CredentialJSON: string(req.Credential.Raw),
	})
	if err != nil {
		return adapter.OrderState{}, err
	}
	return adapter.OrderState{
		ExchangeOrderID: result.ExchangeOrderID,
		ClientOrderID:   result.ClientOrderID,
		Symbol:          result.Symbol,
		Status:          result.Status,
		OrigQty:         result.OrigQty,
		ExecutedQty:     result.ExecutedQty,
		RemainingQty:    result.RemainingQty,
		AvgPrice:        result.AvgPrice,
	}, nil
}

func (r orderStateReader) QueryTrades(ctx context.Context, req adapter.QueryTradesRequest) ([]adapter.FillDelta, error) {
	result, err := r.exec.Resolve(ctx, orderexecutor.RecoveryRequest{
		PortfolioID:     req.PortfolioID,
		Symbol:          req.Symbol,
		ExchangeOrderID: req.ExchangeOrderID,
	}, portfoliometa.Meta{
		PortfolioID:    req.PortfolioID,
		VenueID:        req.VenueID,
		APIKey:         req.Credential.Metadata["api_key"],
		APISecret:      req.Credential.Metadata["api_secret"],
		CredentialJSON: string(req.Credential.Raw),
	})
	if err != nil {
		return nil, err
	}
	if result.FillPending {
		return nil, fmt.Errorf("order fills pending: %s", result.ErrorMessage)
	}
	return fromLegacyOrderResult(result).Fills, nil
}

type spotOrderStateReader struct {
	baseURL    string
	httpClient *http.Client
}

type spotTradeResponse struct {
	ID              int64  `json:"id"`
	OrderID         int64  `json:"orderId"`
	Price           string `json:"price"`
	Qty             string `json:"qty"`
	QuoteQty        string `json:"quoteQty"`
	Commission      string `json:"commission"`
	CommissionAsset string `json:"commissionAsset"`
	Time            int64  `json:"time"`
}

func (r spotOrderStateReader) QueryOrder(ctx context.Context, req adapter.QueryOrderRequest) (adapter.OrderState, error) {
	params := url.Values{}
	symbol := strings.ToUpper(strings.TrimSpace(req.Symbol))
	if symbol == "" {
		return adapter.OrderState{}, fmt.Errorf("symbol is required")
	}
	params.Set("symbol", symbol)
	if strings.TrimSpace(req.ClientOrderID) != "" {
		params.Set("origClientOrderId", strings.TrimSpace(req.ClientOrderID))
	} else if strings.TrimSpace(req.ExchangeOrderID) != "" {
		params.Set("orderId", strings.TrimSpace(req.ExchangeOrderID))
	} else {
		return adapter.OrderState{}, orderexecutor.ErrOrderNotFound
	}
	params.Set("timestamp", strconv.FormatInt(time.Now().UnixMilli(), 10))

	body, statusCode, err := r.signedRequest(ctx, http.MethodGet, "/api/v3/order", params, req.Credential)
	if err != nil {
		return adapter.OrderState{}, err
	}
	if statusCode != http.StatusOK {
		if isSpotOrderNotFound(body) {
			return adapter.OrderState{}, orderexecutor.ErrOrderNotFound
		}
		return adapter.OrderState{}, binanceStatusError(http.MethodGet, "/api/v3/order", statusCode, body, req.Credential)
	}

	var raw spotOrderResponse
	if err := json.Unmarshal(body, &raw); err != nil {
		return adapter.OrderState{}, fmt.Errorf("decode binance spot order query response: %w", err)
	}
	if raw.Code != 0 {
		if isSpotOrderNotFound(body) {
			return adapter.OrderState{}, orderexecutor.ErrOrderNotFound
		}
		return adapter.OrderState{}, binanceStatusError(http.MethodGet, "/api/v3/order", http.StatusOK, body, req.Credential)
	}
	return spotOrderStateFromResponse(raw, symbol)
}

func (r spotOrderStateReader) QueryTrades(ctx context.Context, req adapter.QueryTradesRequest) ([]adapter.FillDelta, error) {
	symbol := strings.ToUpper(strings.TrimSpace(req.Symbol))
	if symbol == "" {
		return nil, fmt.Errorf("symbol is required")
	}
	orderID := strings.TrimSpace(req.ExchangeOrderID)
	if orderID == "" {
		return nil, fmt.Errorf("exchange_order_id is required")
	}
	params := url.Values{}
	params.Set("symbol", symbol)
	params.Set("orderId", orderID)
	params.Set("timestamp", strconv.FormatInt(time.Now().UnixMilli(), 10))

	body, statusCode, err := r.signedRequest(ctx, http.MethodGet, "/api/v3/myTrades", params, req.Credential)
	if err != nil {
		return nil, err
	}
	if statusCode != http.StatusOK {
		return nil, binanceStatusError(http.MethodGet, "/api/v3/myTrades", statusCode, body, req.Credential)
	}
	var trades []spotTradeResponse
	if err := json.Unmarshal(body, &trades); err != nil {
		return nil, fmt.Errorf("decode binance spot trades response: %w", err)
	}
	out := make([]adapter.FillDelta, 0, len(trades))
	for _, trade := range trades {
		if trade.ID < 0 {
			return nil, fmt.Errorf("invalid spot trade id")
		}
		qtyDecimal, qty, qtyRat, err := parseExactBinanceDecimal(trade.Qty, "spot trade qty", true)
		if err != nil {
			return nil, err
		}
		priceDecimal, price, priceRat, err := parseExactBinanceDecimal(trade.Price, "spot trade price", true)
		if err != nil {
			return nil, err
		}
		feeDecimal, fee, _, err := parseExactBinanceDecimal(trade.Commission, "spot trade commission", false)
		if err != nil {
			return nil, err
		}
		derivedQuoteRat := new(big.Rat).Mul(qtyRat, priceRat)
		quoteQtyDecimal, quoteQty, err := exactDecimalFromRat(derivedQuoteRat, "spot trade quote_qty")
		if err != nil {
			return nil, err
		}
		if trade.QuoteQty != "" {
			var quoteQtyRat *big.Rat
			quoteQtyDecimal, quoteQty, quoteQtyRat, err = parseExactBinanceDecimal(trade.QuoteQty, "spot trade quote_qty", false)
			if err != nil {
				return nil, err
			}
			if quoteQtyRat.Cmp(derivedQuoteRat) != 0 {
				return nil, fmt.Errorf("inconsistent spot trade quote_qty: quote_qty=%s derived=%s", quoteQtyDecimal, exactDecimalText(derivedQuoteRat))
			}
		}
		tradeTime := time.Now().UTC()
		if trade.Time > 0 {
			tradeTime = time.UnixMilli(trade.Time).UTC()
		}
		out = append(out, adapter.FillDelta{
			ExchangeTradeID:  strconv.FormatInt(trade.ID, 10),
			ExchangeOrderID:  orderID,
			Symbol:           symbol,
			Qty:              qty,
			QtyDecimal:       qtyDecimal,
			FillPrice:        price,
			FillPriceDecimal: priceDecimal,
			Fee:              fee,
			FeeDecimal:       feeDecimal,
			QuoteQty:         quoteQty,
			QuoteQtyDecimal:  quoteQtyDecimal,
			FeeAsset:         strings.ToUpper(strings.TrimSpace(trade.CommissionAsset)),
			TradeTime:        tradeTime,
		})
	}
	return out, nil
}

func (r spotOrderStateReader) signedRequest(ctx context.Context, method, path string, params url.Values, credential adapter.ParsedCredential) ([]byte, int, error) {
	exec := orderExecutor{baseURL: r.baseURL, httpClient: r.httpClient}
	return exec.signedRequest(ctx, method, path, params, credential)
}

func spotOrderStateFromResponse(raw spotOrderResponse, fallbackSymbol string) (adapter.OrderState, error) {
	origQtyDecimal, origQty, origQtyRat, err := parseExactBinanceDecimal(raw.OrigQty, "spot order orig_qty", true)
	if err != nil {
		return adapter.OrderState{}, err
	}
	executedQtyDecimal, executedQty, executedQtyRat, err := parseExactBinanceDecimal(raw.ExecutedQty, "spot order executed_qty", false)
	if err != nil {
		return adapter.OrderState{}, err
	}
	remainingQtyDecimal, remainingQty, err := exactDecimalSubtract(origQtyRat, executedQtyRat, "spot order remaining_qty")
	if err != nil {
		return adapter.OrderState{}, err
	}
	priceDecimal, price, priceRat, err := parseExactBinanceDecimal(spotDecimalSource(raw.Price, "0", 0), "spot order price", false)
	if err != nil {
		return adapter.OrderState{}, err
	}
	var priceDecimalPointer *string
	if priceRat.Sign() > 0 {
		priceDecimalPointer = stringPointer(priceDecimal)
	}
	cumulativeQuoteQtyDecimal, _, cumulativeQuoteQtyRat, err := parseExactBinanceDecimal(
		spotDecimalSource(raw.CummulativeQuoteQty, "0", 0),
		"spot order cumulative_quote_qty",
		false,
	)
	if err != nil {
		return adapter.OrderState{}, err
	}
	avgPriceDecimal, avgPrice := spotAveragePriceExact(adapter.OrderRequest{}, priceRat, cumulativeQuoteQtyRat, executedQtyRat, nil, nil)
	exchangeOrderID := ""
	if raw.OrderID != 0 {
		exchangeOrderID = strconv.FormatInt(raw.OrderID, 10)
	}
	updatedAt := time.Now().UTC()
	if raw.UpdateTime > 0 {
		updatedAt = time.UnixMilli(raw.UpdateTime).UTC()
	} else if raw.Time > 0 {
		updatedAt = time.UnixMilli(raw.Time).UTC()
	}
	return adapter.OrderState{
		ExchangeOrderID:           exchangeOrderID,
		ClientOrderID:             raw.ClientOrderID,
		Symbol:                    firstNonEmpty(raw.Symbol, fallbackSymbol),
		Status:                    strings.ToUpper(firstNonEmpty(raw.Status, "NEW")),
		OrigQty:                   origQty,
		OrigQtyDecimal:            origQtyDecimal,
		ExecutedQty:               executedQty,
		ExecutedQtyDecimal:        executedQtyDecimal,
		RemainingQty:              remainingQty,
		RemainingQtyDecimal:       remainingQtyDecimal,
		AvgPrice:                  avgPrice,
		AvgPriceDecimal:           avgPriceDecimal,
		Price:                     price,
		PriceDecimal:              priceDecimalPointer,
		CumulativeQuoteQtyDecimal: cumulativeQuoteQtyDecimal,
		UpdatedAt:                 updatedAt,
	}, nil
}

func isSpotOrderNotFound(body []byte) bool {
	text := strings.ToLower(string(body))
	return strings.Contains(text, "order does not exist") || strings.Contains(text, "\"code\":-2013")
}

type simulatedOrderStateReader struct{}

func (simulatedOrderStateReader) QueryOrder(context.Context, adapter.QueryOrderRequest) (adapter.OrderState, error) {
	return adapter.OrderState{}, adapter.CapabilityUnsupported("order_state_reader")
}

func (simulatedOrderStateReader) QueryTrades(context.Context, adapter.QueryTradesRequest) ([]adapter.FillDelta, error) {
	return nil, adapter.CapabilityUnsupported("order_state_reader")
}

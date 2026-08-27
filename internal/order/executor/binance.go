package executor

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
	"github.com/hushine-tech/golang-lib/middleware/httpclient"
	elog "github.com/hushine-tech/golang-lib/pkg/log"
)

const (
	binanceLiveBaseURL    = "https://fapi.binance.com"
	binanceTestnetBaseURL = "https://testnet.binancefuture.com"

	defaultTradeLookupAttempts = 5
	defaultTradeLookupDelay    = 250 * time.Millisecond
	binanceGTDMinLead          = 600 * time.Second
)

// BinanceExecutor places real orders on Binance USDT-M futures via REST API.
type BinanceExecutor struct {
	baseURL             string
	httpClient          *httpclient.Client
	tradeLookupAttempts int
	tradeLookupDelay    time.Duration
}

func NewBinanceLiveExecutor(logger elog.Logger) *BinanceExecutor {
	return NewBinanceExecutorWithBaseURL(binanceLiveBaseURL, logger, "binance_order_live")
}

func NewBinanceTestnetExecutor(logger elog.Logger) *BinanceExecutor {
	return NewBinanceExecutorWithBaseURL(binanceTestnetBaseURL, logger, "binance_order_testnet")
}

func NewBinanceExecutorWithBaseURL(baseURL string, logger elog.Logger, clientName string) *BinanceExecutor {
	if strings.TrimSpace(clientName) == "" {
		clientName = "binance_order_custom"
	}
	return &BinanceExecutor{
		baseURL:             strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		httpClient:          httpclient.New(&http.Client{Timeout: 10 * time.Second}, safeBinanceExtAPILogger{next: logger}, clientName),
		tradeLookupAttempts: defaultTradeLookupAttempts,
		tradeLookupDelay:    defaultTradeLookupDelay,
	}
}

type safeBinanceExtAPILogger struct {
	next interface {
		ExtAPI(context.Context, elog.ExtAPILogEntry)
	}
}

func (l safeBinanceExtAPILogger) ExtAPI(ctx context.Context, entry elog.ExtAPILogEntry) {
	sensitiveValues := make([]string, 0, 2)
	for key, value := range entry.RequestHeader {
		if strings.EqualFold(key, "X-MBX-APIKEY") && strings.TrimSpace(value) != "" {
			sensitiveValues = append(sensitiveValues, value)
		}
	}
	if parsed, err := url.Parse(entry.FullURL); err == nil {
		if signature := parsed.Query().Get("signature"); signature != "" {
			sensitiveValues = append(sensitiveValues, signature)
		}
		parsed.RawQuery = ""
		parsed.ForceQuery = false
		entry.FullURL = parsed.String()
	} else {
		entry.FullURL = entry.URL
	}
	if body, err := url.ParseQuery(entry.RequestBody); err == nil {
		if signature := body.Get("signature"); signature != "" {
			sensitiveValues = append(sensitiveValues, signature)
		}
	}
	if signature, ok := entry.RequestParams["signature"].(string); ok && signature != "" {
		sensitiveValues = append(sensitiveValues, signature)
	}
	entry.RequestHeader = nil
	entry.RequestParams = nil
	entry.RequestBody = ""
	for _, value := range sensitiveValues {
		entry.ResponseBody = strings.ReplaceAll(entry.ResponseBody, value, "[REDACTED]")
	}
	if l.next != nil {
		l.next.ExtAPI(ctx, entry)
	}
}

type binanceOrderResponse struct {
	OrderID       *int64 `json:"orderId"`
	ClientOrderID string `json:"clientOrderId"`
	Symbol        string `json:"symbol"`
	Side          string `json:"side"`
	OrderType     string `json:"type"`
	TimeInForce   string `json:"timeInForce"`
	OrigQty       string `json:"origQty"`
	AvgPrice      string `json:"avgPrice"`
	Price         string `json:"price"`
	ExecutedQty   string `json:"executedQty"`
	CumQuote      string `json:"cumQuote"`
	Status        string `json:"status"` // "FILLED", "NEW", "REJECTED", ...
	Code          int    `json:"code"`   // non-zero on error
	Msg           string `json:"msg"`    // error message
}

type binanceTradeResponse struct {
	ID              *int64 `json:"id"`
	OrderID         *int64 `json:"orderId"`
	Symbol          string `json:"symbol"`
	Price           string `json:"price"`
	Qty             string `json:"qty"`
	QuoteQty        string `json:"quoteQty"`
	Commission      string `json:"commission"`
	CommissionAsset string `json:"commissionAsset"`
	Time            *int64 `json:"time"`
}

func (e *BinanceExecutor) Execute(ctx context.Context, req OrderRequest, meta portfoliometa.Meta) (OrderResult, error) {
	side, positionSide, err := normalizeBinanceOrderSide(req.Side, meta.PositionMode, req.PositionSide, req.ReduceOnly)
	if err != nil {
		return failed(req, err.Error()), nil
	}
	contract, err := normalizeBinanceFuturesOrderContract(req)
	if err != nil {
		return failed(req, err.Error()), nil
	}

	params := url.Values{}
	params.Set("symbol", strings.ToUpper(req.Symbol))
	params.Set("side", side)
	if positionSide != "" {
		params.Set("positionSide", positionSide)
	}
	params.Set("type", contract.OrderType)
	if contract.TimeInForce != "" {
		params.Set("timeInForce", contract.TimeInForce)
	}
	if contract.PriceDecimal != nil {
		params.Set("price", *contract.PriceDecimal)
	}
	if contract.GoodTillDateMS != "" {
		params.Set("goodTillDate", contract.GoodTillDateMS)
	}
	if contract.ReduceOnly {
		params.Set("reduceOnly", "true")
	}
	params.Set("newOrderRespType", "RESULT")
	params.Set("quantity", req.QtyDecimal)
	if strings.TrimSpace(req.ClientOrderID) != "" {
		params.Set("newClientOrderId", strings.TrimSpace(req.ClientOrderID))
	}
	params.Set("timestamp", strconv.FormatInt(time.Now().UnixMilli(), 10))
	body, statusCode, err := e.signedRequest(ctx, http.MethodPost, "/fapi/v1/order", params, meta)
	if err != nil {
		return OrderResult{}, err
	}
	if statusCode != http.StatusOK {
		return failed(req, fmt.Sprintf("HTTP %d: %s", statusCode, string(body))), nil
	}

	var orderResp binanceOrderResponse
	if err := json.Unmarshal(body, &orderResp); err != nil {
		return OrderResult{}, fmt.Errorf("parse response: %w", err)
	}

	// Binance may return error details in JSON body with non-zero Code even on 200.
	if orderResp.Code != 0 {
		return failed(req, fmt.Sprintf("binance error %d: %s", orderResp.Code, orderResp.Msg)), nil
	}

	normalizedRequest := req
	normalizedRequest.OrderType = contract.OrderType
	normalizedRequest.TimeInForce = contract.TimeInForce
	result, err := e.orderResultFromResponse(ctx, orderResp, normalizedRequest, "", meta)
	if err != nil {
		return failed(req, err.Error()), nil
	}
	return result, nil
}

type binanceFuturesOrderContract struct {
	OrderType      string
	TimeInForce    string
	PriceDecimal   *string
	GoodTillDateMS string
	ReduceOnly     bool
}

func normalizeBinanceFuturesOrderContract(req OrderRequest) (binanceFuturesOrderContract, error) {
	qty, err := executorDecimalRat(req.QtyDecimal, "quantity")
	if err != nil || qty.Sign() <= 0 {
		return binanceFuturesOrderContract{}, fmt.Errorf("quantity must be a positive exact decimal")
	}
	orderType := strings.ToUpper(strings.TrimSpace(req.OrderType))
	if orderType == "" {
		if req.PriceDecimal != nil {
			orderType = "LIMIT"
		} else {
			orderType = "MARKET"
		}
	}
	switch orderType {
	case "MARKET":
		if req.PriceDecimal != nil {
			return binanceFuturesOrderContract{}, fmt.Errorf("market order must not set price")
		}
		if req.PostOnly {
			return binanceFuturesOrderContract{}, fmt.Errorf("market order must not set post_only")
		}
		if strings.TrimSpace(req.TimeInForce) != "" {
			return binanceFuturesOrderContract{}, fmt.Errorf("market order must not set time_in_force")
		}
		if req.GoodTillDate != nil {
			return binanceFuturesOrderContract{}, fmt.Errorf("market order must not set good_till_date")
		}
		return binanceFuturesOrderContract{OrderType: "MARKET", ReduceOnly: req.ReduceOnly}, nil
	case "LIMIT":
		if req.PriceDecimal == nil {
			return binanceFuturesOrderContract{}, fmt.Errorf("limit order requires positive price")
		}
		price, err := executorDecimalRat(*req.PriceDecimal, "price")
		if err != nil || price.Sign() <= 0 {
			return binanceFuturesOrderContract{}, fmt.Errorf("limit order requires positive price")
		}
		tif := strings.ToUpper(strings.TrimSpace(req.TimeInForce))
		if tif == "" {
			tif = "GTC"
		}
		if req.PostOnly {
			if tif == "IOC" || tif == "FOK" || tif == "GTD" {
				return binanceFuturesOrderContract{}, fmt.Errorf("post_only cannot be combined with time_in_force=%s", tif)
			}
			if req.GoodTillDate != nil {
				return binanceFuturesOrderContract{}, fmt.Errorf("post_only cannot be combined with good_till_date")
			}
			return binanceFuturesOrderContract{
				OrderType:    "LIMIT",
				TimeInForce:  "GTX",
				PriceDecimal: req.PriceDecimal,
				ReduceOnly:   req.ReduceOnly,
			}, nil
		}
		if req.GoodTillDate != nil && tif != "GTD" {
			return binanceFuturesOrderContract{}, fmt.Errorf("good_till_date requires time_in_force=GTD")
		}
		switch tif {
		case "GTC", "IOC", "FOK":
			return binanceFuturesOrderContract{
				OrderType:    "LIMIT",
				TimeInForce:  tif,
				PriceDecimal: req.PriceDecimal,
				ReduceOnly:   req.ReduceOnly,
			}, nil
		case "GTD":
			if req.GoodTillDate == nil {
				return binanceFuturesOrderContract{}, fmt.Errorf("gtd limit order requires good_till_date")
			}
			if err := validateBinanceFuturesGoodTillDate(req.GoodTillDate, time.Now().UTC()); err != nil {
				return binanceFuturesOrderContract{}, err
			}
			return binanceFuturesOrderContract{
				OrderType:      "LIMIT",
				TimeInForce:    "GTD",
				PriceDecimal:   req.PriceDecimal,
				GoodTillDateMS: strconv.FormatInt(req.GoodTillDate.UTC().UnixMilli(), 10),
				ReduceOnly:     req.ReduceOnly,
			}, nil
		default:
			return binanceFuturesOrderContract{}, fmt.Errorf("unsupported time_in_force: %s", tif)
		}
	default:
		return binanceFuturesOrderContract{}, fmt.Errorf("unsupported order_type: %s", orderType)
	}
}

func validateBinanceFuturesGoodTillDate(goodTillDate *time.Time, now time.Time) error {
	if goodTillDate == nil {
		return fmt.Errorf("gtd limit order requires good_till_date")
	}
	if goodTillDate.UTC().Before(now.UTC().Add(binanceGTDMinLead)) {
		return fmt.Errorf("good_till_date must be at least 600s in the future")
	}
	return nil
}

func (e *BinanceExecutor) Resolve(ctx context.Context, req RecoveryRequest, meta portfoliometa.Meta) (OrderResult, error) {
	params := url.Values{}
	params.Set("symbol", strings.ToUpper(req.Symbol))
	if strings.TrimSpace(req.ClientOrderID) != "" {
		params.Set("origClientOrderId", strings.TrimSpace(req.ClientOrderID))
	} else if strings.TrimSpace(req.ExchangeOrderID) != "" {
		params.Set("orderId", strings.TrimSpace(req.ExchangeOrderID))
	} else {
		return OrderResult{}, ErrOrderNotFound
	}
	params.Set("timestamp", strconv.FormatInt(time.Now().UnixMilli(), 10))

	body, statusCode, err := e.signedRequest(ctx, http.MethodGet, "/fapi/v1/order", params, meta)
	if err != nil {
		return OrderResult{}, err
	}
	if statusCode != http.StatusOK {
		if isBinanceOrderNotFound(body) {
			return OrderResult{}, ErrOrderNotFound
		}
		return OrderResult{}, fmt.Errorf("HTTP %d: %s", statusCode, string(body))
	}

	var orderResp binanceOrderResponse
	if err := json.Unmarshal(body, &orderResp); err != nil {
		return OrderResult{}, fmt.Errorf("parse response: %w", err)
	}
	if orderResp.Code != 0 {
		if isBinanceOrderNotFound(body) {
			return OrderResult{}, ErrOrderNotFound
		}
		return OrderResult{}, fmt.Errorf("binance error %d: %s", orderResp.Code, orderResp.Msg)
	}
	return e.orderResultFromResponse(ctx, orderResp, OrderRequest{
		PortfolioID:   req.PortfolioID,
		Symbol:        req.Symbol,
		Side:          req.Side,
		QtyDecimal:    req.OrigQtyDecimal,
		ClientOrderID: req.ClientOrderID,
	}, req.ExchangeOrderID, meta)
}

func normalizeBinanceOrderSide(side string, positionMode string, positionSide portfoliov1.FuturesPositionSide, reduceOnly bool) (string, string, error) {
	sideUpper := strings.ToUpper(strings.TrimSpace(side))
	if sideUpper != "BUY" && sideUpper != "SELL" {
		return "", "", fmt.Errorf("unsupported order side: %q", side)
	}
	mode := strings.ToLower(strings.TrimSpace(positionMode))
	if mode == "" {
		mode = "one_way"
	}

	switch mode {
	case "one_way":
		if positionSide != portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_BOTH {
			return "", "", fmt.Errorf("one-way position mode requires BOTH position side, got %d", positionSide)
		}
		return sideUpper, "", nil
	case "hedge":
		if reduceOnly {
			return "", "", fmt.Errorf("reduceOnly cannot be sent in Binance hedge position mode")
		}
		switch positionSide {
		case portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_LONG:
			return sideUpper, "LONG", nil
		case portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_SHORT:
			return sideUpper, "SHORT", nil
		default:
			return "", "", fmt.Errorf("hedge position mode requires explicit LONG or SHORT position side, got %d", positionSide)
		}
	default:
		return "", "", fmt.Errorf("unsupported position mode: %q", positionMode)
	}
}

func sign(payload, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(payload))
	return hex.EncodeToString(mac.Sum(nil))
}

func failed(req OrderRequest, msg string) OrderResult {
	return OrderResult{
		Symbol:                    req.Symbol,
		Side:                      req.Side,
		Status:                    "FAILED",
		ClientOrderID:             req.ClientOrderID,
		OrderType:                 req.OrderType,
		TimeInForce:               req.TimeInForce,
		OrigQtyDecimal:            req.QtyDecimal,
		ExecutedQtyDecimal:        "0",
		RemainingQtyDecimal:       req.QtyDecimal,
		AvgPriceDecimal:           "0",
		PriceDecimal:              cloneStringPointer(req.PriceDecimal),
		CumulativeQuoteQtyDecimal: "0",
		ErrorMessage:              msg,
	}
}

func (e *BinanceExecutor) orderResultFromResponse(ctx context.Context, orderResp binanceOrderResponse, req OrderRequest, expectedExchangeOrderID string, meta portfoliometa.Meta) (OrderResult, error) {
	avgPrice := ""
	avgPriceMissing := strings.TrimSpace(orderResp.AvgPrice) == ""
	if !avgPriceMissing {
		var err error
		avgPrice, err = executorCanonicalDecimal(orderResp.AvgPrice, "average price")
		if err != nil {
			return OrderResult{}, err
		}
	}
	executedQty, err := executorDecimalRat(orderResp.ExecutedQty, "executed quantity")
	if err != nil {
		return OrderResult{}, err
	}
	origQty, err := executorDecimalRat(orderResp.OrigQty, "original quantity")
	if err != nil || origQty.Sign() <= 0 {
		return OrderResult{}, fmt.Errorf("invalid original quantity: %q", orderResp.OrigQty)
	}
	if executedQty.Cmp(origQty) > 0 {
		return OrderResult{}, fmt.Errorf("executed quantity exceeds original quantity")
	}
	remainingQty := new(big.Rat).Sub(origQty, executedQty)
	remainingQtyDecimal := executorRatDecimal(remainingQty)
	executedQtyDecimal, _ := executorCanonicalDecimal(orderResp.ExecutedQty, "executed quantity")
	origQtyDecimal, _ := executorCanonicalDecimal(orderResp.OrigQty, "original quantity")
	priceRat, err := executorDecimalRat(orderResp.Price, "order price")
	if err != nil {
		return OrderResult{}, err
	}
	var priceDecimal *string
	if priceRat.Sign() > 0 {
		price, _ := executorCanonicalDecimal(orderResp.Price, "order price")
		priceDecimal = cloneStringPointer(&price)
	}

	status := strings.ToUpper(strings.TrimSpace(orderResp.Status))
	exchangeOrderID := ""
	if orderResp.OrderID != nil && *orderResp.OrderID > 0 {
		exchangeOrderID = strconv.FormatInt(*orderResp.OrderID, 10)
	}
	clientOrderID := strings.TrimSpace(orderResp.ClientOrderID)
	symbol := strings.ToUpper(strings.TrimSpace(orderResp.Symbol))
	side := strings.ToUpper(strings.TrimSpace(orderResp.Side))
	orderType := strings.ToUpper(strings.TrimSpace(orderResp.OrderType))
	if orderType == "" {
		orderType = strings.ToUpper(strings.TrimSpace(req.OrderType))
	}
	timeInForce := strings.ToUpper(strings.TrimSpace(orderResp.TimeInForce))
	if timeInForce == "" {
		timeInForce = strings.ToUpper(strings.TrimSpace(req.TimeInForce))
	}

	var fills []FillResult
	missingFeeMessage := ""
	fillPending := false
	if avgPriceMissing {
		missingFeeMessage = "binance raw average price data unavailable"
		fillPending = true
	}
	if exchangeOrderID == "" || clientOrderID == "" || symbol == "" || side == "" || status == "" {
		missingFeeMessage = "binance raw order identity/status is incomplete"
		fillPending = true
	}
	if expectedExchangeOrderID != "" && exchangeOrderID != strings.TrimSpace(expectedExchangeOrderID) {
		missingFeeMessage = "binance raw exchange order identity does not match request"
		fillPending = true
	}
	if req.ClientOrderID != "" && clientOrderID != strings.TrimSpace(req.ClientOrderID) {
		missingFeeMessage = "binance raw client order identity does not match request"
		fillPending = true
	}
	if req.Symbol != "" && symbol != strings.ToUpper(strings.TrimSpace(req.Symbol)) {
		missingFeeMessage = "binance raw symbol does not match request"
		fillPending = true
	}
	if req.Side != "" && side != strings.ToUpper(strings.TrimSpace(req.Side)) {
		missingFeeMessage = "binance raw side does not match request"
		fillPending = true
	}
	if req.QtyDecimal != "" {
		expectedQty, expectedErr := executorDecimalRat(req.QtyDecimal, "expected original quantity")
		if expectedErr != nil || origQty.Cmp(expectedQty) != 0 {
			missingFeeMessage = "binance raw original quantity does not match request"
			fillPending = true
		}
	}
	cumulativeQuoteQtyDecimal, quoteErr := executorCanonicalDecimal(orderResp.CumQuote, "cumulative quote quantity")
	if quoteErr != nil {
		missingFeeMessage = fmt.Sprintf("binance raw cumulative quote data unavailable: %v", quoteErr)
		fillPending = true
	}
	if executedQty.Sign() > 0 && !fillPending {
		var tradeErr error
		fills, tradeErr = e.queryTradesUntilComplete(ctx, symbol, *orderResp.OrderID, executedQty, meta)
		if tradeErr != nil {
			missingFeeMessage = fmt.Sprintf("binance trade fee data not available after confirmed execution: %v", tradeErr)
			fillPending = true
			fills = nil
		}
	}

	return OrderResult{
		ExchangeOrderID:           exchangeOrderID,
		ClientOrderID:             clientOrderID,
		Symbol:                    symbol,
		Side:                      side,
		OrderType:                 orderType,
		TimeInForce:               timeInForce,
		Status:                    status,
		OrigQtyDecimal:            origQtyDecimal,
		ExecutedQtyDecimal:        executedQtyDecimal,
		RemainingQtyDecimal:       remainingQtyDecimal,
		AvgPriceDecimal:           avgPrice,
		PriceDecimal:              priceDecimal,
		CumulativeQuoteQtyDecimal: cumulativeQuoteQtyDecimal,
		Fills:                     fills,
		ErrorMessage:              missingFeeMessage,
		FillPending:               fillPending,
	}, nil
}

func (e *BinanceExecutor) queryTradesUntilComplete(
	ctx context.Context,
	symbol string,
	orderID int64,
	executedQty *big.Rat,
	meta portfoliometa.Meta,
) ([]FillResult, error) {
	attempts, delay := e.tradeLookupRetry()
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		fills, err := e.queryTrades(ctx, symbol, orderID, meta)
		if err == nil {
			tradeQty, qtyErr := totalFillQty(fills)
			if qtyErr != nil {
				lastErr = qtyErr
			} else if tradeQty.Cmp(executedQty) == 0 {
				return fills, nil
			} else {
				lastErr = fmt.Errorf("incomplete trade details: executed_qty=%s trade_qty=%s", executedQty.RatString(), tradeQty.RatString())
			}
		} else {
			lastErr = err
		}

		if attempt < attempts && delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("incomplete trade details: executed_qty=%s trade_qty=0", executedQty.RatString())
	}
	return nil, lastErr
}

func (e *BinanceExecutor) tradeLookupRetry() (int, time.Duration) {
	attempts := e.tradeLookupAttempts
	if attempts <= 0 {
		attempts = defaultTradeLookupAttempts
	}
	delay := e.tradeLookupDelay
	if delay < 0 {
		delay = 0
	}
	return attempts, delay
}

func totalFillQty(fills []FillResult) (*big.Rat, error) {
	total := new(big.Rat)
	for _, fill := range fills {
		qty, err := executorDecimalRat(fill.QtyDecimal, "trade quantity")
		if err != nil {
			return nil, err
		}
		total.Add(total, qty)
	}
	return total, nil
}

func (e *BinanceExecutor) queryTrades(ctx context.Context, symbol string, orderID int64, meta portfoliometa.Meta) ([]FillResult, error) {
	if orderID == 0 {
		return nil, nil
	}
	params := url.Values{}
	params.Set("symbol", symbol)
	params.Set("orderId", strconv.FormatInt(orderID, 10))
	params.Set("timestamp", strconv.FormatInt(time.Now().UnixMilli(), 10))
	body, statusCode, err := e.signedRequest(ctx, http.MethodGet, "/fapi/v1/userTrades", params, meta)
	if err != nil {
		return nil, err
	}
	if statusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d: %s", statusCode, string(body))
	}
	var trades []binanceTradeResponse
	if err := json.Unmarshal(body, &trades); err != nil {
		return nil, fmt.Errorf("parse trades response: %w", err)
	}
	out := make([]FillResult, 0, len(trades))
	for _, trade := range trades {
		if trade.ID == nil || *trade.ID < 0 {
			return nil, fmt.Errorf("trade id is required")
		}
		if trade.OrderID == nil || *trade.OrderID <= 0 || *trade.OrderID != orderID {
			return nil, fmt.Errorf("trade order id is required and must match queried order")
		}
		if trade.Time == nil || *trade.Time <= 0 {
			return nil, fmt.Errorf("trade time is required and must be positive")
		}
		tradeSymbol := strings.ToUpper(strings.TrimSpace(trade.Symbol))
		if tradeSymbol == "" || tradeSymbol != strings.ToUpper(strings.TrimSpace(symbol)) {
			return nil, fmt.Errorf("trade symbol is required and must match queried order")
		}
		qtyDecimal, err := executorCanonicalDecimal(trade.Qty, "trade quantity")
		if err != nil {
			return nil, err
		}
		if _, err := executorDecimalRat(qtyDecimal, "trade quantity"); err != nil {
			return nil, err
		}
		priceDecimal, err := executorCanonicalDecimal(trade.Price, "trade price")
		if err != nil {
			return nil, err
		}
		if _, err := executorDecimalRat(priceDecimal, "trade price"); err != nil {
			return nil, err
		}
		quoteQtyDecimal, err := executorCanonicalDecimal(trade.QuoteQty, "trade quote quantity")
		if err != nil {
			return nil, err
		}
		fee, err := executorCanonicalDecimal(trade.Commission, "trade commission")
		if err != nil {
			return nil, err
		}
		feeValue, err := executorDecimalRat(fee, "trade commission")
		if err != nil {
			return nil, err
		}
		feeAsset := strings.ToUpper(strings.TrimSpace(trade.CommissionAsset))
		if feeValue.Sign() > 0 && feeAsset == "" {
			return nil, fmt.Errorf("trade commission asset is required for nonzero commission")
		}
		out = append(out, FillResult{
			ExchangeTradeID:  strconv.FormatInt(*trade.ID, 10),
			ExchangeOrderID:  strconv.FormatInt(*trade.OrderID, 10),
			Symbol:           tradeSymbol,
			QtyDecimal:       qtyDecimal,
			FillPriceDecimal: priceDecimal,
			FeeDecimal:       fee,
			QuoteQtyDecimal:  quoteQtyDecimal,
			FeeAsset:         feeAsset,
			TradeTime:        time.UnixMilli(*trade.Time).UTC(),
		})
	}
	return out, nil
}

func (e *BinanceExecutor) signedRequest(ctx context.Context, method, path string, params url.Values, meta portfoliometa.Meta) ([]byte, int, error) {
	sig := sign(params.Encode(), meta.APISecret)
	params.Set("signature", sig)

	endpoint := e.baseURL + path
	var body io.Reader
	if method == http.MethodGet {
		endpoint += "?" + params.Encode()
	} else {
		body = strings.NewReader(params.Encode())
	}
	httpReq, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return nil, 0, fmt.Errorf("build request: %w", err)
	}
	httpReq.Header.Set("X-MBX-APIKEY", meta.APIKey)
	httpReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := e.httpClient.Do(ctx, httpReq)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	payload, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, 0, fmt.Errorf("read body: %w", err)
	}
	return payload, resp.StatusCode, nil
}

func isBinanceOrderNotFound(body []byte) bool {
	text := strings.ToLower(string(body))
	return strings.Contains(text, "order does not exist") || strings.Contains(text, "\"code\":-2013")
}

func nonEmptyStr(primary, fallback string) string {
	if strings.TrimSpace(primary) != "" {
		return primary
	}
	return fallback
}

func executorCanonicalDecimal(raw, field string) (string, error) {
	value, err := orderrisk.CanonicalUnsignedDecimal(raw)
	if err != nil {
		return "", fmt.Errorf("invalid %s %q: %w", field, raw, err)
	}
	return value, nil
}

func executorDecimalRat(raw, field string) (*big.Rat, error) {
	value, err := executorCanonicalDecimal(raw, field)
	if err != nil {
		return nil, err
	}
	rat, ok := new(big.Rat).SetString(value)
	if !ok {
		return nil, fmt.Errorf("invalid %s %q", field, raw)
	}
	return rat, nil
}

func executorRatDecimal(value *big.Rat) string {
	raw := value.FloatString(18)
	raw = strings.TrimRight(strings.TrimRight(raw, "0"), ".")
	if raw == "" {
		return "0"
	}
	return raw
}

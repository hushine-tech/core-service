package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderexecutor "github.com/hushine-tech/core-service/internal/order/executor"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

const binanceGTDMinLead = 600 * time.Second

type orderExecutor struct {
	route      adapter.Route
	baseURL    string
	httpClient *http.Client
	exec       interface {
		Execute(context.Context, orderexecutor.OrderRequest, portfoliometa.Meta) (orderexecutor.OrderResult, error)
	}
}

func (e orderExecutor) PlaceOrder(ctx context.Context, req adapter.OrderRequest) (adapter.OrderResult, error) {
	market := firstMarket(req.Market, e.route.Market)
	contract, err := normalizeBinanceOrderContract(req, market, e.supportsGTD(market))
	if err != nil {
		return failedAdapterOrder(req, err.Error()), nil
	}
	if market == domain.MarketSpot {
		return e.placeSpotOrder(ctx, req, contract)
	}
	if e.exec == nil {
		return failedAdapterOrder(req, "binance futures order executor is not configured"), nil
	}
	result, err := e.exec.Execute(ctx, toLegacyOrderRequest(req), toPortfolioMeta(req))
	if err != nil {
		return adapter.OrderResult{}, binanceTransportError(http.MethodPost, "/fapi/v1/order", req.Credential, err)
	}
	out := fromLegacyOrderResult(result)
	out.ErrorMessage = sanitizeBinanceText(out.ErrorMessage, req.Credential)
	return out, nil
}

type simulatedOrderExecutor struct {
	route adapter.Route
}

func (e simulatedOrderExecutor) PlaceOrder(_ context.Context, req adapter.OrderRequest) (adapter.OrderResult, error) {
	market := firstMarket(req.Market, e.route.Market)
	if _, err := normalizeBinanceOrderContract(req, market, false); err != nil {
		return failedAdapterOrder(req, err.Error()), nil
	}
	orderType := firstNonEmpty(req.OrderType, "MARKET")
	if strings.EqualFold(orderType, "LIMIT") {
		return placeSimulatedLimitOrder(req, orderType)
	}
	return placeSimulatedMarketOrder(req, orderType)
}

func placeSimulatedMarketOrder(req adapter.OrderRequest, orderType string) (adapter.OrderResult, error) {
	qtyDecimal, _, qtyRat, err := parseExactBinanceDecimal(req.QtyDecimal, "simulated quantity", true)
	if err != nil {
		return adapter.OrderResult{}, err
	}
	_, _, referencePriceRat, err := parseExactBinanceDecimal(req.MarkPriceDecimal, "simulated mark price", true)
	if err != nil {
		return adapter.OrderResult{}, err
	}
	side, err := normalizeOrderSide(req.Side)
	if err != nil {
		return adapter.OrderResult{}, err
	}
	slippageBps, ok := new(big.Rat).SetString(strconv.FormatFloat(req.SlippageBps, 'f', -1, 64))
	if !ok || slippageBps.Sign() < 0 {
		return adapter.OrderResult{}, fmt.Errorf("invalid simulated slippage bps")
	}
	fillFactor := new(big.Rat).SetInt64(10_000)
	if side == "BUY" {
		fillFactor.Add(fillFactor, slippageBps)
	} else {
		fillFactor.Sub(fillFactor, slippageBps)
	}
	if fillFactor.Sign() <= 0 {
		return adapter.OrderResult{}, fmt.Errorf("invalid simulated slippage bps")
	}
	fillPriceRat := new(big.Rat).Mul(
		referencePriceRat,
		new(big.Rat).Quo(fillFactor, new(big.Rat).SetInt64(10_000)),
	)
	fillPriceSource := fillPriceRat.FloatString(8)
	fillPriceDecimal, _, fillPriceRat, err := parseExactBinanceDecimal(fillPriceSource, "simulated fill price", true)
	if err != nil {
		return adapter.OrderResult{}, err
	}
	quoteDecimal, _, err := exactDecimalMultiply(qtyRat, fillPriceRat, "simulated quote quantity")
	if err != nil {
		return adapter.OrderResult{}, err
	}
	feeRateSource := strconv.FormatFloat(req.DefaultFeeRate, 'f', -1, 64)
	_, _, feeRateRat, err := parseExactBinanceDecimal(feeRateSource, "simulated fee rate", false)
	if err != nil {
		return adapter.OrderResult{}, err
	}
	quoteRat, ok := new(big.Rat).SetString(quoteDecimal)
	if !ok {
		return adapter.OrderResult{}, fmt.Errorf("invalid simulated quote quantity")
	}
	feeDecimal, _, err := exactDecimalMultiply(quoteRat, feeRateRat, "simulated fee")
	if err != nil {
		return adapter.OrderResult{}, err
	}
	now := time.Now().UTC()
	exchangeOrderID := fmt.Sprintf("sim-%d", now.UnixNano())
	tradeID := fmt.Sprintf("sim-trade-%d", now.UnixNano())
	zero := "0"
	return adapter.OrderResult{
		ExchangeOrderID:           exchangeOrderID,
		ClientOrderID:             strings.TrimSpace(req.ClientOrderID),
		Symbol:                    strings.ToUpper(strings.TrimSpace(req.Symbol)),
		Side:                      side,
		PositionSide:              req.PositionSide,
		OrderType:                 orderType,
		TimeInForce:               req.TimeInForce,
		Status:                    "FILLED",
		OrigQtyDecimal:            qtyDecimal,
		ExecutedQtyDecimal:        qtyDecimal,
		RemainingQtyDecimal:       zero,
		AvgPriceDecimal:           fillPriceDecimal,
		PriceDecimal:              nil,
		CumulativeQuoteQtyDecimal: quoteDecimal,
		Fills: []adapter.FillDelta{{
			ExchangeTradeID:  tradeID,
			ExchangeOrderID:  exchangeOrderID,
			Symbol:           strings.ToUpper(strings.TrimSpace(req.Symbol)),
			QtyDecimal:       qtyDecimal,
			FillPriceDecimal: fillPriceDecimal,
			FeeDecimal:       feeDecimal,
			QuoteQtyDecimal:  quoteDecimal,
			FeeAsset:         "USDT",
			TradeTime:        now,
		}},
	}, nil
}

func placeSimulatedLimitOrder(req adapter.OrderRequest, orderType string) (adapter.OrderResult, error) {
	side, err := normalizeOrderSide(req.Side)
	if err != nil {
		return adapter.OrderResult{}, err
	}
	qtyDecimal, qty, qtyRat, err := parseExactBinanceDecimal(
		req.QtyDecimal,
		"simulated quantity",
		true,
	)
	if err != nil {
		return adapter.OrderResult{}, err
	}
	priceSource := stringPointerValue(req.PriceDecimal)
	if priceSource == "" {
		return adapter.OrderResult{}, fmt.Errorf("simulated limit order requires positive limit price")
	}
	priceDecimal, limitPrice, priceRat, err := parseExactBinanceDecimal(
		priceSource,
		"simulated limit price",
		true,
	)
	if err != nil {
		return adapter.OrderResult{}, err
	}
	_, markPrice, _, err := parseExactBinanceDecimal(req.MarkPriceDecimal, "simulated mark price", true)
	if err != nil {
		return adapter.OrderResult{}, err
	}

	exchangeOrderID := fmt.Sprintf("sim-%d", time.Now().UnixNano())
	timeInForce := firstNonEmpty(req.TimeInForce, "GTC")
	now := time.Now().UTC()
	match := lifecycle.MatchBacktestLimitGTC(lifecycle.BacktestLimitOrder{
		PortfolioID:     req.PortfolioID,
		VenueID:         req.VenueID,
		Environment:     int32(req.Environment),
		Exchange:        int32(req.Exchange),
		Market:          int32(req.Market),
		PositionSide:    positionSideCode(req.PositionSide),
		ExchangeOrderID: exchangeOrderID,
		ClientOrderID:   strings.TrimSpace(req.ClientOrderID),
		Symbol:          strings.ToUpper(strings.TrimSpace(req.Symbol)),
		Side:            side,
		Qty:             qty,
		LimitPrice:      limitPrice,
		FeeRate:         req.DefaultFeeRate,
	}, lifecycle.BacktestBar{
		Symbol: strings.ToUpper(strings.TrimSpace(req.Symbol)),
		Time:   now,
		Open:   markPrice,
		High:   markPrice,
		Low:    markPrice,
		Close:  markPrice,
	})

	out := adapter.OrderResult{
		ExchangeOrderID:           exchangeOrderID,
		ClientOrderID:             strings.TrimSpace(req.ClientOrderID),
		Symbol:                    match.State.Symbol,
		Side:                      side,
		PositionSide:              req.PositionSide,
		OrderType:                 orderType,
		TimeInForce:               timeInForce,
		Status:                    match.State.Status,
		OrigQtyDecimal:            qtyDecimal,
		ExecutedQtyDecimal:        "0",
		RemainingQtyDecimal:       qtyDecimal,
		AvgPriceDecimal:           "0",
		PriceDecimal:              stringPointer(priceDecimal),
		CumulativeQuoteQtyDecimal: "0",
	}
	if match.Event != nil {
		quoteRat := new(big.Rat).Mul(qtyRat, priceRat)
		quoteDecimal, _, err := exactDecimalFromRat(
			quoteRat,
			"simulated quote quantity",
		)
		if err != nil {
			return adapter.OrderResult{}, err
		}
		feeRateSource := strconv.FormatFloat(req.DefaultFeeRate, 'f', -1, 64)
		_, _, feeRateRat, err := parseExactBinanceDecimal(
			feeRateSource,
			"simulated fee rate",
			false,
		)
		if err != nil {
			return adapter.OrderResult{}, err
		}
		feeDecimal, _, err := exactDecimalMultiply(
			quoteRat,
			feeRateRat,
			"simulated fee",
		)
		if err != nil {
			return adapter.OrderResult{}, err
		}
		out.ExecutedQtyDecimal = qtyDecimal
		out.RemainingQtyDecimal = "0"
		out.AvgPriceDecimal = priceDecimal
		out.CumulativeQuoteQtyDecimal = quoteDecimal
		out.Fills = []adapter.FillDelta{{
			ExchangeTradeID:  fmt.Sprintf("sim-trade-%d", time.Now().UnixNano()),
			ExchangeOrderID:  exchangeOrderID,
			Symbol:           out.Symbol,
			QtyDecimal:       qtyDecimal,
			FillPriceDecimal: priceDecimal,
			FeeDecimal:       feeDecimal,
			QuoteQtyDecimal:  quoteDecimal,
			FeeAsset:         "USDT",
			TradeTime:        now,
		}}
	}
	return out, nil
}

type binanceOrderContract struct {
	OrderType      string
	TimeInForce    string
	PriceDecimal   *string
	GoodTillDateMS string
	ReduceOnly     bool
}

func normalizeBinanceOrderContract(req adapter.OrderRequest, market domain.Market, supportsGTD bool) (binanceOrderContract, error) {
	if _, _, _, err := parseExactBinanceDecimal(req.QtyDecimal, "quantity", true); err != nil {
		return binanceOrderContract{}, fmt.Errorf("quantity must be a positive exact decimal")
	}
	orderType := strings.ToUpper(strings.TrimSpace(req.OrderType))
	if orderType == "" {
		if req.PriceDecimal != nil {
			orderType = "LIMIT"
		} else {
			orderType = "MARKET"
		}
	}

	if market == domain.MarketSpot && req.ReduceOnly {
		// Spot reduce_only 是平台语义；SELL 的 unlocked quantity 校验留给 Task 4 RiskGate。
		if strings.EqualFold(strings.TrimSpace(req.Side), "BUY") {
			return binanceOrderContract{}, fmt.Errorf("spot reduce_only BUY is unsupported")
		}
	}

	switch orderType {
	case "MARKET":
		if req.PriceDecimal != nil {
			return binanceOrderContract{}, fmt.Errorf("market order must not set price")
		}
		if req.PostOnly {
			return binanceOrderContract{}, fmt.Errorf("market order must not set post_only")
		}
		if strings.TrimSpace(req.TimeInForce) != "" {
			return binanceOrderContract{}, fmt.Errorf("market order must not set time_in_force")
		}
		if req.GoodTillDate != nil {
			return binanceOrderContract{}, fmt.Errorf("market order must not set good_till_date")
		}
		return binanceOrderContract{
			OrderType:  "MARKET",
			ReduceOnly: market == domain.MarketPerpetualFutures && req.ReduceOnly,
		}, nil
	case "LIMIT":
		if req.PriceDecimal == nil {
			return binanceOrderContract{}, fmt.Errorf("limit order requires positive price")
		}
		if _, _, _, err := parseExactBinanceDecimal(*req.PriceDecimal, "price", true); err != nil {
			return binanceOrderContract{}, fmt.Errorf("limit order requires positive price")
		}
		tif := strings.ToUpper(strings.TrimSpace(req.TimeInForce))
		if tif == "" {
			tif = "GTC"
		}
		if req.PostOnly {
			if tif == "IOC" || tif == "FOK" || tif == "GTD" {
				return binanceOrderContract{}, fmt.Errorf("post_only cannot be combined with time_in_force=%s", tif)
			}
			if req.GoodTillDate != nil {
				return binanceOrderContract{}, fmt.Errorf("post_only cannot be combined with good_till_date")
			}
			if market == domain.MarketSpot {
				return binanceOrderContract{
					OrderType:    "LIMIT_MAKER",
					PriceDecimal: req.PriceDecimal,
					ReduceOnly:   false,
				}, nil
			}
			return binanceOrderContract{
				OrderType:    "LIMIT",
				TimeInForce:  "GTX",
				PriceDecimal: req.PriceDecimal,
				ReduceOnly:   market == domain.MarketPerpetualFutures && req.ReduceOnly,
			}, nil
		}
		if req.GoodTillDate != nil && tif != "GTD" {
			return binanceOrderContract{}, fmt.Errorf("good_till_date requires time_in_force=GTD")
		}
		switch tif {
		case "GTC", "IOC", "FOK":
			return binanceOrderContract{
				OrderType:    "LIMIT",
				TimeInForce:  tif,
				PriceDecimal: req.PriceDecimal,
				ReduceOnly:   market == domain.MarketPerpetualFutures && req.ReduceOnly,
			}, nil
		case "GTD":
			if market == domain.MarketSpot || !supportsGTD {
				return binanceOrderContract{}, fmt.Errorf("binance %s does not support time_in_force=GTD", market.String())
			}
			if req.GoodTillDate == nil {
				return binanceOrderContract{}, fmt.Errorf("gtd limit order requires good_till_date")
			}
			if err := validateBinanceGoodTillDate(req.GoodTillDate, time.Now().UTC()); err != nil {
				return binanceOrderContract{}, err
			}
			return binanceOrderContract{
				OrderType:      "LIMIT",
				TimeInForce:    "GTD",
				PriceDecimal:   req.PriceDecimal,
				GoodTillDateMS: strconv.FormatInt(req.GoodTillDate.UTC().UnixMilli(), 10),
				ReduceOnly:     req.ReduceOnly,
			}, nil
		default:
			return binanceOrderContract{}, fmt.Errorf("unsupported time_in_force: %s", tif)
		}
	default:
		return binanceOrderContract{}, fmt.Errorf("unsupported order_type: %s", orderType)
	}
}

func failedAdapterOrder(req adapter.OrderRequest, message string) adapter.OrderResult {
	return adapter.OrderResult{
		ClientOrderID:             strings.TrimSpace(req.ClientOrderID),
		Symbol:                    strings.ToUpper(strings.TrimSpace(req.Symbol)),
		Side:                      strings.ToUpper(strings.TrimSpace(req.Side)),
		PositionSide:              req.PositionSide,
		OrderType:                 strings.ToUpper(strings.TrimSpace(req.OrderType)),
		TimeInForce:               strings.ToUpper(strings.TrimSpace(req.TimeInForce)),
		Status:                    "FAILED",
		OrigQtyDecimal:            req.QtyDecimal,
		ExecutedQtyDecimal:        "0",
		RemainingQtyDecimal:       req.QtyDecimal,
		AvgPriceDecimal:           "0",
		PriceDecimal:              req.PriceDecimal,
		CumulativeQuoteQtyDecimal: "0",
		ErrorMessage:              message,
	}
}

func validateBinanceGoodTillDate(goodTillDate *time.Time, now time.Time) error {
	if goodTillDate == nil {
		return fmt.Errorf("gtd limit order requires good_till_date")
	}
	if goodTillDate.UTC().Before(now.UTC().Add(binanceGTDMinLead)) {
		return fmt.Errorf("good_till_date must be at least 600s in the future")
	}
	return nil
}

type spotOrderResponse struct {
	OrderID             int64      `json:"orderId"`
	ClientOrderID       string     `json:"clientOrderId"`
	Symbol              string     `json:"symbol"`
	Side                string     `json:"side"`
	Type                string     `json:"type"`
	TimeInForce         string     `json:"timeInForce"`
	Price               string     `json:"price"`
	OrigQty             string     `json:"origQty"`
	ExecutedQty         string     `json:"executedQty"`
	CummulativeQuoteQty string     `json:"cummulativeQuoteQty"`
	Status              string     `json:"status"`
	Time                int64      `json:"time"`
	UpdateTime          int64      `json:"updateTime"`
	Code                int        `json:"code"`
	Msg                 string     `json:"msg"`
	Fills               []spotFill `json:"fills"`
}

type spotFill struct {
	Price           string          `json:"price"`
	Qty             string          `json:"qty"`
	Commission      string          `json:"commission"`
	CommissionAsset string          `json:"commissionAsset"`
	TradeID         json.RawMessage `json:"tradeId"`
}

func (e orderExecutor) placeSpotOrder(ctx context.Context, req adapter.OrderRequest, contract binanceOrderContract) (adapter.OrderResult, error) {
	side, err := normalizeOrderSide(req.Side)
	if err != nil {
		return failedAdapterOrder(req, err.Error()), nil
	}
	params := url.Values{}
	params.Set("symbol", strings.ToUpper(strings.TrimSpace(req.Symbol)))
	params.Set("side", side)
	params.Set("type", contract.OrderType)
	params.Set("quantity", req.QtyDecimal)
	if contract.TimeInForce != "" {
		params.Set("timeInForce", contract.TimeInForce)
	}
	if contract.PriceDecimal != nil {
		params.Set("price", *contract.PriceDecimal)
	}
	if clientOrderID := strings.TrimSpace(req.ClientOrderID); clientOrderID != "" {
		params.Set("newClientOrderId", clientOrderID)
	}
	params.Set("newOrderRespType", "FULL")
	params.Set("timestamp", strconv.FormatInt(time.Now().UnixMilli(), 10))

	body, statusCode, err := e.signedRequest(ctx, http.MethodPost, "/api/v3/order", params, req.Credential)
	if err != nil {
		return adapter.OrderResult{}, err
	}
	if statusCode != http.StatusOK {
		return failedAdapterOrder(req, binanceStatusError(http.MethodPost, "/api/v3/order", statusCode, body, req.Credential).Error()), nil
	}

	var raw spotOrderResponse
	if err := json.Unmarshal(body, &raw); err != nil {
		return adapter.OrderResult{}, fmt.Errorf("decode binance spot order response: %w", err)
	}
	if raw.Code != 0 {
		return failedAdapterOrder(req, binanceStatusError(http.MethodPost, "/api/v3/order", http.StatusOK, body, req.Credential).Error()), nil
	}
	return spotOrderResultFromResponse(req, raw), nil
}

func (e orderExecutor) signedRequest(ctx context.Context, method, path string, params url.Values, credential adapter.ParsedCredential) ([]byte, int, error) {
	apiKey := credential.Metadata["api_key"]
	apiSecret := credential.Metadata["api_secret"]
	if strings.TrimSpace(apiKey) == "" || strings.TrimSpace(apiSecret) == "" {
		return nil, 0, fmt.Errorf("%w: missing api_key or api_secret", ErrInvalidCredential)
	}
	query := params.Encode()
	params.Set("signature", signQuery(query, apiSecret))

	endpoint := strings.TrimRight(e.baseURL, "/") + path
	var body io.Reader
	if method == http.MethodGet {
		endpoint += "?" + params.Encode()
	} else {
		body = strings.NewReader(params.Encode())
	}
	httpReq, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return nil, 0, binanceTransportError(method, path, credential, err)
	}
	httpReq.Header.Set("X-MBX-APIKEY", apiKey)
	httpReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	client := e.httpClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := client.Do(httpReq)
	if err != nil {
		return nil, 0, binanceTransportError(method, path, credential, err)
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, 0, binanceTransportError(method, path, credential, err)
	}
	return payload, resp.StatusCode, nil
}

func spotOrderResultFromResponse(req adapter.OrderRequest, raw spotOrderResponse) adapter.OrderResult {
	origQtyDecimal, _, origQtyRat, origQtyErr := parseExactBinanceDecimal(
		raw.OrigQty,
		"spot orig_qty",
		true,
	)
	executedQtyDecimal, _, executedQtyRat, executedQtyErr := parseExactBinanceDecimal(
		raw.ExecutedQty,
		"spot executed_qty",
		false,
	)
	remainingQtyDecimal := ""
	remainingQtyErr := origQtyErr
	if remainingQtyErr == nil {
		remainingQtyErr = executedQtyErr
	}
	if remainingQtyErr == nil {
		remainingQtyDecimal, _, remainingQtyErr = exactDecimalSubtract(origQtyRat, executedQtyRat, "spot remaining_qty")
	}

	priceDecimal, _, priceRat, priceErr := parseExactBinanceDecimal(raw.Price, "spot price", false)
	var priceDecimalPointer *string
	if priceErr == nil && priceRat.Sign() > 0 {
		priceDecimalPointer = stringPointer(priceDecimal)
	}

	quoteQtyDecimal, _, quoteQtyRat, quoteQtyErr := parseExactBinanceDecimal(
		raw.CummulativeQuoteQty,
		"spot cumulative_quote_qty",
		false,
	)
	exchangeOrderID := ""
	if raw.OrderID != 0 {
		exchangeOrderID = strconv.FormatInt(raw.OrderID, 10)
	}
	fills, fillQtyRat, fillQuoteRat, fillPending, fillErrMessage := spotFillResult(raw, exchangeOrderID, executedQtyRat, executedQtyErr)
	avgPriceDecimal, avgPriceErr := spotAveragePriceExact(quoteQtyRat, executedQtyRat, fillQuoteRat, fillQtyRat)
	if validationErr := firstError(origQtyErr, executedQtyErr, remainingQtyErr, priceErr, quoteQtyErr, avgPriceErr); validationErr != nil {
		fills = nil
		fillPending = true
		fillErrMessage = validationErr.Error()
	}
	if !fillPending && executedQtyRat != nil && executedQtyRat.Sign() > 0 && quoteQtyRat != nil && quoteQtyRat.Sign() > 0 && fillQuoteRat != nil && fillQuoteRat.Cmp(quoteQtyRat) != 0 {
		fills = nil
		fillPending = true
		fillErrMessage = fmt.Sprintf("inconsistent spot fill quote: cumulative_quote_qty=%s fill_quote_qty=%s", quoteQtyDecimal, exactDecimalText(fillQuoteRat))
	}
	return adapter.OrderResult{
		ExchangeOrderID:           exchangeOrderID,
		ClientOrderID:             firstNonEmpty(raw.ClientOrderID, req.ClientOrderID),
		Symbol:                    firstNonEmpty(raw.Symbol, req.Symbol),
		Side:                      firstNonEmpty(raw.Side, req.Side),
		OrderType:                 strings.ToUpper(firstNonEmpty(raw.Type, req.OrderType)),
		TimeInForce:               strings.ToUpper(firstNonEmpty(raw.TimeInForce, req.TimeInForce)),
		Status:                    strings.ToUpper(firstNonEmpty(raw.Status, "NEW")),
		OrigQtyDecimal:            origQtyDecimal,
		ExecutedQtyDecimal:        executedQtyDecimal,
		RemainingQtyDecimal:       remainingQtyDecimal,
		AvgPriceDecimal:           avgPriceDecimal,
		PriceDecimal:              priceDecimalPointer,
		CumulativeQuoteQtyDecimal: quoteQtyDecimal,
		Fills:                     fills,
		ErrorMessage:              fillErrMessage,
		FillPending:               fillPending,
	}
}

func spotAveragePriceExact(cumulativeQuote, executedQty, fillQuote, fillQty *big.Rat) (string, error) {
	if executedQty == nil {
		return "", fmt.Errorf("invalid spot executed quantity")
	}
	if executedQty.Sign() == 0 {
		return "0", nil
	}
	if cumulativeQuote != nil {
		exact, _, err := exactDecimalQuotient(cumulativeQuote, executedQty, "spot avg_price")
		return exact, err
	}
	if fillQuote != nil && fillQty != nil && fillQty.Sign() > 0 {
		exact, _, err := exactDecimalQuotient(fillQuote, fillQty, "spot avg_price")
		return exact, err
	}
	return "", fmt.Errorf("spot avg_price requires exact cumulative quote or fills")
}

func spotFillResult(raw spotOrderResponse, exchangeOrderID string, executedQty *big.Rat, executedQtyErr error) ([]adapter.FillDelta, *big.Rat, *big.Rat, bool, string) {
	if executedQtyErr != nil {
		return nil, nil, nil, true, executedQtyErr.Error()
	}
	if executedQty == nil || executedQty.Sign() <= 0 {
		return nil, new(big.Rat), new(big.Rat), false, ""
	}
	if len(raw.Fills) == 0 {
		return nil, nil, nil, true, "missing spot fills for executed order"
	}
	fills, fillQty, fillQuote, err := spotFills(raw, exchangeOrderID)
	if err != nil {
		return nil, nil, nil, true, err.Error()
	}
	switch fillQty.Cmp(executedQty) {
	case -1:
		return nil, fillQty, fillQuote, true, fmt.Sprintf("incomplete spot fills: executed_qty=%s fill_qty=%s", exactDecimalText(executedQty), exactDecimalText(fillQty))
	case 1:
		return nil, fillQty, fillQuote, true, fmt.Sprintf("excessive spot fills: executed_qty=%s fill_qty=%s", exactDecimalText(executedQty), exactDecimalText(fillQty))
	}
	return fills, fillQty, fillQuote, false, ""
}

func spotFills(raw spotOrderResponse, exchangeOrderID string) ([]adapter.FillDelta, *big.Rat, *big.Rat, error) {
	out := make([]adapter.FillDelta, 0, len(raw.Fills))
	totalQty := new(big.Rat)
	totalQuote := new(big.Rat)
	now := time.Now().UTC()
	for _, fill := range raw.Fills {
		tradeID, err := parseSpotTradeID(fill.TradeID)
		if err != nil {
			return nil, nil, nil, err
		}
		qtyDecimal, _, qtyRat, err := parseExactBinanceDecimal(fill.Qty, "spot fill qty", true)
		if err != nil {
			return nil, nil, nil, err
		}
		priceDecimal, _, priceRat, err := parseExactBinanceDecimal(fill.Price, "spot fill price", true)
		if err != nil {
			return nil, nil, nil, err
		}
		feeDecimal, _, _, err := parseExactBinanceDecimal(fill.Commission, "spot fill commission", false)
		if err != nil {
			return nil, nil, nil, err
		}
		quoteQtyRat := new(big.Rat).Mul(qtyRat, priceRat)
		quoteQtyDecimal, _, err := exactDecimalFromRat(quoteQtyRat, "spot fill quote_qty")
		if err != nil {
			return nil, nil, nil, err
		}
		_, _, totalQty, err = exactDecimalAdd(totalQty, qtyRat, "spot fill total_qty")
		if err != nil {
			return nil, nil, nil, err
		}
		_, _, totalQuote, err = exactDecimalAdd(totalQuote, quoteQtyRat, "spot fill total_quote_qty")
		if err != nil {
			return nil, nil, nil, err
		}
		out = append(out, adapter.FillDelta{
			ExchangeTradeID:  strconv.FormatInt(tradeID, 10),
			ExchangeOrderID:  exchangeOrderID,
			Symbol:           raw.Symbol,
			QtyDecimal:       qtyDecimal,
			FillPriceDecimal: priceDecimal,
			FeeDecimal:       feeDecimal,
			QuoteQtyDecimal:  quoteQtyDecimal,
			FeeAsset:         strings.ToUpper(strings.TrimSpace(fill.CommissionAsset)),
			TradeTime:        now,
		})
	}
	return out, totalQty, totalQuote, nil
}

func parseSpotTradeID(raw json.RawMessage) (int64, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return 0, fmt.Errorf("invalid spot fill trade_id")
	}
	var numeric int64
	if err := json.Unmarshal(raw, &numeric); err == nil {
		if numeric >= 0 {
			return numeric, nil
		}
		return 0, fmt.Errorf("invalid spot fill trade_id")
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		parsed, parseErr := strconv.ParseInt(strings.TrimSpace(text), 10, 64)
		if parseErr == nil && parsed >= 0 {
			return parsed, nil
		}
	}
	return 0, fmt.Errorf("invalid spot fill trade_id")
}

func (e orderExecutor) supportsGTD(market domain.Market) bool {
	return market == domain.MarketPerpetualFutures && e.route.Environment != domain.EnvironmentBacktest
}

func firstMarket(values ...domain.Market) domain.Market {
	for _, value := range values {
		if value != 0 {
			return value
		}
	}
	return domain.MarketPerpetualFutures
}

func normalizeOrderSide(side string) (string, error) {
	normalized := strings.ToUpper(strings.TrimSpace(side))
	switch normalized {
	case "BUY", "SELL":
		return normalized, nil
	default:
		return "", fmt.Errorf("unsupported order side: %q", side)
	}
}

func toLegacyOrderRequest(req adapter.OrderRequest) orderexecutor.OrderRequest {
	return orderexecutor.OrderRequest{
		PortfolioID:      req.PortfolioID,
		Exchange:         int32(req.Exchange),
		Market:           int32(req.Market),
		Symbol:           req.Symbol,
		Side:             req.Side,
		PositionSide:     positionSideCode(req.PositionSide),
		OrderType:        req.OrderType,
		TimeInForce:      req.TimeInForce,
		PostOnly:         req.PostOnly,
		GoodTillDate:     req.GoodTillDate,
		ReduceOnly:       req.ReduceOnly,
		QtyDecimal:       req.QtyDecimal,
		PriceDecimal:     req.PriceDecimal,
		MarkPriceDecimal: req.MarkPriceDecimal,
		ClientOrderID:    req.ClientOrderID,
	}
}

func toPortfolioMeta(req adapter.OrderRequest) portfoliometa.Meta {
	return portfoliometa.Meta{
		PortfolioID:    req.PortfolioID,
		VenueID:        req.VenueID,
		UserID:         req.UserID,
		Environment:    int32(req.Environment),
		Exchange:       int32(req.Exchange),
		Market:         int32(req.Market),
		MarginMode:     marginModeText(req.MarginMode),
		PositionMode:   positionModeText(req.PositionMode),
		APIKey:         req.Credential.Metadata["api_key"],
		APISecret:      req.Credential.Metadata["api_secret"],
		CredentialJSON: string(req.Credential.Raw),
	}
}

func fromLegacyOrderResult(result orderexecutor.OrderResult) adapter.OrderResult {
	fills := make([]adapter.FillDelta, 0, len(result.Fills))
	for _, fill := range result.Fills {
		fills = append(fills, adapter.FillDelta{
			ExchangeTradeID:  fill.ExchangeTradeID,
			ExchangeOrderID:  result.ExchangeOrderID,
			Symbol:           result.Symbol,
			QtyDecimal:       fill.QtyDecimal,
			FillPriceDecimal: fill.FillPriceDecimal,
			FeeDecimal:       fill.FeeDecimal,
			QuoteQtyDecimal:  fill.QuoteQtyDecimal,
			FeeAsset:         fill.FeeAsset,
			FeeMissing:       fill.FeeMissing,
		})
	}
	return adapter.OrderResult{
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
		PriceDecimal:              result.PriceDecimal,
		CumulativeQuoteQtyDecimal: result.CumulativeQuoteQtyDecimal,
		Fills:                     fills,
		ErrorMessage:              result.ErrorMessage,
		FillPending:               result.FillPending,
	}
}

func positionSideCode(positionSide string) int32 {
	switch strings.ToUpper(strings.TrimSpace(positionSide)) {
	case "LONG":
		return 1
	case "SHORT":
		return 2
	default:
		return 0
	}
}

func marginModeText(mode domain.MarginMode) string {
	switch mode {
	case domain.MarginModeCross:
		return "cross"
	case domain.MarginModeIsolated:
		return "isolated"
	default:
		return ""
	}
}

func positionModeText(mode domain.PositionMode) string {
	switch mode {
	case domain.PositionModeOneWay:
		return "one_way"
	case domain.PositionModeHedge:
		return "hedge"
	default:
		return "one_way"
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}

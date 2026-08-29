package mockserver

import (
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
)

func (s *Server) registerFuturesRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/fapi/v1/order", s.handleFuturesOrder)
	mux.HandleFunc("/fapi/v1/userTrades", s.handleFuturesUserTrades)
	mux.HandleFunc("/fapi/v1/income", s.handleFuturesIncome)
	mux.HandleFunc("/fapi/v1/listenKey", s.handleFuturesListenKey)
	mux.HandleFunc("/fapi/v1/exchangeInfo", s.handleFuturesExchangeInfo)
	mux.HandleFunc("/fapi/v1/multiAssetsMargin", s.handleFuturesMultiAssetsMargin)
	mux.HandleFunc("/fapi/v1/leverageBracket", s.handleFuturesLeverageBracket)
	mux.HandleFunc("/fapi/v1/assetIndex", s.handleFuturesAssetIndex)
	mux.HandleFunc("/fapi/v1/symbolConfig", s.handleFuturesSymbolConfig)
	mux.HandleFunc("/fapi/v1/positionSide/dual", s.handleFuturesPositionSideMode)
	mux.HandleFunc("/fapi/v1/leverage", s.handleFuturesLeverage)
	mux.HandleFunc("/fapi/v3/portfolio", s.handleFuturesPortfolioV3)
	mux.HandleFunc("/fapi/v3/balance", s.handleFuturesBalanceV3)
	mux.HandleFunc("/fapi/v3/positionRisk", s.handleFuturesPositionRiskV3)
}

func (s *Server) handleFuturesOrder(w http.ResponseWriter, r *http.Request) {
	params, err := s.requestParams(r)
	if err != nil {
		writeBinanceError(w, http.StatusBadRequest, -1100, "Illegal characters found in parameter.")
		return
	}
	s.recordRequest(r, params)
	if !s.requireSigned(w, r, params) {
		return
	}
	switch r.Method {
	case http.MethodPost:
		if err := validateOrderContract(domain.MarketPerpetualFutures, params); err != nil {
			writeBinanceError(w, http.StatusBadRequest, -1116, err.Error())
			return
		}
		if s.handleOrderScenePreflight(w, r) {
			return
		}
		scenario := s.nextScenario()
		if scenario.Market == 0 {
			scenario.Market = domain.MarketPerpetualFutures
		}
		order := s.allocateOrder(domain.MarketPerpetualFutures, params, scenario)
		writeJSON(w, http.StatusOK, futuresNewOrderResponse(order))
	case http.MethodGet:
		order, ok := s.findOrder(params)
		if !ok {
			writeBinanceError(w, http.StatusBadRequest, -2013, "Order does not exist.")
			return
		}
		writeJSON(w, http.StatusOK, futuresOrderResponse(order))
	case http.MethodDelete:
		order, ok := s.cancelOrder(params)
		if !ok {
			writeBinanceError(w, http.StatusBadRequest, -2013, "Order does not exist.")
			return
		}
		writeJSON(w, http.StatusOK, futuresOrderResponse(order))
	default:
		unsupportedMethod(w, r.Method)
	}
}

func (s *Server) handleFuturesUserTrades(w http.ResponseWriter, r *http.Request) {
	params, err := s.requestParams(r)
	if err != nil {
		writeBinanceError(w, http.StatusBadRequest, -1100, "Illegal characters found in parameter.")
		return
	}
	s.recordRequest(r, params)
	if !s.requireSigned(w, r, params) {
		return
	}
	if r.Method != http.MethodGet {
		unsupportedMethod(w, r.Method)
		return
	}
	order, ok := s.findOrder(params)
	if !ok {
		writeJSON(w, http.StatusOK, []any{})
		return
	}
	trades := make([]map[string]any, 0, len(order.Fills))
	for _, fill := range order.Fills {
		tradeTime := fill.Time
		if tradeTime.IsZero() {
			tradeTime = order.UpdatedAt
		}
		trades = append(trades, map[string]any{
			"id":              formatTradeID(fill.TradeID),
			"orderId":         formatOrderID(order.OrderID),
			"symbol":          order.Symbol,
			"price":           formatFloat(fill.Price),
			"qty":             formatFloat(fill.Qty),
			"quoteQty":        firstNonEmpty(fill.QuoteQtyDecimal, formatFloat(fill.Qty*fill.Price)),
			"commission":      firstNonEmpty(fill.FeeDecimal, formatFloat(fill.Fee)),
			"commissionAsset": firstNonEmpty(fill.FeeAsset, "USDT"),
			"time":            nowMillis(tradeTime),
		})
	}
	writeJSON(w, http.StatusOK, trades)
}

func (s *Server) handleFuturesListenKey(w http.ResponseWriter, r *http.Request) {
	if !s.requireAPIKey(w, r) {
		return
	}
	switch r.Method {
	case http.MethodPost:
		writeJSON(w, http.StatusOK, map[string]string{"listenKey": s.createListenKey()})
	case http.MethodPut:
		w.WriteHeader(http.StatusOK)
	case http.MethodDelete:
		w.WriteHeader(http.StatusOK)
	default:
		unsupportedMethod(w, r.Method)
	}
}

func (s *Server) handleFuturesExchangeInfo(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		unsupportedMethod(w, r.Method)
		return
	}
	s.recordRequest(r, r.URL.Query())
	writeJSON(w, http.StatusOK, map[string]any{
		"symbols": []map[string]any{
			mockExchangeInfoSymbol("ETHUSDT"),
			mockExchangeInfoSymbol("BTCUSDT"),
			mockExchangeInfoSymbol("ZECUSDT"),
		},
	})
}

func (s *Server) handleFuturesPortfolioV3(w http.ResponseWriter, r *http.Request) {
	params, err := s.requestParams(r)
	if err != nil {
		writeBinanceError(w, http.StatusBadRequest, -1100, "Illegal characters found in parameter.")
		return
	}
	s.recordRequest(r, params)
	if !s.requireSigned(w, r, params) {
		return
	}
	if r.Method != http.MethodGet {
		unsupportedMethod(w, r.Method)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"totalWalletBalance":          "5000",
		"totalUnrealizedProfit":       "0",
		"totalMarginBalance":          "5000",
		"totalPositionInitialMargin":  "0",
		"totalOpenOrderInitialMargin": "0",
		"totalMaintMargin":            "0",
		"totalCrossWalletBalance":     "5000",
		"totalCrossUnPnl":             "0",
		"availableBalance":            "5000",
		"assets": []map[string]any{
			{
				"asset":            "USDT",
				"walletBalance":    "5000",
				"unrealizedProfit": "0",
				"marginBalance":    "5000",
			},
		},
		"positions": []map[string]any{},
	})
}

func (s *Server) handleFuturesBalanceV3(w http.ResponseWriter, r *http.Request) {
	params, err := s.requestParams(r)
	if err != nil {
		writeBinanceError(w, http.StatusBadRequest, -1100, "Illegal characters found in parameter.")
		return
	}
	s.recordRequest(r, params)
	if !s.requireSigned(w, r, params) {
		return
	}
	if r.Method != http.MethodGet {
		unsupportedMethod(w, r.Method)
		return
	}
	writeJSON(w, http.StatusOK, []map[string]any{
		{
			"asset":              "USDT",
			"balance":            "5000",
			"crossWalletBalance": "5000",
			"crossUnPnl":         "0",
			"availableBalance":   "5000",
			"marginAvailable":    true,
		},
	})
}

func (s *Server) handleFuturesPositionRiskV3(w http.ResponseWriter, r *http.Request) {
	params, err := s.requestParams(r)
	if err != nil {
		writeBinanceError(w, http.StatusBadRequest, -1100, "Illegal characters found in parameter.")
		return
	}
	s.recordRequest(r, params)
	if !s.requireSigned(w, r, params) {
		return
	}
	if r.Method != http.MethodGet {
		unsupportedMethod(w, r.Method)
		return
	}
	symbols := []string{"ETHUSDT", "BTCUSDT", "ZECUSDT"}
	if symbol := strings.ToUpper(strings.TrimSpace(params.Get("symbol"))); symbol != "" {
		symbols = []string{symbol}
	}
	out := make([]map[string]any, 0, len(symbols))
	for _, symbol := range symbols {
		out = append(out, map[string]any{
			"symbol":                 symbol,
			"positionSide":           "BOTH",
			"positionAmt":            "0",
			"entryPrice":             "0",
			"breakEvenPrice":         "0",
			"markPrice":              "1600",
			"unRealizedProfit":       "0",
			"liquidationPrice":       "0",
			"marginType":             "cross",
			"isolatedMargin":         "0",
			"isolatedWallet":         "0",
			"notional":               "0",
			"initialMargin":          "0",
			"positionInitialMargin":  "0",
			"openOrderInitialMargin": "0",
			"maintMargin":            "0",
		})
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleFuturesMultiAssetsMargin(w http.ResponseWriter, r *http.Request) {
	params, err := s.requestParams(r)
	if err != nil {
		writeBinanceError(w, http.StatusBadRequest, -1100, "Illegal characters found in parameter.")
		return
	}
	s.recordRequest(r, params)
	if !s.requireSigned(w, r, params) {
		return
	}
	if r.Method != http.MethodGet {
		unsupportedMethod(w, r.Method)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"multiAssetsMargin": false})
}

func (s *Server) handleFuturesLeverageBracket(w http.ResponseWriter, r *http.Request) {
	params, err := s.requestParams(r)
	if err != nil {
		writeBinanceError(w, http.StatusBadRequest, -1100, "Illegal characters found in parameter.")
		return
	}
	s.recordRequest(r, params)
	if !s.requireSigned(w, r, params) {
		return
	}
	if r.Method != http.MethodGet {
		unsupportedMethod(w, r.Method)
		return
	}
	symbols := []string{"ETHUSDT", "BTCUSDT", "ZECUSDT"}
	if symbol := strings.ToUpper(strings.TrimSpace(params.Get("symbol"))); symbol != "" {
		symbols = []string{symbol}
	}
	out := make([]map[string]any, 0, len(symbols))
	for _, symbol := range symbols {
		out = append(out, map[string]any{
			"symbol": symbol,
			"brackets": []map[string]any{
				{
					"bracket":          1,
					"initialLeverage":  s.futuresLeverageForSymbol(symbol),
					"notionalCap":      1000000,
					"notionalFloor":    0,
					"maintMarginRatio": 0.005,
					"cum":              0,
				},
			},
		})
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleFuturesAssetIndex(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		unsupportedMethod(w, r.Method)
		return
	}
	writeJSON(w, http.StatusOK, []map[string]any{
		{"symbol": "USDTUSD", "index": "1"},
	})
}

func (s *Server) handleFuturesSymbolConfig(w http.ResponseWriter, r *http.Request) {
	params, err := s.requestParams(r)
	if err != nil {
		writeBinanceError(w, http.StatusBadRequest, -1100, "Illegal characters found in parameter.")
		return
	}
	s.recordRequest(r, params)
	if !s.requireSigned(w, r, params) {
		return
	}
	if r.Method != http.MethodGet {
		unsupportedMethod(w, r.Method)
		return
	}
	symbols := []string{"ETHUSDT", "BTCUSDT", "ZECUSDT"}
	if symbol := strings.ToUpper(strings.TrimSpace(params.Get("symbol"))); symbol != "" {
		symbols = []string{symbol}
	}
	out := make([]map[string]any, 0, len(symbols))
	for _, symbol := range symbols {
		out = append(out, map[string]any{
			"symbol":     symbol,
			"leverage":   s.futuresLeverageForSymbol(symbol),
			"marginType": s.futuresMarginModeForSymbol(symbol),
		})
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleFuturesPositionSideMode(w http.ResponseWriter, r *http.Request) {
	params, err := s.requestParams(r)
	if err != nil {
		writeBinanceError(w, http.StatusBadRequest, -1100, "Illegal characters found in parameter.")
		return
	}
	s.recordRequest(r, params)
	if !s.requireSigned(w, r, params) {
		return
	}
	if r.Method != http.MethodGet {
		unsupportedMethod(w, r.Method)
		return
	}
	s.mu.Lock()
	hedge := s.futuresHedgeMode
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"dualSidePosition": hedge})
}

func (s *Server) handleFuturesLeverage(w http.ResponseWriter, r *http.Request) {
	params, err := s.requestParams(r)
	if err != nil {
		writeBinanceError(w, http.StatusBadRequest, -1100, "Illegal characters found in parameter.")
		return
	}
	s.recordRequest(r, params)
	if !s.requireSigned(w, r, params) {
		return
	}
	if r.Method != http.MethodPost {
		unsupportedMethod(w, r.Method)
		return
	}
	symbol := strings.ToUpper(strings.TrimSpace(params.Get("symbol")))
	if symbol == "" {
		writeBinanceError(w, http.StatusBadRequest, -1102, "Mandatory parameter 'symbol' was not sent, was empty/null, or malformed.")
		return
	}
	leverage, err := strconv.Atoi(strings.TrimSpace(params.Get("leverage")))
	if err != nil || leverage <= 0 {
		writeBinanceError(w, http.StatusBadRequest, -1102, "Mandatory parameter 'leverage' was not sent, was empty/null, or malformed.")
		return
	}
	s.setFuturesLeverage(symbol, leverage)
	writeJSON(w, http.StatusOK, map[string]any{
		"symbol":           symbol,
		"leverage":         leverage,
		"maxNotionalValue": "1000000",
	})
}

func (s *Server) futuresLeverageForSymbol(symbol string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	leverage := s.futuresLeverage[strings.ToUpper(strings.TrimSpace(symbol))]
	if leverage <= 0 {
		return 1
	}
	return leverage
}

func (s *Server) futuresMarginModeForSymbol(symbol string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	mode := s.futuresMarginMode[strings.ToUpper(strings.TrimSpace(symbol))]
	if mode == "" {
		return "cross"
	}
	return mode
}

func (s *Server) setFuturesLeverage(symbol string, leverage int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.futuresLeverage[strings.ToUpper(strings.TrimSpace(symbol))] = leverage
}

func (s *Server) cancelOrder(params url.Values) (*mockOrder, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	orderID := params.Get("orderId")
	if orderID == "" {
		orderID = s.ordersByCID[params.Get("origClientOrderId")]
	}
	order, ok := s.orders[orderID]
	if !ok {
		return nil, false
	}
	order.Status = "CANCELED"
	order.UpdatedAt = time.Now().UTC()
	return cloneOrder(order), true
}

func futuresOrderResponse(order *mockOrder) map[string]any {
	status := firstNonEmpty(order.Status, "NEW")
	return map[string]any{
		"orderId":       formatOrderID(order.OrderID),
		"clientOrderId": order.ClientOrderID,
		"symbol":        order.Symbol,
		"side":          order.Side,
		"positionSide":  order.PositionSide,
		"type":          order.OrderType,
		"timeInForce":   order.TimeInForce,
		"origQty":       firstNonEmpty(order.OrigQtyDecimal, formatFloat(order.OrigQty)),
		"price":         firstNonEmpty(order.PriceDecimal, formatFloat(order.Price)),
		"avgPrice":      firstNonEmpty(order.AveragePriceDecimal, formatFloat(order.AvgPrice)),
		"executedQty":   formatFloat(order.ExecutedQty),
		"cumQuote":      firstNonEmpty(order.CumulativeQuoteQtyDecimal, formatFloat(order.ExecutedQty*order.AvgPrice)),
		"status":        status,
		"time":          order.CreatedAt.UnixMilli(),
		"updateTime":    order.UpdatedAt.UnixMilli(),
	}
}

func futuresNewOrderResponse(order *mockOrder) map[string]any {
	response := futuresOrderResponse(order)
	delete(response, "cumQuote")
	return response
}

func (s *Server) createListenKey() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	listenKey := "listen-" + strconv.FormatInt(s.nextListenSeq, 10)
	s.nextListenSeq++
	if s.listenKeys[listenKey] == nil {
		s.listenKeys[listenKey] = make(map[*wsClient]struct{})
	}
	return listenKey
}

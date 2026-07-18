package mockserver

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
)

func (s *Server) registerSpotRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/api/v3/exchangeInfo", s.handleSpotExchangeInfo)
	mux.HandleFunc("/api/v3/order", s.handleSpotOrder)
	mux.HandleFunc("/api/v3/myTrades", s.handleSpotMyTrades)
	mux.HandleFunc("/api/v3/userDataStream", s.handleSpotUserDataStream)
	mux.HandleFunc("/api/v3/account", s.handleSpotAccount)
	mux.HandleFunc("/api/v3/ticker/price", s.handleSpotTickerPrice)
	mux.HandleFunc("/api/v3/myFilters", s.handleSpotMyFilters)
	mux.HandleFunc("/api/v3/openOrders", s.handleSpotOpenOrders)
	mux.HandleFunc("/api/v3/referencePrice", s.handleSpotReferencePrice)
	mux.HandleFunc("/api/v3/avgPrice", s.handleSpotAveragePrice)
}

func (s *Server) handleSpotMyFilters(w http.ResponseWriter, r *http.Request) {
	params, err := s.requestParams(r)
	if err != nil {
		writeBinanceError(w, http.StatusBadRequest, -1100, "Illegal characters found in parameter.")
		return
	}
	s.recordRequest(r, params)
	if r.Method != http.MethodGet || !s.requireSigned(w, r, params) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"exchangeFilters": []any{map[string]any{"filterType": "EXCHANGE_MAX_NUM_ORDERS", "maxNumOrders": 1000}},
		"symbolFilters":   []any{map[string]any{"filterType": "MAX_NUM_ORDERS", "maxNumOrders": 200}},
		"assetFilters":    []any{},
	})
}

func (s *Server) handleSpotOpenOrders(w http.ResponseWriter, r *http.Request) {
	params, err := s.requestParams(r)
	if err != nil {
		writeBinanceError(w, http.StatusBadRequest, -1100, "Illegal characters found in parameter.")
		return
	}
	s.recordRequest(r, params)
	if r.Method != http.MethodGet || !s.requireSigned(w, r, params) {
		return
	}
	s.mu.Lock()
	orders := make([]map[string]any, 0)
	for _, order := range s.orders {
		if order.Market != domain.MarketSpot || isTerminalOrderStatus(order.Status) {
			continue
		}
		orders = append(orders, map[string]any{
			"symbol": order.Symbol, "side": order.Side,
			"origQty": formatFloat(order.OrigQty), "executedQty": formatFloat(order.ExecutedQty),
		})
	}
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, orders)
}

func (s *Server) handleSpotReferencePrice(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		unsupportedMethod(w, r.Method)
		return
	}
	params := r.URL.Query()
	s.recordRequest(r, params)
	symbol := strings.ToUpper(strings.TrimSpace(params.Get("symbol")))
	writeJSON(w, http.StatusOK, map[string]any{"symbol": symbol, "referencePrice": mockSpotReferencePrice(symbol)})
}

func (s *Server) handleSpotAveragePrice(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		unsupportedMethod(w, r.Method)
		return
	}
	params := r.URL.Query()
	s.recordRequest(r, params)
	symbol := strings.ToUpper(strings.TrimSpace(params.Get("symbol")))
	writeJSON(w, http.StatusOK, map[string]any{"mins": 5, "price": mockSpotReferencePrice(symbol)})
}

func mockSpotReferencePrice(symbol string) string {
	switch strings.ToUpper(strings.TrimSpace(symbol)) {
	case "BTCUSDT":
		return "50000.00000000"
	case "ETHUSDT":
		return "2500.00000000"
	case "ZECUSDT":
		return "25.00000000"
	default:
		return "1.00000000"
	}
}

func isTerminalOrderStatus(status string) bool {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "FILLED", "CANCELED", "EXPIRED", "REJECTED", "FAILED":
		return true
	default:
		return false
	}
}

func (s *Server) handleSpotExchangeInfo(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		unsupportedMethod(w, r.Method)
		return
	}
	params := r.URL.Query()
	s.recordRequest(r, params)

	wanted := make(map[string]struct{})
	if raw := strings.TrimSpace(params.Get("symbols")); raw != "" {
		var symbols []string
		if err := json.Unmarshal([]byte(raw), &symbols); err != nil || len(symbols) == 0 {
			writeBinanceError(w, http.StatusBadRequest, -1100, "Illegal characters found in parameter 'symbols'.")
			return
		}
		for _, symbol := range symbols {
			symbol = strings.ToUpper(strings.TrimSpace(symbol))
			if symbol == "" {
				writeBinanceError(w, http.StatusBadRequest, -1100, "Illegal characters found in parameter 'symbols'.")
				return
			}
			wanted[symbol] = struct{}{}
		}
	} else if symbol := strings.ToUpper(strings.TrimSpace(params.Get("symbol"))); symbol != "" {
		wanted[symbol] = struct{}{}
	}

	s.mu.Lock()
	fixtures := append([]SpotSymbolFixture(nil), s.config.SpotSymbols...)
	s.mu.Unlock()
	symbols := make([]SpotSymbolFixture, 0, len(fixtures))
	for _, fixture := range fixtures {
		if len(wanted) > 0 {
			if _, ok := wanted[strings.ToUpper(fixture.Symbol)]; !ok {
				continue
			}
		}
		if fixture.Permissions == nil {
			fixture.Permissions = []string{}
		}
		symbols = append(symbols, fixture)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"timezone":        "UTC",
		"serverTime":      time.Now().UnixMilli(),
		"exchangeFilters": []any{},
		"symbolFilters":   []any{},
		"assetFilters":    []any{},
		"symbols":         symbols,
	})
}

func (s *Server) handleSpotOrder(w http.ResponseWriter, r *http.Request) {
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
		if s.handleOrderScenePreflight(w, r) {
			return
		}
		scenario := s.nextScenario()
		if scenario.Market == 0 {
			scenario.Market = domain.MarketSpot
		}
		order := s.allocateOrder(domain.MarketSpot, params, scenario)
		writeJSON(w, http.StatusOK, spotOrderResponse(order))
	case http.MethodGet:
		order, ok := s.findOrder(params)
		if !ok {
			writeBinanceError(w, http.StatusBadRequest, -2013, "Order does not exist.")
			return
		}
		writeJSON(w, http.StatusOK, spotOrderResponse(order))
	case http.MethodDelete:
		order, ok := s.cancelOrder(params)
		if !ok {
			writeBinanceError(w, http.StatusBadRequest, -2013, "Order does not exist.")
			return
		}
		writeJSON(w, http.StatusOK, spotOrderResponse(order))
	default:
		unsupportedMethod(w, r.Method)
	}
}

func (s *Server) handleSpotMyTrades(w http.ResponseWriter, r *http.Request) {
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
	writeJSON(w, http.StatusOK, spotTradeResponses(order))
}

func (s *Server) handleSpotUserDataStream(w http.ResponseWriter, r *http.Request) {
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

func (s *Server) handleSpotAccount(w http.ResponseWriter, r *http.Request) {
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
	fixture := s.config.SpotAccount
	s.mu.Unlock()
	balances := make([]map[string]string, 0, len(fixture.Balances))
	for _, balance := range fixture.Balances {
		balances = append(balances, map[string]string{
			"asset":  balance.Asset,
			"free":   balance.Free,
			"locked": balance.Locked,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"canTrade":    fixture.CanTrade,
		"accountType": fixture.AccountType,
		"permissions": append([]string(nil), fixture.Permissions...),
		"balances":    balances,
	})
}

func (s *Server) handleSpotTickerPrice(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		unsupportedMethod(w, r.Method)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"symbol": "USDTUSDT",
		"price":  "1",
	})
}

func spotOrderResponse(order *mockOrder) map[string]any {
	status := firstNonEmpty(order.Status, "NEW")
	return map[string]any{
		"orderId":             formatOrderID(order.OrderID),
		"clientOrderId":       order.ClientOrderID,
		"symbol":              order.Symbol,
		"side":                order.Side,
		"type":                order.OrderType,
		"timeInForce":         order.TimeInForce,
		"price":               formatFloat(order.Price),
		"origQty":             formatFloat(order.OrigQty),
		"executedQty":         formatFloat(order.ExecutedQty),
		"cummulativeQuoteQty": formatFloat(order.ExecutedQty * order.AvgPrice),
		"status":              status,
		"time":                order.CreatedAt.UnixMilli(),
		"updateTime":          order.UpdatedAt.UnixMilli(),
		"fills":               spotTradeResponses(order),
	}
}

func spotTradeResponses(order *mockOrder) []map[string]any {
	trades := make([]map[string]any, 0, len(order.Fills))
	for _, fill := range order.Fills {
		tradeTime := fill.Time
		if tradeTime.IsZero() {
			tradeTime = order.UpdatedAt
		}
		trades = append(trades, map[string]any{
			"id":              formatTradeID(fill.TradeID),
			"orderId":         formatOrderID(order.OrderID),
			"tradeId":         formatTradeID(fill.TradeID),
			"symbol":          order.Symbol,
			"price":           formatFloat(fill.Price),
			"qty":             formatFloat(fill.Qty),
			"commission":      formatFloat(fill.Fee),
			"commissionAsset": firstNonEmpty(fill.FeeAsset, "USDT"),
			"time":            nowMillis(tradeTime),
		})
	}
	return trades
}

package mockserver

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
)

type Server struct {
	mu                sync.Mutex
	config            Config
	activeScene       SceneMode
	nextOrderID       int64
	nextListenSeq     int64
	scenarios         []BinanceScenario
	orders            map[string]*mockOrder
	ordersByCID       map[string]string
	listenKeys        map[string]map[*wsClient]struct{}
	spotWSAPIClients  map[*spotWSAPIClient]struct{}
	lastRequests      map[string]RequestRecord
	requestCounts     map[string]int
	requestLog        []RequestRecord
	futuresLeverage   map[string]int
	futuresHedgeMode  bool
	futuresMarginMode map[string]string
	incomePages       []BinanceIncomePage
	accountUpdates    []accountUpdateFrame
}

type mockOrder struct {
	OrderID                   string
	ClientOrderID             string
	Market                    domain.Market
	Symbol                    string
	Side                      string
	PositionSide              string
	OrderType                 string
	TimeInForce               string
	OrigQty                   float64
	Price                     float64
	OrigQtyDecimal            string
	PriceDecimal              string
	AveragePriceDecimal       string
	CumulativeQuoteQtyDecimal string
	Status                    string
	ExecutedQty               float64
	AvgPrice                  float64
	Fills                     []BinanceFill
	ReduceOnly                bool
	CreatedAt                 time.Time
	UpdatedAt                 time.Time
}

type RequestRecord struct {
	Method string
	Path   string
	Params url.Values
}

func New() *Server {
	return NewWithConfig(Config{})
}

func NewWithConfig(cfg Config) *Server {
	return &Server{
		config:            normalizeConfig(cfg),
		activeScene:       SceneNormalFill,
		nextOrderID:       1001,
		nextListenSeq:     1,
		orders:            make(map[string]*mockOrder),
		ordersByCID:       make(map[string]string),
		listenKeys:        make(map[string]map[*wsClient]struct{}),
		spotWSAPIClients:  make(map[*spotWSAPIClient]struct{}),
		lastRequests:      make(map[string]RequestRecord),
		requestCounts:     make(map[string]int),
		futuresLeverage:   make(map[string]int),
		futuresMarginMode: make(map[string]string),
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	s.registerFuturesRoutes(mux)
	s.registerSpotRoutes(mux)
	s.registerWSRoutes(mux)
	mux.HandleFunc("/mock/reset", s.handleReset)
	mux.HandleFunc("/mock/scene", s.handleScene)
	mux.HandleFunc("/mock/scenarios", s.handleScenarios)
	mux.HandleFunc("/mock/orders/", s.handleMockOrder)
	return mux
}

func (s *Server) StartHTTP(t testing.TB) *httptest.Server {
	t.Helper()
	return httptest.NewServer(s.Handler())
}

func (s *Server) Reset(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.activeScene = SceneNormalFill
	s.nextOrderID = 1001
	s.nextListenSeq = 1
	s.scenarios = nil
	s.orders = make(map[string]*mockOrder)
	s.ordersByCID = make(map[string]string)
	s.listenKeys = make(map[string]map[*wsClient]struct{})
	s.spotWSAPIClients = make(map[*spotWSAPIClient]struct{})
	s.lastRequests = make(map[string]RequestRecord)
	s.requestCounts = make(map[string]int)
	s.requestLog = nil
	s.futuresLeverage = make(map[string]int)
	s.futuresHedgeMode = false
	s.futuresMarginMode = make(map[string]string)
	s.incomePages = nil
	s.accountUpdates = nil
	return nil
}

// SetFuturesPositionMode configures the account-wide Futures position mode
// served by the signed read-only endpoint.
func (s *Server) SetFuturesPositionMode(mode string) error {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "one_way":
		s.mu.Lock()
		s.futuresHedgeMode = false
		s.mu.Unlock()
		return nil
	case "hedge":
		s.mu.Lock()
		s.futuresHedgeMode = true
		s.mu.Unlock()
		return nil
	default:
		return fmt.Errorf("unsupported Futures position mode %q", mode)
	}
}

// SetFuturesSymbolMarginMode configures the mode for one symbol independently
// from all other deterministic Mock Binance symbols.
func (s *Server) SetFuturesSymbolMarginMode(symbol, mode string) error {
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	if symbol == "" {
		return fmt.Errorf("Futures margin mode requires symbol")
	}
	mode = strings.ToLower(strings.TrimSpace(mode))
	if mode != "cross" && mode != "isolated" {
		return fmt.Errorf("unsupported Futures margin mode %q", mode)
	}
	s.mu.Lock()
	s.futuresMarginMode[symbol] = mode
	s.mu.Unlock()
	return nil
}

func (s *Server) OrderCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.orders)
}

func (s *Server) SubscriberCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for _, clients := range s.listenKeys {
		total += len(clients)
	}
	total += len(s.spotWSAPIClients)
	return total
}

// ApplyOrderEventStep advances one existing mock order after its initial REST
// placement. Acceptance tests use this to model an exchange whose user-data
// websocket reports a partial fill before REST recovery observes the complete
// trade history for that same order.
func (s *Server) ApplyOrderEventStep(exchangeOrderID string, step BinanceOrderEventStep) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	order, ok := s.orders[strings.TrimSpace(exchangeOrderID)]
	if !ok {
		return fmt.Errorf("mock order %q does not exist", exchangeOrderID)
	}
	s.applyStepLocked(order, step)
	return nil
}

func (s *Server) EnqueueScenario(scenario BinanceScenario) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.scenarios = append(s.scenarios, scenario)
}

func (s *Server) EnqueueIncomePage(page BinanceIncomePage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	page.Rows = append([]BinanceIncome(nil), page.Rows...)
	page.RawRows = cloneRawRows(page.RawRows)
	s.incomePages = append(s.incomePages, page)
}

func (s *Server) nextIncomePage() BinanceIncomePage {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.incomePages) == 0 {
		return BinanceIncomePage{}
	}
	page := s.incomePages[0]
	s.incomePages = s.incomePages[1:]
	return page
}

func cloneRawRows(rows [][]byte) [][]byte {
	out := make([][]byte, len(rows))
	for index, row := range rows {
		out[index] = append([]byte(nil), row...)
	}
	return out
}

func (s *Server) LastRequest(path string) (RequestRecord, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.lastRequests[path]
	return record.clone(), ok
}

func (s *Server) Count(method, path string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requestCounts[method+" "+path]
}

// RequestLog returns a chronological copy of the signed REST requests received
// by the Mock.  Startup-gate integration tests use this to prove that all mode
// reads happen before any leverage mutation is attempted.
func (s *Server) RequestLog() []RequestRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	log := make([]RequestRecord, len(s.requestLog))
	for index, record := range s.requestLog {
		log[index] = record.clone()
	}
	return log
}

func (r RequestRecord) clone() RequestRecord {
	out := RequestRecord{Method: r.Method, Path: r.Path, Params: url.Values{}}
	for key, values := range r.Params {
		out.Params[key] = append([]string(nil), values...)
	}
	return out
}

func (s *Server) nextScenario() BinanceScenario {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.scenarios) == 0 {
		return BinanceScenario{}
	}
	scenario := s.scenarios[0]
	s.scenarios = s.scenarios[1:]
	return scenario
}

func (s *Server) currentScene() SceneMode {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.activeScene
}

func (s *Server) setScene(scene SceneMode) error {
	if scene < SceneNormalFill || scene > SceneTimeout {
		return fmt.Errorf("unsupported scene %d", scene)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.activeScene = scene
	return nil
}

func (s *Server) allocateOrder(market domain.Market, params url.Values, scenario BinanceScenario) *mockOrder {
	now := time.Now().UTC()
	clientOrderID := firstNonEmpty(params.Get("newClientOrderId"), params.Get("newClientOrderID"), params.Get("clientOrderId"))
	symbol := strings.ToUpper(firstNonEmpty(params.Get("symbol"), scenario.Symbol, "ETHUSDT"))
	side := strings.ToUpper(firstNonEmpty(params.Get("side"), scenario.Side, "BUY"))
	orderType := strings.ToUpper(firstNonEmpty(params.Get("type"), scenario.OrderType, "MARKET"))
	timeInForce := strings.ToUpper(firstNonEmpty(params.Get("timeInForce"), scenario.TimeInForce))
	positionSide := strings.ToUpper(firstNonEmpty(params.Get("positionSide"), scenario.PositionSide))
	origQty := parseFloatDefault(firstNonEmpty(params.Get("quantity"), strconv.FormatFloat(scenario.OrigQty, 'f', -1, 64)), 1)
	price := parseFloatDefault(firstNonEmpty(params.Get("price"), strconv.FormatFloat(scenario.Price, 'f', -1, 64)), 0)
	status := strings.ToUpper(firstNonEmpty(scenario.Status, "NEW"))
	if status == "" {
		status = "NEW"
	}

	var delayed delayedSceneAction
	s.mu.Lock()
	id := strconv.FormatInt(s.nextOrderID, 10)
	s.nextOrderID++
	order := &mockOrder{
		OrderID:                   id,
		ClientOrderID:             clientOrderID,
		Market:                    market,
		Symbol:                    symbol,
		Side:                      side,
		PositionSide:              positionSide,
		OrderType:                 orderType,
		TimeInForce:               timeInForce,
		OrigQty:                   origQty,
		Price:                     price,
		OrigQtyDecimal:            params.Get("quantity"),
		PriceDecimal:              params.Get("price"),
		AveragePriceDecimal:       scenario.AveragePriceDecimal,
		CumulativeQuoteQtyDecimal: scenario.CumulativeQuoteQtyDecimal,
		Status:                    status,
		ReduceOnly:                strings.EqualFold(params.Get("reduceOnly"), "true") || scenario.ReduceOnly,
		CreatedAt:                 now,
		UpdatedAt:                 now,
	}
	if scenario.hasBehavior() {
		for _, step := range scenario.Events {
			s.applyStepLocked(order, step)
		}
	} else {
		delayed = s.applySceneLocked(order, s.activeScene)
	}
	s.orders[id] = order
	if clientOrderID != "" {
		s.ordersByCID[clientOrderID] = id
	}
	out := cloneOrder(order)
	s.mu.Unlock()
	s.activateScenarioFunding(scenario, out)
	if delayed.orderID != "" {
		go s.completeOrderAfter(delayed.orderID, delayed.delay)
	}
	return out
}

func (s *Server) activateScenarioFunding(scenario BinanceScenario, order *mockOrder) {
	type delivery struct {
		client  *wsClient
		payload []byte
	}
	deliveries := make([]delivery, 0)
	s.mu.Lock()
	for _, step := range scenario.FundingAccountUpdates {
		event := step.Event
		event.Balances = append([]BinanceAccountBalance(nil), event.Balances...)
		event.Positions = append([]BinanceAccountPosition(nil), event.Positions...)
		if step.BindOrderPosition && order != nil {
			positionAmount := formatFloat(order.ExecutedQty)
			if strings.EqualFold(order.Side, "SELL") && order.ExecutedQty != 0 {
				positionAmount = "-" + positionAmount
			}
			for index := range event.Positions {
				if strings.EqualFold(event.Positions[index].Symbol, order.Symbol) {
					event.Positions[index].PositionAmount = positionAmount
				}
			}
		}
		frame := accountUpdateFrame{
			payload: append(json.RawMessage(nil), FuturesAccountUpdate(event)...),
			replay:  step.Replay,
		}
		clientCount := 0
		for _, clients := range s.listenKeys {
			for client := range clients {
				clientCount++
				deliveries = append(deliveries, delivery{client: client, payload: frame.payload})
			}
		}
		if step.Replay || clientCount == 0 {
			s.accountUpdates = append(s.accountUpdates, frame)
		}
	}
	for _, page := range scenario.FundingIncomePages {
		page.Rows = append([]BinanceIncome(nil), page.Rows...)
		page.RawRows = cloneRawRows(page.RawRows)
		s.incomePages = append(s.incomePages, page)
	}
	s.mu.Unlock()

	for _, item := range deliveries {
		select {
		case item.client.send <- append([]byte(nil), item.payload...):
		default:
		}
	}
}

func (s *Server) applyStepLocked(order *mockOrder, step BinanceOrderEventStep) {
	switch step.Kind {
	case EventRESTTradesComplete:
		order.Fills = append(order.Fills, step.Fills...)
		order.ExecutedQty = totalFillQty(order.Fills)
		if order.ExecutedQty > 0 {
			order.AvgPrice = averageFillPrice(order.Fills)
			if order.ExecutedQty >= order.OrigQty {
				order.Status = "FILLED"
			} else {
				order.Status = "PARTIALLY_FILLED"
			}
		}
	case EventOrderCanceled:
		order.Status = "CANCELED"
	case EventOrderExpired:
		order.Status = "EXPIRED"
	case EventAcceptNew, EventRESTTradesIncomplete, EventWSPartialFill, EventWSFinalFill, EventWSDuplicateEvent:
		if order.Status == "" {
			order.Status = "NEW"
		}
	}
	order.UpdatedAt = time.Now().UTC()
}

func (s *Server) findOrder(params url.Values) (*mockOrder, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	orderID := strings.TrimSpace(params.Get("orderId"))
	if orderID == "" {
		orderID = s.ordersByCID[strings.TrimSpace(params.Get("origClientOrderId"))]
	}
	if orderID == "" {
		orderID = s.ordersByCID[strings.TrimSpace(params.Get("newClientOrderId"))]
	}
	order, ok := s.orders[orderID]
	if !ok {
		return nil, false
	}
	return cloneOrder(order), true
}

func (s *Server) recordRequest(r *http.Request, params url.Values) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record := RequestRecord{
		Method: r.Method,
		Path:   r.URL.Path,
		Params: cloneValues(params),
	}
	s.lastRequests[r.URL.Path] = record
	s.requestLog = append(s.requestLog, record)
	s.requestCounts[r.Method+" "+r.URL.Path]++
}

func (s *Server) requireAPIKey(w http.ResponseWriter, r *http.Request) bool {
	if strings.TrimSpace(r.Header.Get("X-MBX-APIKEY")) == "" {
		writeBinanceError(w, http.StatusUnauthorized, -2015, "Invalid API-key, IP, or permissions for action.")
		return false
	}
	return true
}

func (s *Server) requireSigned(w http.ResponseWriter, r *http.Request, params url.Values) bool {
	if !s.requireAPIKey(w, r) {
		return false
	}
	if strings.TrimSpace(params.Get("signature")) == "" {
		writeBinanceError(w, http.StatusBadRequest, -1022, "Signature for this request is not valid.")
		return false
	}
	return true
}

func (s *Server) requestParams(r *http.Request) (url.Values, error) {
	if err := r.ParseForm(); err != nil {
		return nil, err
	}
	params := url.Values{}
	for key, values := range r.Form {
		params[key] = append([]string(nil), values...)
	}
	return params, nil
}

func (s *Server) handleReset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete && r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	_ = s.Reset(r.Context())
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleScene(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		scene := s.currentScene()
		writeJSON(w, http.StatusOK, map[string]any{
			"scene": int(scene),
			"name":  sceneName(scene),
		})
	case http.MethodPost:
		scene, err := parseSceneRequest(r)
		if err != nil {
			writeBinanceError(w, http.StatusBadRequest, -1100, err.Error())
			return
		}
		if err := s.setScene(scene); err != nil {
			writeBinanceError(w, http.StatusBadRequest, -1100, err.Error())
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]any{
			"scene": int(scene),
			"name":  sceneName(scene),
		})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleScenarios(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var scenario BinanceScenario
	if err := json.NewDecoder(r.Body).Decode(&scenario); err != nil {
		writeBinanceError(w, http.StatusBadRequest, -1100, "invalid scenario payload")
		return
	}
	s.EnqueueScenario(scenario)
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "queued"})
}

func (s *Server) handleMockOrder(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	orderID := strings.TrimPrefix(r.URL.Path, "/mock/orders/")
	order, ok := s.findOrder(url.Values{"orderId": []string{orderID}})
	if !ok {
		writeBinanceError(w, http.StatusNotFound, -2013, "Order does not exist.")
		return
	}
	writeJSON(w, http.StatusOK, order)
}

func cloneOrder(order *mockOrder) *mockOrder {
	if order == nil {
		return nil
	}
	copyOrder := *order
	copyOrder.Fills = append([]BinanceFill(nil), order.Fills...)
	return &copyOrder
}

func cloneValues(values url.Values) url.Values {
	out := url.Values{}
	for key, list := range values {
		out[key] = append([]string(nil), list...)
	}
	return out
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeBinanceError(w http.ResponseWriter, status, code int, msg string) {
	writeJSON(w, status, map[string]any{"code": code, "msg": msg})
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func parseFloatDefault(raw string, fallback float64) float64 {
	value, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil {
		return fallback
	}
	return value
}

func totalFillQty(fills []BinanceFill) float64 {
	total := 0.0
	for _, fill := range fills {
		total += fill.Qty
	}
	return total
}

func averageFillPrice(fills []BinanceFill) float64 {
	totalQty := 0.0
	totalQuote := 0.0
	for _, fill := range fills {
		totalQty += fill.Qty
		totalQuote += fill.Qty * fill.Price
	}
	if totalQty == 0 {
		return 0
	}
	return totalQuote / totalQty
}

func formatFloat(value float64) string {
	return strconv.FormatFloat(value, 'f', -1, 64)
}

func formatOrderID(value string) int64 {
	parsed, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
	if err != nil {
		return 0
	}
	return parsed
}

func formatTradeID(value string) int64 {
	parsed, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
	if err != nil {
		return 0
	}
	return parsed
}

func nowMillis(t time.Time) int64 {
	if t.IsZero() {
		return time.Now().UTC().UnixMilli()
	}
	return t.UTC().UnixMilli()
}

func unsupportedMethod(w http.ResponseWriter, method string) {
	writeBinanceError(w, http.StatusMethodNotAllowed, -1003, fmt.Sprintf("unsupported method %s", method))
}

func validateOrderContract(market domain.Market, params url.Values) error {
	orderType := strings.ToUpper(strings.TrimSpace(params.Get("type")))
	tif := strings.ToUpper(strings.TrimSpace(params.Get("timeInForce")))

	switch orderType {
	case "MARKET":
		if tif != "" {
			return fmt.Errorf("timeInForce is not valid for MARKET orders")
		}
		return nil
	case "LIMIT_MAKER":
		if market != domain.MarketSpot {
			return fmt.Errorf("LIMIT_MAKER is only valid for spot orders")
		}
		if tif != "" {
			return fmt.Errorf("timeInForce is not valid for LIMIT_MAKER orders")
		}
		return nil
	case "LIMIT":
		if tif == "" {
			return fmt.Errorf("timeInForce is required for LIMIT orders")
		}
	default:
		return fmt.Errorf("invalid order type %q", orderType)
	}

	if market == domain.MarketSpot {
		switch tif {
		case "GTC", "IOC", "FOK":
			return nil
		default:
			return fmt.Errorf("timeInForce %s is not valid for spot LIMIT orders", tif)
		}
	}

	switch tif {
	case "GTC", "IOC", "FOK", "GTX":
		return nil
	case "GTD":
		if strings.TrimSpace(params.Get("goodTillDate")) == "" {
			return fmt.Errorf("goodTillDate is required for futures GTD orders")
		}
		return nil
	default:
		return fmt.Errorf("timeInForce %s is not valid for futures LIMIT orders", tif)
	}
}

type delayedSceneAction struct {
	orderID string
	delay   time.Duration
}

func (s *Server) applySceneLocked(order *mockOrder, scene SceneMode) delayedSceneAction {
	switch scene {
	case SceneNormalFill:
		if isPostOnlyOrder(order) {
			order.Status = "NEW"
			break
		}
		addFillLocked(order, order.OrderID+"01", order.OrigQty)
		order.Status = "FILLED"
	case ScenePartialNeverComplete:
		s.applyPartialLiquidityLocked(order, false)
	case ScenePartialThenWSFill:
		if canDelayFinalFill(order) {
			addFillLocked(order, order.OrderID+"01", partialQty(order.OrigQty, s.config.PartialFillRatio))
			order.Status = "PARTIALLY_FILLED"
			return delayedSceneAction{orderID: order.OrderID, delay: s.config.Scene3Delay}
		}
		s.applyPartialLiquidityLocked(order, true)
	case SceneRestingNoFill:
		if canRestOpen(order) {
			order.Status = "NEW"
		} else {
			order.Status = "EXPIRED"
		}
	case ScenePostOnlyWouldTake:
		if isPostOnlyOrder(order) {
			order.Status = "EXPIRED"
		} else {
			addFillLocked(order, order.OrderID+"01", order.OrigQty)
			order.Status = "FILLED"
		}
	case SceneNoLiquidity:
		if canRestOpen(order) {
			order.Status = "NEW"
		} else {
			order.Status = "EXPIRED"
		}
	}
	order.UpdatedAt = time.Now().UTC()
	return delayedSceneAction{}
}

func (s *Server) applyPartialLiquidityLocked(order *mockOrder, fillMarketImmediately bool) {
	switch {
	case isFOKOrder(order):
		order.Status = "EXPIRED"
	case isPostOnlyOrder(order):
		order.Status = "NEW"
	case isIOCOrder(order):
		addFillLocked(order, order.OrderID+"01", partialQty(order.OrigQty, s.config.PartialFillRatio))
		order.Status = "EXPIRED"
	case isMarketOrder(order):
		if fillMarketImmediately {
			addFillLocked(order, order.OrderID+"01", order.OrigQty)
			order.Status = "FILLED"
		} else {
			addFillLocked(order, order.OrderID+"01", partialQty(order.OrigQty, s.config.PartialFillRatio))
			order.Status = "EXPIRED"
		}
	case canRestOpen(order):
		addFillLocked(order, order.OrderID+"01", partialQty(order.OrigQty, s.config.PartialFillRatio))
		order.Status = "PARTIALLY_FILLED"
	default:
		order.Status = "NEW"
	}
}

func (s *Server) completeOrderAfter(orderID string, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	<-timer.C

	var event BinanceOrderEvent
	var market domain.Market
	s.mu.Lock()
	order, ok := s.orders[orderID]
	if !ok || order.Status != "PARTIALLY_FILLED" {
		s.mu.Unlock()
		return
	}
	remaining := order.OrigQty - order.ExecutedQty
	if remaining <= 0 {
		order.Status = "FILLED"
		s.mu.Unlock()
		return
	}
	fill := addFillLocked(order, order.OrderID+"02", remaining)
	order.Status = "FILLED"
	order.UpdatedAt = time.Now().UTC()
	market = order.Market
	event = orderEventFromFill(order, fill, "TRADE", "FILLED")
	s.mu.Unlock()

	if market == domain.MarketSpot {
		s.EmitSpotOrderEvent(event)
		return
	}
	s.EmitFuturesOrderEvent(event)
}

func (scenario BinanceScenario) hasBehavior() bool {
	return scenario.Status != "" || len(scenario.Events) > 0
}

func parseSceneRequest(r *http.Request) (SceneMode, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("scene"))
	if raw == "" && r.Body != nil {
		var payload struct {
			Scene int `json:"scene"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return 0, fmt.Errorf("invalid scene payload")
		}
		raw = strconv.Itoa(payload.Scene)
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("scene must be an integer")
	}
	return SceneMode(value), nil
}

func (s *Server) handleOrderScenePreflight(w http.ResponseWriter, r *http.Request) bool {
	switch s.currentScene() {
	case SceneExchangeReject:
		writeBinanceError(w, http.StatusBadRequest, -2010, "Mock exchange rejected order.")
		return true
	case SceneRateLimit:
		writeBinanceError(w, http.StatusTooManyRequests, -1003, "Too many requests; mock rate limit.")
		return true
	case SceneTimeout:
		timer := time.NewTimer(s.config.Scene9Delay)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
			return true
		case <-timer.C:
			return false
		}
	default:
		return false
	}
}

func isMarketOrder(order *mockOrder) bool {
	return strings.EqualFold(order.OrderType, "MARKET")
}

func isFOKOrder(order *mockOrder) bool {
	return strings.EqualFold(order.TimeInForce, "FOK")
}

func isIOCOrder(order *mockOrder) bool {
	return strings.EqualFold(order.TimeInForce, "IOC")
}

func isPostOnlyOrder(order *mockOrder) bool {
	return strings.EqualFold(order.TimeInForce, "GTX") || strings.EqualFold(order.OrderType, "LIMIT_MAKER")
}

func canDelayFinalFill(order *mockOrder) bool {
	return !isPostOnlyOrder(order) && !isFOKOrder(order) && !isIOCOrder(order) && !isMarketOrder(order) && canRestOpen(order)
}

func canRestOpen(order *mockOrder) bool {
	if isPostOnlyOrder(order) {
		return true
	}
	if isMarketOrder(order) || isFOKOrder(order) || isIOCOrder(order) {
		return false
	}
	switch strings.ToUpper(strings.TrimSpace(order.TimeInForce)) {
	case "", "GTC", "GTD":
		return strings.EqualFold(order.OrderType, "LIMIT")
	default:
		return false
	}
}

func partialQty(origQty, ratio float64) float64 {
	if origQty <= 0 {
		return 0
	}
	qty := origQty * ratio
	if qty >= origQty {
		return origQty
	}
	return qty
}

func addFillLocked(order *mockOrder, tradeID string, qty float64) BinanceFill {
	remaining := order.OrigQty - order.ExecutedQty
	if qty > remaining {
		qty = remaining
	}
	if qty <= 0 {
		return BinanceFill{}
	}
	price := order.Price
	if price <= 0 {
		price = 2000
	}
	fill := BinanceFill{
		TradeID:  tradeID,
		Qty:      qty,
		Price:    price,
		Fee:      qty * price * 0.0004,
		FeeAsset: "USDT",
		Time:     time.Now().UTC(),
	}
	order.Fills = append(order.Fills, fill)
	order.ExecutedQty = totalFillQty(order.Fills)
	order.AvgPrice = averageFillPrice(order.Fills)
	return fill
}

func orderEventFromFill(order *mockOrder, fill BinanceFill, executionType, status string) BinanceOrderEvent {
	return BinanceOrderEvent{
		Symbol:                      order.Symbol,
		ClientOrderID:               order.ClientOrderID,
		ExchangeOrderID:             order.OrderID,
		ExchangeTradeID:             fill.TradeID,
		Side:                        order.Side,
		PositionSide:                order.PositionSide,
		OrderType:                   order.OrderType,
		TimeInForce:                 order.TimeInForce,
		ExecutionType:               executionType,
		OrderStatus:                 status,
		OrigQtyDecimal:              formatFloat(order.OrigQty),
		PriceDecimal:                formatFloat(order.Price),
		AveragePriceDecimal:         formatFloat(order.AvgPrice),
		LastFilledQtyDecimal:        formatFloat(fill.Qty),
		LastFilledPriceDecimal:      formatFloat(fill.Price),
		LastQuoteQtyDecimal:         formatFloat(fill.Qty * fill.Price),
		AccumulatedFilledQtyDecimal: formatFloat(order.ExecutedQty),
		CumulativeQuoteQtyDecimal:   formatFloat(order.ExecutedQty * order.AvgPrice),
		FeeDecimal:                  formatFloat(fill.Fee),
		FeeAsset:                    fill.FeeAsset,
		ReduceOnly:                  order.ReduceOnly,
		EventTime:                   fill.Time,
	}
}

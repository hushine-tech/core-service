package service

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/hushine-tech/core-service/gen/orderv1"
	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/capability"
	"github.com/hushine-tech/core-service/internal/config"
	"github.com/hushine-tech/core-service/internal/domain"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	exchangebinance "github.com/hushine-tech/core-service/internal/exchange/binance"
	"github.com/hushine-tech/core-service/internal/exchange/binance/mockserver"
	"github.com/hushine-tech/core-service/internal/logger"
	"github.com/hushine-tech/core-service/internal/order/executor"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
	"github.com/hushine-tech/core-service/internal/order/repository"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestOrderPositionSideFieldsUsePortfolioFuturesPositionSide(t *testing.T) {
	wantEnum := protoreflect.FullName("portfolio.v1.FuturesPositionSide")
	for _, message := range []protoreflect.MessageDescriptor{
		(&orderv1.PlaceOrderRequest{}).ProtoReflect().Descriptor(),
		(&orderv1.OrderIntentEntry{}).ProtoReflect().Descriptor(),
		(&orderv1.OrderAttemptEntry{}).ProtoReflect().Descriptor(),
		(&orderv1.ExchangeOrderEntry{}).ProtoReflect().Descriptor(),
		(&orderv1.OrderFillEntry{}).ProtoReflect().Descriptor(),
		(&orderv1.OrderLifecycleEventEntry{}).ProtoReflect().Descriptor(),
	} {
		field := message.Fields().ByName("position_side")
		if field == nil || field.Kind() != protoreflect.EnumKind || field.Enum().FullName() != wantEnum {
			t.Errorf("%s.position_side = %v, want enum %s", message.FullName(), field, wantEnum)
		}
	}
}

type stubMetaGetter struct {
	meta              portfoliometa.Meta
	err               error
	validateErr       error
	getCalls          int
	validatedSessions []string
}

type rotatingMetaGetter struct {
	active, persisted           portfoliometa.Meta
	activeCalls, persistedCalls int
}

func (g *rotatingMetaGetter) Get(context.Context, int64, int32, int32) (portfoliometa.Meta, error) {
	g.activeCalls++
	return g.active, nil
}

func (g *rotatingMetaGetter) GetForVenue(context.Context, int64, int64, int32, int32, int32) (portfoliometa.Meta, error) {
	g.persistedCalls++
	return g.persisted, nil
}

func (*rotatingMetaGetter) ValidateActiveSession(context.Context, portfoliometa.Meta, int64, string) error {
	return nil
}

func (s *stubMetaGetter) Get(_ context.Context, _ int64, _ int32, _ int32) (portfoliometa.Meta, error) {
	s.getCalls++
	return s.meta, s.err
}

func (s *stubMetaGetter) GetForVenue(_ context.Context, _, _ int64, _, _, _ int32) (portfoliometa.Meta, error) {
	return s.meta, s.err
}

func (s *stubMetaGetter) ValidateActiveSession(_ context.Context, _ portfoliometa.Meta, _ int64, sessionID string) error {
	s.validatedSessions = append(s.validatedSessions, sessionID)
	return s.validateErr
}

type stubRouterExec struct {
	result        executor.OrderResult
	err           error
	resolveResult executor.OrderResult
	resolveErr    error
	executeCalls  int
	resolveCalls  int
	lastReq       executor.OrderRequest
	lastResolve   executor.RecoveryRequest
}

const exchangeEchoClientOrderID = "$request-client-order-id"

func (r *stubRouterExec) Execute(_ context.Context, req executor.OrderRequest, _ portfoliometa.Meta) (executor.OrderResult, error) {
	r.executeCalls++
	r.lastReq = req
	result := r.result
	if result.ClientOrderID == exchangeEchoClientOrderID {
		result.ClientOrderID = req.ClientOrderID
	}
	return result, r.err
}

func (r *stubRouterExec) Resolve(_ context.Context, req executor.RecoveryRequest, _ portfoliometa.Meta) (executor.OrderResult, error) {
	r.resolveCalls++
	r.lastResolve = req
	result := r.resolveResult
	if result.ClientOrderID == exchangeEchoClientOrderID {
		result.ClientOrderID = req.ClientOrderID
	}
	return result, r.resolveErr
}

type stubRiskGate struct {
	decision orderrisk.Decision
	err      error
	calls    int
	lastReq  orderrisk.ReviewRequest
}

func (g *stubRiskGate) Review(_ context.Context, req orderrisk.ReviewRequest) (orderrisk.Decision, error) {
	g.calls++
	g.lastReq = req
	return g.decision, g.err
}

type stubRepo struct {
	intents               []repository.OrderIntent
	attempts              []repository.OrderAttempt
	orders                []repository.Order
	fills                 []repository.OrderFill
	events                []lifecycle.Event
	finalizeErr           error
	finalizeErrs          []error
	finalizeCalls         int
	canonicalFinalizeMark *lifecycle.ExecutionMark
}

func (s *stubRepo) ListDueRecoveringAttempts(_ context.Context, now time.Time, limit int) ([]repository.OrderAttempt, error) {
	due := make([]repository.OrderAttempt, 0)
	for _, attempt := range s.attempts {
		if attempt.Status != attemptStatusRecovering {
			continue
		}
		if attempt.RecoveryDeadlineAt != nil && !now.Before(*attempt.RecoveryDeadlineAt) ||
			attempt.NextRecoveryAt == nil || !now.Before(*attempt.NextRecoveryAt) {
			due = append(due, attempt)
		}
		if limit > 0 && len(due) == limit {
			break
		}
	}
	return due, nil
}

func (s *stubRepo) UpsertOrderIntent(_ context.Context, intent repository.OrderIntent) error {
	for i := range s.intents {
		if s.intents[i].IntentID == intent.IntentID {
			s.intents[i] = intent
			return nil
		}
	}
	s.intents = append(s.intents, intent)
	return nil
}

func (s *stubRepo) CreateOrderAttempt(_ context.Context, attempt repository.OrderAttempt) error {
	s.attempts = append(s.attempts, attempt)
	return nil
}

func (s *stubRepo) FinalizeOrderAttempt(_ context.Context, attempt repository.OrderAttempt, order *repository.Order, fills []repository.OrderFill) error {
	s.finalizeCalls++
	if len(s.finalizeErrs) >= s.finalizeCalls && s.finalizeErrs[s.finalizeCalls-1] != nil {
		return s.finalizeErrs[s.finalizeCalls-1]
	}
	if s.finalizeErr != nil {
		return s.finalizeErr
	}
	for i := range s.attempts {
		if s.attempts[i].AttemptID == attempt.AttemptID {
			s.attempts[i] = attempt
			break
		}
	}
	if order != nil {
		s.orders = append(s.orders, *order)
	}
	if s.canonicalFinalizeMark != nil {
		for index := range fills {
			fills[index].ExecutionMark = cloneExecutionMark(s.canonicalFinalizeMark)
		}
	}
	s.fills = append(s.fills, fills...)
	return nil
}

func (s *stubRepo) FinalizeRiskRejectedAttempt(ctx context.Context, intent repository.OrderIntent, attempt repository.OrderAttempt) error {
	if err := s.UpsertOrderIntent(ctx, intent); err != nil {
		return err
	}
	return s.FinalizeOrderAttempt(ctx, attempt, nil, nil)
}

func paginate[T any](items []T, limit, offset int) ([]T, int64) {
	total := int64(len(items))
	if offset >= len(items) {
		return nil, total
	}
	end := len(items)
	if limit > 0 && offset+limit < end {
		end = offset + limit
	}
	return items[offset:end], total
}

func (s *stubRepo) QueryOrderIntentsPaginated(_ context.Context, _ int64, _ int64, _ int64, _ string, limit, offset int) ([]repository.OrderIntent, int64, error) {
	items, total := paginate(s.intents, limit, offset)
	return items, total, nil
}

func (s *stubRepo) QueryOrderAttemptsPaginated(_ context.Context, _ int64, _ int64, _ int64, _ string, intentID string, limit, offset int) ([]repository.OrderAttempt, int64, error) {
	filtered := s.attempts
	if intentID != "" {
		filtered = filtered[:0:0]
		for _, a := range s.attempts {
			if a.IntentID == intentID {
				filtered = append(filtered, a)
			}
		}
	}
	items, total := paginate(filtered, limit, offset)
	return items, total, nil
}

func (s *stubRepo) QueryOrdersPaginated(_ context.Context, _ int64, _ int64, _ int64, _ string, intentID, attemptID string, limit, offset int) ([]repository.Order, int64, error) {
	filtered := s.orders
	if intentID != "" || attemptID != "" {
		filtered = filtered[:0:0]
		for _, o := range s.orders {
			if intentID != "" && o.IntentID != intentID {
				continue
			}
			if attemptID != "" && o.AttemptID != attemptID {
				continue
			}
			filtered = append(filtered, o)
		}
	}
	items, total := paginate(filtered, limit, offset)
	return items, total, nil
}

func (s *stubRepo) QueryOrderFillsPaginated(_ context.Context, _ int64, _ int64, _ int64, _ string, intentID, attemptID, orderID string, limit, offset int) ([]repository.OrderFill, int64, error) {
	filtered := s.fills
	if intentID != "" || attemptID != "" || orderID != "" {
		filtered = filtered[:0:0]
		for _, f := range s.fills {
			if intentID != "" && f.IntentID != intentID {
				continue
			}
			if attemptID != "" && f.AttemptID != attemptID {
				continue
			}
			if orderID != "" && f.OrderID != orderID {
				continue
			}
			filtered = append(filtered, f)
		}
	}
	items, total := paginate(filtered, limit, offset)
	return items, total, nil
}

func (s *stubRepo) FindOrderAttempt(_ context.Context, _ int64, _ int64, intentID, attemptID, clientOrderID string) (repository.OrderAttempt, error) {
	for _, attempt := range s.attempts {
		if attemptID != "" && attempt.AttemptID == attemptID {
			return attempt, nil
		}
		if clientOrderID != "" && attempt.ClientOrderID == clientOrderID {
			return attempt, nil
		}
		if intentID != "" && attempt.IntentID == intentID {
			return attempt, nil
		}
	}
	return repository.OrderAttempt{}, repository.ErrNotFound
}

func (s *stubRepo) FindOrderByAttempt(_ context.Context, attemptID string) (repository.Order, error) {
	for _, item := range s.orders {
		if item.AttemptID == attemptID {
			return item, nil
		}
	}
	return repository.Order{}, repository.ErrNotFound
}

func (s *stubRepo) ListOrderFillsByAttempt(_ context.Context, attemptID string) ([]repository.OrderFill, error) {
	out := make([]repository.OrderFill, 0)
	for _, item := range s.fills {
		if item.AttemptID == attemptID {
			out = append(out, item)
		}
	}
	return out, nil
}

func (s *stubRepo) ListOpenOrders(_ context.Context, _ int) ([]lifecycle.OpenOrder, error) {
	return nil, nil
}

func (s *stubRepo) ListDueOpenOrders(_ context.Context, _ int) ([]lifecycle.OpenOrder, error) {
	return nil, nil
}

func (s *stubRepo) ResolveOpenOrderByExchangeRef(_ context.Context, venueID int64, exchange, market int32, symbol, exchangeOrderID, clientOrderID string) (lifecycle.OpenOrder, error) {
	for _, order := range s.orders {
		if order.VenueID == venueID && order.Exchange == exchange && order.Market == market && order.Symbol == symbol &&
			((exchangeOrderID != "" && order.ExchangeOrderID == exchangeOrderID) || (clientOrderID != "" && order.ClientOrderID == clientOrderID)) {
			return lifecycle.OpenOrder{
				SessionID:       order.SessionID,
				PortfolioID:     order.PortfolioID,
				VenueID:         order.VenueID,
				Environment:     order.Environment,
				Exchange:        order.Exchange,
				Market:          order.Market,
				PositionSide:    order.PositionSide,
				Side:            order.Side,
				IntentID:        order.IntentID,
				AttemptID:       order.AttemptID,
				OrderID:         order.OrderID,
				ExchangeOrderID: order.ExchangeOrderID,
				ClientOrderID:   order.ClientOrderID,
				Symbol:          order.Symbol,
				RecoveryStatus:  order.RecoveryStatus,
			}, nil
		}
	}
	return lifecycle.OpenOrder{}, lifecycle.ErrOpenOrderNotFound
}

func (s *stubRepo) MarkRecoveryExpired(_ context.Context, _ string, _ time.Time, _ string) error {
	return nil
}

func (s *stubRepo) SaveLifecycleEvent(_ context.Context, event lifecycle.Event) (lifecycle.Event, error) {
	event.EventID = int64(len(s.events) + 1)
	s.events = append(s.events, event)
	return event, nil
}

func (s *stubRepo) ListLifecycleEvents(_ context.Context, sessionID string, afterEventID int64, limit int) ([]lifecycle.Event, error) {
	out := make([]lifecycle.Event, 0)
	for _, event := range s.events {
		if event.SessionID != sessionID || event.EventID <= afterEventID {
			continue
		}
		out = append(out, event)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func newTestSvc(meta portfoliometa.Meta, metaErr error, result executor.OrderResult, execErr error) (*OrderGRPCService, *stubRepo) {
	repo := &stubRepo{}
	if meta.Environment == 0 && meta.Exchange == 0 && meta.Market == 0 {
		meta = testOrderMeta(environmentBacktest)
	}
	svc := NewOrderGRPCService(&stubMetaGetter{meta: meta, err: metaErr}, &stubRouterExec{result: result, err: execErr}, repo)
	return svc, repo
}

func testOrderMeta(environment int32) portfoliometa.Meta {
	return portfoliometa.Meta{
		PortfolioID:    1,
		VenueID:        10,
		UserID:         77,
		Environment:    environment,
		Exchange:       exchangeBinance,
		Market:         marketPerpetualFutures,
		PositionMode:   "one_way",
		DefaultFeeRate: 0.0004,
		SlippageBps:    2.5,
	}
}

func testPlaceOrderRequest() *orderv1.PlaceOrderRequest {
	return &orderv1.PlaceOrderRequest{
		PortfolioId:      1,
		Exchange:         exchangeBinance,
		Market:           marketPerpetualFutures,
		PositionSide:     positionSideBoth,
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		QtyDecimal:       "1",
		MarkPriceDecimal: "2500",
	}
}

func TestPlaceOrder_validationErrors(t *testing.T) {
	svc, _ := newTestSvc(testOrderMeta(environmentBacktest), nil, executor.OrderResult{}, nil)

	cases := []struct {
		req  *orderv1.PlaceOrderRequest
		code codes.Code
	}{
		{&orderv1.PlaceOrderRequest{PortfolioId: 0, Symbol: "BTCUSDT"}, codes.InvalidArgument},
		{&orderv1.PlaceOrderRequest{PortfolioId: 1, Symbol: ""}, codes.InvalidArgument},
		{&orderv1.PlaceOrderRequest{PortfolioId: 1, Symbol: "BTCUSDT", QtyDecimal: "0", MarkPriceDecimal: "2500"}, codes.InvalidArgument},
		{&orderv1.PlaceOrderRequest{PortfolioId: 1, Exchange: exchangeBinance, Market: marketPerpetualFutures, PositionSide: positionSideBoth, Symbol: "BTCUSDT", Side: "LONG", QtyDecimal: "1", MarkPriceDecimal: "2500"}, codes.InvalidArgument},
	}
	for _, tc := range cases {
		_, err := svc.PlaceOrder(context.Background(), tc.req)
		if err == nil {
			t.Errorf("expected error for %+v", tc.req)
			continue
		}
		if s, _ := status.FromError(err); s.Code() != tc.code {
			t.Errorf("want %v, got %v", tc.code, s.Code())
		}
	}
}

func TestMarketOrderRejectsPrice(t *testing.T) {
	svc, _ := newTestSvc(testOrderMeta(environmentBacktest), nil, executor.OrderResult{}, nil)
	req := testPlaceOrderRequest()
	req.OrderType = "MARKET"
	price := "2500"
	req.PriceDecimal = &price

	_, err := svc.PlaceOrder(context.Background(), req)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
}

func TestLimitOrderRequiresPrice(t *testing.T) {
	svc, _ := newTestSvc(testOrderMeta(environmentBacktest), nil, executor.OrderResult{}, nil)
	req := testPlaceOrderRequest()
	req.OrderType = "LIMIT"
	req.PriceDecimal = nil

	_, err := svc.PlaceOrder(context.Background(), req)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
}

func TestLimitOrderDefaultsGTC(t *testing.T) {
	meta := testOrderMeta(environmentBacktest)
	price := "2499"
	router := &stubRouterExec{result: executor.OrderResult{
		ExchangeOrderID: "limit-order-1",
		ClientOrderID:   exchangeEchoClientOrderID,
		Symbol:          "ETHUSDT",
		Side:            "BUY",
		Status:          "NEW",
		OrigQtyDecimal:  "1", ExecutedQtyDecimal: "0", RemainingQtyDecimal: "1",
		AvgPriceDecimal: "0", PriceDecimal: &price, CumulativeQuoteQtyDecimal: "0",
	}}
	repo := &stubRepo{}
	svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, router, repo)

	req := testPlaceOrderRequest()
	req.PriceDecimal = &price
	req.OrderType = "LIMIT"
	req.TimeInForce = ""
	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if resp.GetAttemptStatus() != attemptStatusAccepted {
		t.Fatalf("attempt status = %s, want %s", resp.GetAttemptStatus(), attemptStatusAccepted)
	}
	if router.lastReq.OrderType != "LIMIT" || router.lastReq.TimeInForce != "GTC" {
		t.Fatalf("order contract = %s/%s, want LIMIT/GTC", router.lastReq.OrderType, router.lastReq.TimeInForce)
	}
	if len(repo.intents) != 1 || repo.intents[0].OrderType != orderTypeLimit {
		t.Fatalf("persisted intent order_type = %+v, want LIMIT", repo.intents)
	}
}

func TestPlaceOrderUnsupportedTimeInForcePersistsFailedAttempt(t *testing.T) {
	meta := testOrderMeta(environmentDemo)
	router := &stubRouterExec{result: executor.OrderResult{
		ExchangeOrderID: "should-not-execute",
		Status:          "FILLED",
	}}
	repo := &stubRepo{}
	svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, router, repo)

	req := testPlaceOrderRequest()
	req.StrategyId = 179
	req.SessionId = "sess-unsupported-tif"
	req.OrderType = "LIMIT"
	req.TimeInForce = "GTX"
	price := "2501"
	req.PriceDecimal = &price

	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if resp.GetAttemptStatus() != attemptStatusFailed {
		t.Fatalf("attempt status = %q, want %q", resp.GetAttemptStatus(), attemptStatusFailed)
	}
	if !strings.Contains(resp.GetErrorMessage(), "unsupported time_in_force: GTX") {
		t.Fatalf("error = %q, want unsupported time_in_force", resp.GetErrorMessage())
	}
	if router.executeCalls != 0 {
		t.Fatalf("execute calls = %d, want 0", router.executeCalls)
	}
	if len(repo.intents) != 1 {
		t.Fatalf("intents = %d, want 1", len(repo.intents))
	}
	if repo.intents[0].Status != "REJECTED" || repo.intents[0].RejectCode != "ORDER_CONTRACT_INVALID" {
		t.Fatalf("intent = %+v, want rejected contract failure", repo.intents[0])
	}
	if repo.intents[0].SessionID != req.GetSessionId() || repo.intents[0].StrategyID != req.GetStrategyId() {
		t.Fatalf("intent attribution = %+v", repo.intents[0])
	}
	if len(repo.attempts) != 1 {
		t.Fatalf("attempts = %d, want 1", len(repo.attempts))
	}
	if repo.attempts[0].Status != attemptStatusFailed {
		t.Fatalf("attempt = %+v, want FAILED", repo.attempts[0])
	}
	if repo.attempts[0].AttemptID == "" || resp.GetAttemptId() != repo.attempts[0].AttemptID {
		t.Fatalf("attempt id response=%q repo=%q", resp.GetAttemptId(), repo.attempts[0].AttemptID)
	}
}

func TestPlaceOrder_PassesAdvancedOrderContractToExecutor(t *testing.T) {
	meta := testOrderMeta(environmentBacktest)
	price := "2499"
	router := &stubRouterExec{result: executor.OrderResult{
		ExchangeOrderID: "gtd-order-1",
		ClientOrderID:   exchangeEchoClientOrderID,
		Symbol:          "ETHUSDT",
		Side:            "BUY",
		Status:          "NEW",
		OrigQtyDecimal:  "1", ExecutedQtyDecimal: "0", RemainingQtyDecimal: "1",
		AvgPriceDecimal: "0", PriceDecimal: &price, CumulativeQuoteQtyDecimal: "0",
	}}
	repo := &stubRepo{}
	svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, router, repo)

	req := testPlaceOrderRequest()
	req.PriceDecimal = &price
	req.OrderType = "LIMIT"
	req.TimeInForce = "GTD"
	req.PostOnly = false
	req.ReduceOnly = true
	req.GoodTillDate = timestamppb.New(time.Unix(1893456000, 0).UTC())

	if _, err := svc.PlaceOrder(context.Background(), req); err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if !router.lastReq.ReduceOnly {
		t.Fatalf("reduce_only was not forwarded")
	}
	if router.lastReq.GoodTillDate == nil || router.lastReq.GoodTillDate.Unix() != 1893456000 {
		t.Fatalf("good_till_date = %v, want 1893456000", router.lastReq.GoodTillDate)
	}
	if len(repo.intents) != 1 || !repo.intents[0].ReduceOnly || repo.intents[0].GoodTillDate == nil {
		t.Fatalf("intent advanced fields = %+v, want reduce_only/good_till_date persisted", repo.intents)
	}
	if len(repo.attempts) != 1 || !repo.attempts[0].ReduceOnly || repo.attempts[0].GoodTillDate == nil {
		t.Fatalf("attempt advanced fields = %+v, want reduce_only/good_till_date persisted", repo.attempts)
	}
}

func TestPlaceOrder_RiskRejectFinalizesAttemptBeforeExecuting(t *testing.T) {
	meta := testOrderMeta(environmentDemo)
	router := &stubRouterExec{result: executor.OrderResult{
		ExchangeOrderID: "should-not-execute",
		Symbol:          "ETHUSDT",
		Status:          "FILLED",
	}}
	repo := &stubRepo{}
	gate := &stubRiskGate{decision: orderrisk.Decision{
		Status:     orderrisk.DecisionReject,
		ReasonCode: "ROUTE_PENDING_EXECUTION",
		Violations: []orderrisk.Violation{{
			Code:    "ROUTE_PENDING_EXECUTION",
			Message: "route has pending execution",
		}},
		ReviewedAt: time.Unix(1893456000, 0).UTC(),
	}}
	svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, router, repo)
	svc.SetRiskGate(gate)

	req := testPlaceOrderRequest()
	req.StrategyId = 9
	req.SessionId = "sess-risk-reject"
	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if resp.GetAttemptStatus() != attemptStatusRiskRejected {
		t.Fatalf("attempt status = %s, want %s", resp.GetAttemptStatus(), attemptStatusRiskRejected)
	}
	if router.executeCalls != 0 {
		t.Fatalf("executor called %d time(s), want 0", router.executeCalls)
	}
	if gate.calls != 1 {
		t.Fatalf("risk gate calls = %d, want 1", gate.calls)
	}
	if gate.lastReq.Symbol != "ETHUSDT" || gate.lastReq.OrderType != "MARKET" {
		t.Fatalf("risk request = %+v, want normalized request", gate.lastReq)
	}
	if len(repo.attempts) != 1 {
		t.Fatalf("attempts = %d, want 1", len(repo.attempts))
	}
	if len(repo.intents) != 1 {
		t.Fatalf("intents = %d, want 1", len(repo.intents))
	}
	if repo.intents[0].Status != "REJECTED" {
		t.Fatalf("intent status = %q, want REJECTED", repo.intents[0].Status)
	}
	if repo.intents[0].RejectCode != "ROUTE_PENDING_EXECUTION" || !strings.Contains(repo.intents[0].RejectMessage, "route has pending execution") {
		t.Fatalf("intent reject fields = %+v, want risk reason", repo.intents[0])
	}
	attempt := repo.attempts[0]
	if attempt.Status != attemptStatusRiskRejected {
		t.Fatalf("persisted attempt status = %s, want %s", attempt.Status, attemptStatusRiskRejected)
	}
	if attempt.RiskStatus != string(orderrisk.DecisionReject) {
		t.Fatalf("risk_status = %q, want REJECT", attempt.RiskStatus)
	}
	if !strings.Contains(attempt.RiskReasonsJSON, "ROUTE_PENDING_EXECUTION") {
		t.Fatalf("risk_reasons_json = %s, want route pending code", attempt.RiskReasonsJSON)
	}
	if attempt.ErrorMessage != "ROUTE_PENDING_EXECUTION" {
		t.Fatalf("error_message = %q, want reason code", attempt.ErrorMessage)
	}
}

func TestPlaceOrderBacktestLimitRemainsOpenWhenAdapterMarkDoesNotTouch(t *testing.T) {
	meta := testOrderMeta(environmentBacktest)
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentBacktest,
		Market:      domain.MarketPerpetualFutures,
	}
	registry.Register(route.Implementation(), exchangebinance.NewBacktestFactory(route))
	repo := &stubRepo{}
	svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, executor.NewAdapterRouter(registry), repo)

	price := "19.885"
	req := testPlaceOrderRequest()
	req.PriceDecimal = &price
	req.OrderType = "LIMIT"
	req.TimeInForce = "GTC"
	req.MarkPriceDecimal = "1988.5"
	req.QtyDecimal = "0.004"
	req.StrategyId = 29
	req.SessionId = "sess-limit-open"

	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if resp.GetAttemptStatus() != attemptStatusAccepted {
		t.Fatalf("attempt status = %s, want %s", resp.GetAttemptStatus(), attemptStatusAccepted)
	}
	order := resp.GetOrder()
	if order == nil {
		t.Fatal("response order is nil")
	}
	if order.GetStatus() != "NEW" || order.GetExecutedQtyDecimal() != "0" || order.GetRemainingQtyDecimal() != "0.004" {
		t.Fatalf("order = %+v, want open limit order", order)
	}
	if len(resp.GetFillDeltas()) != 0 || len(repo.fills) != 0 || len(repo.events) != 0 {
		t.Fatalf("unexpected fills/events: resp=%d repo_fills=%d events=%d", len(resp.GetFillDeltas()), len(repo.fills), len(repo.events))
	}
}

func TestUnsupportedTimeInForceFailsClosedWithoutExecution(t *testing.T) {
	router := &stubRouterExec{result: executor.OrderResult{
		ExchangeOrderID: "should-not-execute",
		Status:          "FILLED",
	}}
	repo := &stubRepo{}
	svc := NewOrderGRPCService(&stubMetaGetter{meta: testOrderMeta(environmentBacktest)}, router, repo)
	req := testPlaceOrderRequest()
	price := "2500"
	req.PriceDecimal = &price
	req.OrderType = "LIMIT"
	req.TimeInForce = "GTX"

	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if resp.GetAttemptStatus() != attemptStatusFailed {
		t.Fatalf("attempt status = %q, want %q", resp.GetAttemptStatus(), attemptStatusFailed)
	}
	if router.executeCalls != 0 {
		t.Fatalf("execute calls = %d, want 0", router.executeCalls)
	}
	if len(repo.intents) != 1 || repo.intents[0].Status != "REJECTED" {
		t.Fatalf("intents = %+v, want rejected intent", repo.intents)
	}
}

func TestPlaceOrderRejectsTerminalSessionBeforePersistingOrExecuting(t *testing.T) {
	metaGetter := &stubMetaGetter{
		meta:        testOrderMeta(environmentDemo),
		validateErr: status.Error(codes.FailedPrecondition, "session is not active"),
	}
	router := &stubRouterExec{
		result: executor.OrderResult{
			ExchangeOrderID: "ex-order-1",
			Symbol:          "ETHUSDT",
			Side:            "BUY",
			Status:          "FILLED",
		},
	}
	repo := &stubRepo{}
	svc := NewOrderGRPCService(metaGetter, router, repo)

	req := testPlaceOrderRequest()
	req.QtyDecimal = "0.1"
	req.StrategyId = 9
	req.SessionId = "sess-terminal"
	_, err := svc.PlaceOrder(context.Background(), req)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("code = %v, want FailedPrecondition (err=%v)", status.Code(err), err)
	}
	if len(metaGetter.validatedSessions) != 1 || metaGetter.validatedSessions[0] != "sess-terminal" {
		t.Fatalf("validated sessions = %+v, want sess-terminal", metaGetter.validatedSessions)
	}
	if router.executeCalls != 0 {
		t.Fatalf("executor called %d time(s), want 0", router.executeCalls)
	}
	if len(repo.intents) != 0 || len(repo.attempts) != 0 || len(repo.orders) != 0 || len(repo.fills) != 0 {
		t.Fatalf("order state persisted despite rejected session: intents=%d attempts=%d orders=%d fills=%d",
			len(repo.intents), len(repo.attempts), len(repo.orders), len(repo.fills))
	}
}

func TestPlaceOrderHedgePersistsAndExecutesExplicitPositionSides(t *testing.T) {
	// The real adapter needs both REST order responses and a fresh public mark.
	// Keep both exchange boundaries local so this contract never dials Binance.
	markServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		var subscription struct {
			Method string   `json:"method"`
			Params []string `json:"params"`
		}
		if err := conn.ReadJSON(&subscription); err != nil {
			return
		}
		if subscription.Method != "SUBSCRIBE" || len(subscription.Params) != 1 || subscription.Params[0] != "ethusdt@markPrice@1s" {
			t.Errorf("unexpected public mark subscription: %+v", subscription)
			return
		}
		if err := conn.WriteJSON(map[string]any{
			"e": "markPriceUpdate", "E": time.Now().UnixMilli(), "s": "ETHUSDT", "p": "2500",
		}); err != nil {
			return
		}
		_, _, _ = conn.ReadMessage()
	}))
	defer markServer.Close()
	for _, tc := range []struct {
		name, marginMode, side, positionSideText string
		positionSide                             portfoliov1.FuturesPositionSide
	}{
		{name: "Cross LONG BUY", marginMode: "cross", side: "BUY", positionSide: positionSideLong, positionSideText: "LONG"},
		{name: "Cross SHORT SELL", marginMode: "cross", side: "SELL", positionSide: positionSideShort, positionSideText: "SHORT"},
		{name: "Isolated LONG SELL", marginMode: "isolated", side: "SELL", positionSide: positionSideLong, positionSideText: "LONG"},
		{name: "Isolated SHORT BUY", marginMode: "isolated", side: "BUY", positionSide: positionSideShort, positionSideText: "SHORT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := mockserver.New()
			server := mock.StartHTTP(t)
			defer server.Close()
			mock.EnqueueScenario(mockserver.BinanceScenario{
				Market: domain.MarketPerpetualFutures, Symbol: "ETHUSDT", Side: tc.side, PositionSide: tc.positionSideText, OrderType: "MARKET",
				Events: []mockserver.BinanceOrderEventStep{{Kind: mockserver.EventRESTTradesComplete, Fills: []mockserver.BinanceFill{{
					TradeID: "7101", Qty: 1, Price: 2500, Fee: 1, FeeAsset: "USDT",
				}}}},
			})
			route := exchangeadapter.Route{VenueID: 10, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
			registry := exchangeadapter.NewRegistry()
			registry.Register(route.Implementation(), exchangebinance.NewFactoryWithEndpoints(route, logger.Instance(), exchangebinance.Endpoints{
				RESTBaseURL: server.URL, WSBaseURL: "ws" + strings.TrimPrefix(markServer.URL, "http"),
			}))
			t.Cleanup(func() { _ = registry.Close() })
			meta := testOrderMeta(environmentDemo)
			meta.PositionMode, meta.MarginMode, meta.APIKey, meta.APISecret = "hedge", tc.marginMode, "test-key", "test-secret"
			repo := &stubRepo{}
			svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, executor.NewAdapterRouter(registry), repo)
			req := testPlaceOrderRequest()
			req.Side, req.PositionSide = tc.side, tc.positionSide

			resp, err := svc.PlaceOrder(context.Background(), req)
			if err != nil {
				t.Fatalf("PlaceOrder: %v", err)
			}
			if resp.GetAttemptStatus() != attemptStatusRecovered || len(repo.intents) != 1 || len(repo.attempts) != 1 || len(repo.orders) != 1 || len(repo.fills) != 1 {
				t.Fatalf("response=%+v intents=%+v attempts=%+v orders=%+v fills=%+v", resp, repo.intents, repo.attempts, repo.orders, repo.fills)
			}
			if repo.intents[0].PositionSide != tc.positionSide || repo.attempts[0].PositionSide != tc.positionSide || repo.orders[0].PositionSide != tc.positionSide {
				t.Fatalf("persisted position sides = intent:%d attempt:%d order:%d, want %d", repo.intents[0].PositionSide, repo.attempts[0].PositionSide, repo.orders[0].PositionSide, tc.positionSide)
			}
			if got := mock.Count(http.MethodPost, "/fapi/v1/order"); got != 1 {
				t.Fatalf("exchange order requests = %d, want 1 matching side=%s positionSide=%s", got, tc.side, tc.positionSideText)
			}
		})
	}
}

func TestPlaceOrderPositionModeRejectsAmbiguousPositionSideBeforePersistence(t *testing.T) {
	for _, tc := range []struct {
		name, positionMode string
		positionSide       portfoliov1.FuturesPositionSide
	}{
		{name: "HEDGE missing or BOTH", positionMode: "hedge", positionSide: positionSideBoth},
		{name: "HEDGE invalid", positionMode: "hedge", positionSide: 3},
		{name: "ONE_WAY LONG", positionMode: "one_way", positionSide: positionSideLong},
		{name: "ONE_WAY SHORT", positionMode: "one_way", positionSide: positionSideShort},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := testOrderMeta(environmentDemo)
			meta.PositionMode = tc.positionMode
			router := &stubRouterExec{}
			repo := &stubRepo{}
			svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, router, repo)
			req := testPlaceOrderRequest()
			req.PositionSide = tc.positionSide

			_, err := svc.PlaceOrder(context.Background(), req)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
			}
			if router.executeCalls != 0 || len(repo.intents) != 0 || len(repo.attempts) != 0 || len(repo.orders) != 0 || len(repo.fills) != 0 {
				t.Fatalf("ambiguous position side escaped preflight: calls=%d intents=%d attempts=%d orders=%d fills=%d",
					router.executeCalls, len(repo.intents), len(repo.attempts), len(repo.orders), len(repo.fills))
			}
		})
	}
}

func TestPlaceOrder_filledOrderCreatesAttemptOrderAndFill(t *testing.T) {
	meta := testOrderMeta(environmentBacktest)
	result := executor.OrderResult{
		ExchangeOrderID: "ex-order-1",
		ClientOrderID:   exchangeEchoClientOrderID,
		Symbol:          "BTCUSDT",
		Side:            "BUY",
		Status:          "FILLED",
		OrigQtyDecimal:  "0.1", ExecutedQtyDecimal: "0.1", RemainingQtyDecimal: "0",
		AvgPriceDecimal: "50025", CumulativeQuoteQtyDecimal: "5002.5",
		Fills: []executor.FillResult{{
			ExchangeTradeID: "trade-1", ExchangeOrderID: "ex-order-1", Symbol: "BTCUSDT", QtyDecimal: "0.1", FillPriceDecimal: "50025", FeeDecimal: "2.001",
			QuoteQtyDecimal: "5002.5", FeeAsset: "USDT",
			TradeTime: time.UnixMilli(1700000000007).UTC(),
		}},
	}
	svc, repo := newTestSvc(meta, nil, result, nil)

	req := testPlaceOrderRequest()
	req.Symbol = "BTCUSDT"
	req.QtyDecimal = "0.1"
	req.MarkPriceDecimal = "50000"
	req.StrategyId = 9
	req.SessionId = "sess-1"
	req.IntentId = "intent-1"
	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetAttemptStatus() != "ACCEPTED" {
		t.Fatalf("attempt_status = %q, want ACCEPTED", resp.GetAttemptStatus())
	}
	if resp.GetIntentId() != "intent-1" {
		t.Fatalf("intent_id = %q, want intent-1", resp.GetIntentId())
	}
	if resp.GetOrder() == nil {
		t.Fatal("expected exchange order in response")
	}
	if got := len(resp.GetFillDeltas()); got != 1 {
		t.Fatalf("fill_deltas = %d, want 1", got)
	}
	if len(repo.intents) != 1 || len(repo.attempts) != 1 || len(repo.orders) != 1 || len(repo.fills) != 1 {
		t.Fatalf("persisted counts intents=%d attempts=%d orders=%d fills=%d", len(repo.intents), len(repo.attempts), len(repo.orders), len(repo.fills))
	}
	if repo.orders[0].ExchangeOrderID != "ex-order-1" {
		t.Fatalf("exchange_order_id = %q", repo.orders[0].ExchangeOrderID)
	}
	if repo.fills[0].QtyDecimal != "0.1" {
		t.Fatalf("fill qty = %s", repo.fills[0].QtyDecimal)
	}
}

func TestPlaceOrderFuturesMockserverRecoversPendingNewOrderThroughOneExactSnapshot(t *testing.T) {
	mock := mockserver.New()
	server := mock.StartHTTP(t)
	defer server.Close()
	mock.EnqueueScenario(mockserver.BinanceScenario{
		Market: domain.MarketPerpetualFutures, Symbol: "ETHUSDT", Side: "BUY", OrderType: "MARKET",
		Events: []mockserver.BinanceOrderEventStep{{
			Kind: mockserver.EventRESTTradesComplete,
			Fills: []mockserver.BinanceFill{{
				TradeID: "7001", Qty: 1, Price: 2500, Fee: 1, FeeAsset: "USDT",
			}},
		}},
	})

	route := exchangeadapter.Route{VenueID: 10, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry := exchangeadapter.NewRegistry()
	registry.Register(route.Implementation(), exchangebinance.NewFactoryWithEndpoints(route, logger.Instance(), exchangebinance.Endpoints{RESTBaseURL: server.URL}))
	meta := testOrderMeta(environmentDemo)
	meta.APIKey = "test-key"
	meta.APISecret = "test-secret"
	repo := &stubRepo{}
	svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, executor.NewAdapterRouter(registry), repo)

	resp, err := svc.PlaceOrder(context.Background(), testPlaceOrderRequest())
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if resp.GetAttemptStatus() != attemptStatusRecovered || resp.GetOrder() == nil || len(resp.GetFillDeltas()) != 1 {
		t.Fatalf("response = %+v, want pending new-order recovered to exact authority", resp)
	}
	if mock.Count("POST", "/fapi/v1/order") != 1 || mock.Count("GET", "/fapi/v1/order") != 1 || mock.Count("GET", "/fapi/v1/userTrades") != 1 {
		t.Fatalf("Futures calls post=%d order=%d trades=%d, want 1/1/1", mock.Count("POST", "/fapi/v1/order"), mock.Count("GET", "/fapi/v1/order"), mock.Count("GET", "/fapi/v1/userTrades"))
	}
	if len(repo.orders) != 1 || len(repo.fills) != 1 || len(repo.events) != 1 {
		t.Fatalf("persisted orders=%+v fills=%+v events=%+v", repo.orders, repo.fills, repo.events)
	}
	if repo.orders[0].CumulativeQuoteQtyDecimal != "2500" || repo.fills[0].QuoteQtyDecimal != "2500" || repo.fills[0].FeeDecimal != "1" || repo.fills[0].FeeAsset != "USDT" || repo.fills[0].ExchangeTradeID != "7001" {
		t.Fatalf("persisted exact recovery facts order=%+v fill=%+v", repo.orders[0], repo.fills[0])
	}
}

func TestPlaceOrderMockserverPreservesExactFactsAcrossMarketsAndTimeInForce(t *testing.T) {
	tradeTime := time.Date(2026, 8, 20, 9, 15, 0, 123000000, time.UTC)
	price := "2500"
	gtd := time.Unix(1893456000, 0).UTC()
	tests := []struct {
		name       string
		market     domain.Market
		orderType  string
		tif        string
		wantPath   string
		goodTillAt *time.Time
	}{
		{name: "Spot MARKET", market: domain.MarketSpot, orderType: "MARKET", wantPath: "/api/v3/order"},
		{name: "Futures GTC", market: domain.MarketPerpetualFutures, orderType: "LIMIT", tif: "GTC", wantPath: "/fapi/v1/order"},
		{name: "Spot IOC", market: domain.MarketSpot, orderType: "LIMIT", tif: "IOC", wantPath: "/api/v3/order"},
		{name: "Futures FOK", market: domain.MarketPerpetualFutures, orderType: "LIMIT", tif: "FOK", wantPath: "/fapi/v1/order"},
		{name: "Futures GTD", market: domain.MarketPerpetualFutures, orderType: "LIMIT", tif: "GTD", wantPath: "/fapi/v1/order", goodTillAt: &gtd},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := mockserver.New()
			server := mock.StartHTTP(t)
			defer server.Close()
			mock.EnqueueScenario(mockserver.BinanceScenario{
				Market: tt.market, Symbol: "ETHUSDT", Side: "BUY", OrderType: tt.orderType, TimeInForce: tt.tif,
				AveragePriceDecimal: "2499.95", CumulativeQuoteQtyDecimal: "499.99",
				Events: []mockserver.BinanceOrderEventStep{{Kind: mockserver.EventRESTTradesComplete, Fills: []mockserver.BinanceFill{{
					TradeID: "7001", Qty: 0.2, Price: 2500, Fee: 0.08,
					QuoteQtyDecimal: "499.99", FeeDecimal: "0.08",
					FeeAsset: "USDT", Time: tradeTime,
				}}}},
			})

			route := exchangeadapter.Route{VenueID: 10, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: tt.market}
			registry := exchangeadapter.NewRegistry()
			registry.Register(route.Implementation(), exchangebinance.NewFactoryWithEndpoints(route, logger.Instance(), exchangebinance.Endpoints{RESTBaseURL: server.URL}))
			meta := testOrderMeta(environmentDemo)
			meta.Market, meta.APIKey, meta.APISecret = int32(tt.market), "test-key", "test-secret"
			repo := &stubRepo{}
			svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, executor.NewAdapterRouter(registry), repo)
			if tt.market == domain.MarketSpot {
				svc.SetProductCapabilityPolicy(capability.NewPolicy(config.SpotUSDTFlags{Demo: true}))
				setTrustedUSDTSpotFacts(svc, "ETHUSDT")
			}
			req := testPlaceOrderRequest()
			req.Market, req.QtyDecimal, req.MarkPriceDecimal = int32(tt.market), "0.2", "2500"
			req.OrderType, req.TimeInForce, req.GoodTillDate = tt.orderType, tt.tif, nil
			if tt.orderType == "LIMIT" {
				req.PriceDecimal = &price
			}
			if tt.goodTillAt != nil {
				req.GoodTillDate = timestamppb.New(*tt.goodTillAt)
			}

			resp, err := svc.PlaceOrder(context.Background(), req)
			if err != nil {
				t.Fatalf("PlaceOrder: %v", err)
			}
			if resp.GetAttemptStatus() != attemptStatusRecovered || len(repo.orders) != 1 || len(repo.fills) != 1 || len(repo.events) != 1 {
				t.Fatalf("response=%+v orders=%+v fills=%+v events=%+v", resp, repo.orders, repo.fills, repo.events)
			}
			order, fill, event := repo.orders[0], repo.fills[0], repo.events[0]
			if order.CumulativeQuoteQtyDecimal != "499.99" || order.AvgPriceDecimal != "2499.95" ||
				fill.QuoteQtyDecimal != "499.99" || fill.FillPriceDecimal != "2500" || fill.FeeDecimal != "0.08" ||
				fill.FeeAsset != "USDT" || fill.ExchangeTradeID != "7001" || !fill.Time.Equal(tradeTime) || !event.OccurredAt.Equal(tradeTime) {
				t.Fatalf("exact authority changed: order=%+v fill=%+v event=%+v", order, fill, event)
			}
			if mock.Count("POST", tt.wantPath) != 1 || mock.Count("GET", tt.wantPath) != 1 {
				t.Fatalf("order calls POST=%d GET=%d, want one placement and one snapshot", mock.Count("POST", tt.wantPath), mock.Count("GET", tt.wantPath))
			}
		})
	}
}

func TestPlaceOrderBacktestUsesMarketTimeAsExecutionEventTime(t *testing.T) {
	meta := testOrderMeta(environmentBacktest)
	marketTime := time.Date(2026, 6, 1, 0, 43, 0, 0, time.UTC)
	exchangeWallTime := marketTime.Add(24 * time.Hour)
	result := executor.OrderResult{
		ExchangeOrderID: "ex-order-1",
		ClientOrderID:   exchangeEchoClientOrderID,
		Symbol:          "BTCUSDT",
		Side:            "BUY",
		Status:          "FILLED",
		OrigQtyDecimal:  "0.1", ExecutedQtyDecimal: "0.1", RemainingQtyDecimal: "0",
		AvgPriceDecimal: "50025", CumulativeQuoteQtyDecimal: "5002.5",
		Fills: []executor.FillResult{{
			ExchangeTradeID: "trade-1", ExchangeOrderID: "ex-order-1", Symbol: "BTCUSDT", QtyDecimal: "0.1", FillPriceDecimal: "50025", FeeDecimal: "2.001",
			QuoteQtyDecimal: "5002.5", FeeAsset: "USDT",
			TradeTime: exchangeWallTime,
		}},
	}
	svc, repo := newTestSvc(meta, nil, result, nil)

	req := testPlaceOrderRequest()
	req.Symbol = "BTCUSDT"
	req.QtyDecimal = "0.1"
	req.MarkPriceDecimal = "50000"
	req.MarketTime = timestamppb.New(marketTime)

	if _, err := svc.PlaceOrder(context.Background(), req); err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if !repo.intents[0].Time.Equal(marketTime) {
		t.Fatalf("intent time = %s, want %s", repo.intents[0].Time, marketTime)
	}
	if !repo.orders[0].Time.Equal(marketTime) {
		t.Fatalf("order time = %s, want %s", repo.orders[0].Time, marketTime)
	}
	if !repo.fills[0].Time.Equal(marketTime) {
		t.Fatalf("fill time = %s, want %s", repo.fills[0].Time, marketTime)
	}
	if !repo.events[0].OccurredAt.Equal(marketTime) || !repo.events[0].FillDelta.TradeTime.Equal(marketTime) {
		t.Fatalf("lifecycle time = occurred:%s trade:%s, want %s",
			repo.events[0].OccurredAt, repo.events[0].FillDelta.TradeTime, marketTime)
	}
}

func TestPlaceOrder_fillPendingRecoversWithoutPersistingIncompleteAuthority(t *testing.T) {
	meta := testOrderMeta(environmentDemo)
	result := executor.OrderResult{
		ExchangeOrderID: "ex-order-missing-fee",
		ClientOrderID:   exchangeEchoClientOrderID,
		Symbol:          "ETHUSDT",
		Side:            "BUY",
		Status:          "FILLED",
		OrigQtyDecimal:  "0.5", ExecutedQtyDecimal: "0.5", RemainingQtyDecimal: "0",
		AvgPriceDecimal: "2400", CumulativeQuoteQtyDecimal: "1200",
		ErrorMessage: "binance trade fee data not available after confirmed execution",
		FillPending:  true,
		Fills: []executor.FillResult{{
			ExchangeTradeID: "fabricated-fill", QtyDecimal: "0.5", FillPriceDecimal: "2400",
			QuoteQtyDecimal: "1200", FeeDecimal: "0.1", FeeAsset: "USDT",
		}},
	}
	router := &stubRouterExec{result: result, resolveResult: result}
	repo := &stubRepo{}
	svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, router, repo)

	req := testPlaceOrderRequest()
	req.QtyDecimal = "0.5"
	req.MarkPriceDecimal = "2400"
	req.StrategyId = 9
	req.SessionId = "sess-1"
	req.IntentId = "intent-missing-fee"
	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetAttemptStatus() != attemptStatusRecovering {
		t.Fatalf("attempt_status = %q, want %s", resp.GetAttemptStatus(), attemptStatusRecovering)
	}
	if router.resolveCalls != 1 {
		t.Fatalf("immediate recovery calls = %d, want 1", router.resolveCalls)
	}
	if len(repo.orders) != 0 || len(repo.fills) != 0 || len(repo.events) != 0 || resp.GetOrder() != nil || len(resp.GetFillDeltas()) != 0 {
		t.Fatalf("pending facts became authority: orders=%+v fills=%+v events=%+v response=%+v", repo.orders, repo.fills, repo.events, resp)
	}
	if len(repo.attempts) != 1 || repo.attempts[0].ExchangeOrderID != "ex-order-missing-fee" ||
		repo.attempts[0].Status != attemptStatusRecovering || repo.attempts[0].RecoveryError == "" {
		t.Fatalf("pending attempt lost recovery identity/status: %+v", repo.attempts)
	}
	if repo.attempts[0].RecoveryStartedAt == nil || repo.attempts[0].NextRecoveryAt == nil ||
		repo.attempts[0].RecoveryDeadlineAt == nil || repo.attempts[0].RecoveryAttempts != 1 {
		t.Fatalf("pending attempt lacks durable retry schedule: %+v", repo.attempts[0])
	}
}

func TestBuildPersistedExecutionSetsRecoveryDeadlineForPartialOrder(t *testing.T) {
	meta := testOrderMeta(environmentDemo)
	attempt := repository.OrderAttempt{
		AttemptID:           "attempt-partial",
		IntentID:            "intent-partial",
		PortfolioID:         1,
		VenueID:             meta.VenueID,
		UserID:              meta.UserID,
		StrategyID:          9,
		SessionID:           "sess-partial",
		Environment:         environmentDemo,
		Exchange:            int32(domain.ExchangeBinance),
		Market:              int32(domain.MarketPerpetualFutures),
		PositionSide:        0,
		Symbol:              "ETHUSDT",
		Side:                "BUY",
		RequestedQtyDecimal: "0.5",
		ClientOrderID:       "client-partial",
		ExchangeOrderID:     "ex-partial",
	}
	eventTime := time.Date(2026, 6, 7, 12, 0, 0, 0, time.UTC)
	order, _, err := buildPersistedExecution(attempt, 9, "sess-partial", int32(domain.MarketPerpetualFutures), executor.OrderResult{
		ExchangeOrderID: "ex-partial",
		ClientOrderID:   "client-partial",
		Symbol:          "ETHUSDT",
		Side:            "BUY",
		Status:          "PARTIALLY_FILLED",
		OrigQtyDecimal:  "0.5", ExecutedQtyDecimal: "0.2", RemainingQtyDecimal: "0.3",
		AvgPriceDecimal: "3000", CumulativeQuoteQtyDecimal: "600",
		Fills: []executor.FillResult{{
			ExchangeTradeID: "trade-partial", ExchangeOrderID: "ex-partial", Symbol: "ETHUSDT", QtyDecimal: "0.2", FillPriceDecimal: "3000",
			QuoteQtyDecimal: "600", FeeDecimal: "0",
			TradeTime: eventTime,
		}},
	}, eventTime)
	if err != nil {
		t.Fatalf("buildPersistedExecution: %v", err)
	}

	if order.RecoveryStatus != "PARTIALLY_FILLED" {
		t.Fatalf("recovery_status = %q, want PARTIALLY_FILLED", order.RecoveryStatus)
	}
	if order.RecoveryStartedAt == nil || !order.RecoveryStartedAt.Equal(eventTime) {
		t.Fatalf("recovery_started_at = %v, want %s", order.RecoveryStartedAt, eventTime)
	}
	if order.NextCheckAt == nil || order.NextCheckAt.Before(eventTime) || !order.NextCheckAt.Before(eventTime.Add(time.Minute)) {
		t.Fatalf("next_check_at = %v, want shortly after %s", order.NextCheckAt, eventTime)
	}
	wantDeadline := eventTime.Add(14 * 24 * time.Hour)
	if order.RecoveryDeadlineAt == nil || !order.RecoveryDeadlineAt.Equal(wantDeadline) {
		t.Fatalf("recovery_deadline_at = %v, want %s", order.RecoveryDeadlineAt, wantDeadline)
	}
}

func TestPlaceOrder_failedMetaLookup(t *testing.T) {
	svc, _ := newTestSvc(portfoliometa.Meta{}, fmt.Errorf("portfolio not found"), executor.OrderResult{}, nil)
	req := testPlaceOrderRequest()
	req.PortfolioId = 99
	req.Symbol = "BTCUSDT"
	req.MarkPriceDecimal = "50000"
	_, err := svc.PlaceOrder(context.Background(), req)
	if err == nil {
		t.Fatal("expected error")
	}
	if s, _ := status.FromError(err); s.Code() != codes.Unknown {
		t.Errorf("want Unknown, got %v", s.Code())
	}
}

func TestPlaceOrder_failedAttemptDoesNotCreateOrderOrFill(t *testing.T) {
	meta := testOrderMeta(environmentLive)
	meta.UserID = 55
	result := executor.OrderResult{Status: "FAILED", ErrorMessage: "exchange error"}
	svc, repo := newTestSvc(meta, nil, result, nil)

	req := testPlaceOrderRequest()
	req.Side = "SELL"
	req.MarkPriceDecimal = "3000"
	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected gRPC error: %v", err)
	}
	if resp.GetAttemptStatus() != "FAILED" {
		t.Fatalf("attempt_status = %q, want FAILED", resp.GetAttemptStatus())
	}
	if resp.GetOrder() != nil {
		t.Fatal("failed attempt must not create order")
	}
	if got := len(resp.GetFillDeltas()); got != 0 {
		t.Fatalf("fill_deltas = %d, want 0", got)
	}
	if len(repo.attempts) != 1 || len(repo.orders) != 0 || len(repo.fills) != 0 {
		t.Fatalf("persisted counts attempts=%d orders=%d fills=%d", len(repo.attempts), len(repo.orders), len(repo.fills))
	}
}

func TestPlaceOrderResponseAndLifecycleUseCanonicalMarkSelectedByFinalize(t *testing.T) {
	canonical := serviceExecutionMark("2499", 1)
	for _, tc := range []struct {
		name     string
		incoming *lifecycle.ExecutionMark
	}{
		{name: "distinct valid", incoming: serviceExecutionMark("2501", 2)},
		{name: "missing", incoming: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := executor.OrderResult{
				ExchangeOrderID: "canonical-order-1", ClientOrderID: exchangeEchoClientOrderID,
				Symbol: "ETHUSDT", Side: "BUY", Status: "FILLED",
				OrigQtyDecimal: "1", ExecutedQtyDecimal: "1", RemainingQtyDecimal: "0",
				AvgPriceDecimal: "2500", CumulativeQuoteQtyDecimal: "2500",
				Fills: []executor.FillResult{{
					ExchangeTradeID: "canonical-trade-1", ExchangeOrderID: "canonical-order-1", Symbol: "ETHUSDT",
					QtyDecimal: "1", FillPriceDecimal: "2500", FeeDecimal: "1", QuoteQtyDecimal: "2500",
					FeeAsset: "USDT", TradeTime: time.UnixMilli(1700000000000).UTC(), ExecutionMark: tc.incoming,
				}},
			}
			svc, repo := newTestSvc(testOrderMeta(environmentBacktest), nil, result, nil)
			repo.canonicalFinalizeMark = canonical
			resp, err := svc.PlaceOrder(context.Background(), testPlaceOrderRequest())
			if err != nil {
				t.Fatalf("PlaceOrder: %v", err)
			}
			assertServiceCanonicalMark(t, resp.GetFillDeltas(), repo, canonical.PriceDecimal)
		})
	}
}

func TestRecoveryResponseAndLifecycleUseCanonicalMarkSelectedByFinalize(t *testing.T) {
	canonical := serviceExecutionMark("2398", 1)
	for _, tc := range []struct {
		name     string
		incoming *lifecycle.ExecutionMark
	}{
		{name: "distinct valid", incoming: serviceExecutionMark("2401", 2)},
		{name: "missing", incoming: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := completeRecoveryResult()
			result.Fills[0].ExecutionMark = tc.incoming
			attempt := dueRecoveringAttempt(time.Now().UTC())
			repo := &stubRepo{attempts: []repository.OrderAttempt{attempt}, canonicalFinalizeMark: canonical}
			router := &stubRouterExec{resolveResult: result}
			svc := NewOrderGRPCService(&rotatingMetaGetter{persisted: testOrderMeta(environmentDemo)}, router, repo)
			resp, err := svc.ResolveOrderAttempt(context.Background(), &orderv1.ResolveOrderAttemptRequest{
				PortfolioId: attempt.PortfolioID,
				AttemptId:   attempt.AttemptID,
			})
			if err != nil {
				t.Fatalf("ResolveOrderAttempt: %v", err)
			}
			assertServiceCanonicalMark(t, resp.GetFillDeltas(), repo, canonical.PriceDecimal)
		})
	}
}

func serviceExecutionMark(price string, offset int) *lifecycle.ExecutionMark {
	observed := time.Date(2026, 9, 5, 12, 0, offset, 0, time.UTC)
	return &lifecycle.ExecutionMark{
		PriceDecimal: price,
		ObservedAt:   observed,
		ReceivedAt:   observed.Add(time.Millisecond),
		Source:       "binance_mark_price_stream_1s",
	}
}

func assertServiceCanonicalMark(t *testing.T, fills []*orderv1.OrderFillEntry, repo *stubRepo, wantPrice string) {
	t.Helper()
	if len(fills) != 1 || fills[0].GetExecutionMark().GetPriceDecimal() != wantPrice {
		t.Fatalf("immediate response fills = %+v, want canonical mark %s", fills, wantPrice)
	}
	if len(repo.fills) != 1 || repo.fills[0].ExecutionMark == nil || repo.fills[0].ExecutionMark.PriceDecimal != wantPrice {
		t.Fatalf("finalized fills = %+v, want canonical mark %s", repo.fills, wantPrice)
	}
	if len(repo.events) != 1 || repo.events[0].FillDelta.ExecutionMark == nil || repo.events[0].FillDelta.ExecutionMark.PriceDecimal != wantPrice {
		t.Fatalf("emitted lifecycle events = %+v, want canonical mark %s", repo.events, wantPrice)
	}
}

func TestPlaceOrderFinalizeFailureAfterExchangeAcceptRetainsIdentityAndSchedulesRecovery(t *testing.T) {
	meta := testOrderMeta(environmentBacktest)
	result := executor.OrderResult{
		ExchangeOrderID: "ex-order-1",
		ClientOrderID:   exchangeEchoClientOrderID,
		Symbol:          "BTCUSDT",
		Side:            "BUY",
		Status:          "FILLED",
		OrigQtyDecimal:  "0.1", ExecutedQtyDecimal: "0.1", RemainingQtyDecimal: "0",
		AvgPriceDecimal: "50025", CumulativeQuoteQtyDecimal: "5002.5",
		Fills: []executor.FillResult{{
			ExchangeTradeID: "trade-1", ExchangeOrderID: "ex-order-1", Symbol: "BTCUSDT",
			QtyDecimal: "0.1", FillPriceDecimal: "50025", FeeDecimal: "2.001",
			QuoteQtyDecimal: "5002.5", FeeAsset: "USDT", TradeTime: time.UnixMilli(1700000000008).UTC(),
		}},
	}
	svc, repo := newTestSvc(meta, nil, result, nil)
	repo.finalizeErrs = []error{fmt.Errorf("accepted transaction failed")}
	router := svc.routerExec.(*stubRouterExec)
	router.resolveErr = context.DeadlineExceeded

	req := testPlaceOrderRequest()
	req.Symbol = "BTCUSDT"
	req.QtyDecimal = "0.1"
	req.MarkPriceDecimal = "50000"
	req.StrategyId = 9
	req.SessionId = "sess-1"
	req.IntentId = "intent-1"
	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil || resp.GetAttemptStatus() != attemptStatusRecovering {
		t.Fatalf("response=%+v err=%v, want durable recovering state", resp, err)
	}
	if len(repo.attempts) != 1 || repo.attempts[0].ExchangeOrderID != "ex-order-1" || repo.attempts[0].OrderID != "" || repo.attempts[0].Status != attemptStatusRecovering {
		t.Fatalf("attempt lost accepted identity or recovery eligibility: %+v", repo.attempts)
	}
	if router.resolveCalls != 1 || router.lastResolve.ExchangeOrderID != "ex-order-1" {
		t.Fatalf("recovery request=%+v calls=%d, want trusted accepted exchange id", router.lastResolve, router.resolveCalls)
	}
}

func TestPlaceOrderFillPendingWithoutExchangeIDRecoversByClientID(t *testing.T) {
	meta := testOrderMeta(environmentDemo)
	router := &stubRouterExec{
		result:     executor.OrderResult{ClientOrderID: exchangeEchoClientOrderID, FillPending: true, ErrorMessage: "exchange id pending"},
		resolveErr: context.DeadlineExceeded,
	}
	repo := &stubRepo{}
	svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, router, repo)
	req := testPlaceOrderRequest()
	req.Symbol, req.QtyDecimal, req.MarkPriceDecimal = "BTCUSDT", "0.1", "50000"

	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil || resp.GetAttemptStatus() != attemptStatusRecovering {
		t.Fatalf("response=%+v err=%v, want client-id recovery pending", resp, err)
	}
	if router.resolveCalls != 1 || router.lastResolve.ExchangeOrderID != "" || router.lastResolve.ClientOrderID == "" {
		t.Fatalf("resolve request=%+v calls=%d, want client id without fabricated exchange id", router.lastResolve, router.resolveCalls)
	}
	if len(repo.attempts) != 1 || repo.attempts[0].ExchangeOrderID != "" || repo.attempts[0].Status != attemptStatusRecovering {
		t.Fatalf("persisted attempt=%+v, want recoverable client-id identity", repo.attempts)
	}
}

func TestPlaceOrderDoesNotAdoptPendingExchangeIDUntilRawOrderIdentityValidates(t *testing.T) {
	meta := testOrderMeta(environmentDemo)
	router := &stubRouterExec{
		result: executor.OrderResult{
			ExchangeOrderID: "untrusted-id", ClientOrderID: exchangeEchoClientOrderID,
			Symbol: "ETHUSDT", Side: "BUY", Status: "NEW", OrigQtyDecimal: "0.1",
			ExecutedQtyDecimal: "0", RemainingQtyDecimal: "0.1", AvgPriceDecimal: "0",
			CumulativeQuoteQtyDecimal: "0", FillPending: true,
		},
		resolveErr: context.DeadlineExceeded,
	}
	repo := &stubRepo{}
	svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, router, repo)
	req := testPlaceOrderRequest()
	req.Symbol, req.QtyDecimal, req.MarkPriceDecimal = "BTCUSDT", "0.1", "50000"

	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil || resp.GetAttemptStatus() != attemptStatusRecovering {
		t.Fatalf("response=%+v err=%v, want recovery pending", resp, err)
	}
	if router.lastResolve.ExchangeOrderID != "" || len(repo.attempts) != 1 || repo.attempts[0].ExchangeOrderID != "" {
		t.Fatalf("invalid raw identity was adopted: request=%+v attempts=%+v", router.lastResolve, repo.attempts)
	}
}

func TestResolveAttemptNeverOverwritesTrustedExchangeOrderID(t *testing.T) {
	meta := testOrderMeta(environmentDemo)
	router := &stubRouterExec{resolveResult: executor.OrderResult{
		ExchangeOrderID: "different-id", ClientOrderID: "client-trusted", Symbol: "BTCUSDT", Side: "BUY",
		Status: "NEW", OrigQtyDecimal: "0.1", ExecutedQtyDecimal: "0", RemainingQtyDecimal: "0.1",
		AvgPriceDecimal: "0", CumulativeQuoteQtyDecimal: "0", FillPending: true,
	}}
	repo := &stubRepo{attempts: []repository.OrderAttempt{{
		AttemptID: "attempt-trusted", IntentID: "intent-trusted", PortfolioID: meta.PortfolioID,
		VenueID: meta.VenueID, UserID: meta.UserID, Environment: meta.Environment, Exchange: meta.Exchange, Market: meta.Market,
		Symbol: "BTCUSDT", Side: "BUY", RequestedQtyDecimal: "0.1", ClientOrderID: "client-trusted",
		ExchangeOrderID: "trusted-id", Status: attemptStatusRecovering,
	}}}
	svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, router, repo)
	attempt := repo.attempts[0]

	resp, err := svc.resolveAttemptAt(context.Background(), meta, attempt, 9, "sess-trusted", attempt.Market, time.Now().UTC())
	if err != nil || resp.GetAttemptStatus() != attemptStatusRecovering {
		t.Fatalf("response=%+v err=%v", resp, err)
	}
	if repo.attempts[0].ExchangeOrderID != "trusted-id" || router.lastResolve.ExchangeOrderID != "trusted-id" {
		t.Fatalf("trusted exchange id overwritten: request=%+v attempt=%+v", router.lastResolve, repo.attempts[0])
	}
}

func TestPlaceOrder_executeErrorResolvesRecoveredOrder(t *testing.T) {
	meta := testOrderMeta(environmentDemo)
	svc, repo := newTestSvc(meta, nil, executor.OrderResult{}, fmt.Errorf("rpc timeout"))
	router := svc.routerExec.(*stubRouterExec)
	router.resolveResult = executor.OrderResult{
		ExchangeOrderID: "ex-order-2",
		ClientOrderID:   exchangeEchoClientOrderID,
		Symbol:          "BTCUSDT",
		Side:            "BUY",
		Status:          "FILLED",
		OrigQtyDecimal:  "0.1", ExecutedQtyDecimal: "0.1", RemainingQtyDecimal: "0",
		AvgPriceDecimal: "50024.8", CumulativeQuoteQtyDecimal: "5002.48",
		Fills: []executor.FillResult{{
			ExchangeTradeID:  "trade-1",
			ExchangeOrderID:  "ex-order-2",
			Symbol:           "BTCUSDT",
			QtyDecimal:       "0.1",
			FillPriceDecimal: "50025",
			FeeDecimal:       "1.2",
			QuoteQtyDecimal:  "5002.48",
			FeeAsset:         "USDT",
			TradeTime:        time.UnixMilli(1700000000009).UTC(),
		}},
	}

	req := testPlaceOrderRequest()
	req.Symbol = "BTCUSDT"
	req.QtyDecimal = "0.1"
	req.MarkPriceDecimal = "50000"
	req.StrategyId = 9
	req.SessionId = "sess-1"
	req.IntentId = "intent-1"
	resp, err := svc.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetAttemptStatus() != attemptStatusRecovered {
		t.Fatalf("attempt_status = %q, want %s", resp.GetAttemptStatus(), attemptStatusRecovered)
	}
	if resp.GetOrder() == nil || resp.GetOrder().GetExchangeOrderId() != "ex-order-2" {
		t.Fatalf("expected recovered order, got %+v", resp.GetOrder())
	}
	if len(repo.orders) != 1 || len(repo.fills) != 1 {
		t.Fatalf("persisted counts orders=%d fills=%d", len(repo.orders), len(repo.fills))
	}
	if repo.orders[0].CumulativeQuoteQtyDecimal != "5002.48" || repo.fills[0].QuoteQtyDecimal != "5002.48" || repo.fills[0].FeeAsset != "USDT" {
		t.Fatalf("recovered raw order/trade facts changed before persistence: order=%+v fill=%+v", repo.orders[0], repo.fills[0])
	}
}

func TestPlaceOrderRecoveryDoesNotPersistInconsistentRawFacts(t *testing.T) {
	valid := func() executor.OrderResult {
		return executor.OrderResult{
			ExchangeOrderID: "ex-order-expected", ClientOrderID: exchangeEchoClientOrderID,
			Symbol: "BTCUSDT", Side: "BUY", Status: "FILLED",
			OrigQtyDecimal: "0.1", ExecutedQtyDecimal: "0.1", RemainingQtyDecimal: "0",
			AvgPriceDecimal: "50024.8", CumulativeQuoteQtyDecimal: "5002.48",
			Fills: []executor.FillResult{{
				ExchangeTradeID: "trade-expected", ExchangeOrderID: "ex-order-expected", Symbol: "BTCUSDT",
				QtyDecimal: "0.1", FillPriceDecimal: "50025", QuoteQtyDecimal: "5002.48",
				FeeDecimal: "1.2", FeeAsset: "USDT", TradeTime: time.UnixMilli(1700000000010).UTC(),
			}},
		}
	}
	tests := []struct {
		name   string
		mutate func(*executor.OrderResult)
	}{
		{name: "missing order id", mutate: func(got *executor.OrderResult) { got.ExchangeOrderID = "" }},
		{name: "mismatched order id", mutate: func(got *executor.OrderResult) { got.ExchangeOrderID = "other-order" }},
		{name: "missing client id", mutate: func(got *executor.OrderResult) { got.ClientOrderID = "" }},
		{name: "mismatched client id", mutate: func(got *executor.OrderResult) { got.ClientOrderID = "other-client" }},
		{name: "missing symbol", mutate: func(got *executor.OrderResult) { got.Symbol = "" }},
		{name: "mismatched symbol", mutate: func(got *executor.OrderResult) { got.Symbol = "ETHUSDT" }},
		{name: "missing side", mutate: func(got *executor.OrderResult) { got.Side = "" }},
		{name: "mismatched side", mutate: func(got *executor.OrderResult) { got.Side = "SELL" }},
		{name: "mismatched original quantity", mutate: func(got *executor.OrderResult) { got.OrigQtyDecimal = "0.2" }},
		{name: "missing status", mutate: func(got *executor.OrderResult) { got.Status = "" }},
		{name: "unsupported status", mutate: func(got *executor.OrderResult) { got.Status = "MYSTERY" }},
		{name: "missing fill order id", mutate: func(got *executor.OrderResult) { got.Fills[0].ExchangeOrderID = "" }},
		{name: "mismatched fill order id", mutate: func(got *executor.OrderResult) { got.Fills[0].ExchangeOrderID = "other-order" }},
		{name: "missing fill symbol", mutate: func(got *executor.OrderResult) { got.Fills[0].Symbol = "" }},
		{name: "mismatched fill symbol", mutate: func(got *executor.OrderResult) { got.Fills[0].Symbol = "ETHUSDT" }},
		{name: "missing fill time", mutate: func(got *executor.OrderResult) { got.Fills[0].TradeTime = time.Time{} }},
		{name: "duplicate trade id", mutate: func(got *executor.OrderResult) { got.Fills = append(got.Fills, got.Fills[0]) }},
		{name: "inconsistent raw quote total", mutate: func(got *executor.OrderResult) { got.CumulativeQuoteQtyDecimal = "5002.49" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			initial := valid()
			initial.FillPending, initial.Fills, initial.ErrorMessage = true, nil, "authoritative recovery required"
			resolved := valid()
			tt.mutate(&resolved)
			router := &stubRouterExec{result: initial, resolveResult: resolved}
			repo := &stubRepo{}
			svc := NewOrderGRPCService(&stubMetaGetter{meta: testOrderMeta(environmentDemo)}, router, repo)
			req := testPlaceOrderRequest()
			req.Symbol, req.QtyDecimal, req.MarkPriceDecimal = "BTCUSDT", "0.1", "50000"
			req.StrategyId, req.SessionId, req.IntentId = 9, "sess-1", "intent-inconsistent"
			resp, err := svc.PlaceOrder(context.Background(), req)
			if err != nil {
				t.Fatalf("PlaceOrder: %v", err)
			}
			if resp.GetAttemptStatus() != attemptStatusRecovering || resp.GetOrder() != nil || len(resp.GetFillDeltas()) != 0 || router.resolveCalls != 1 {
				t.Fatalf("incomplete recovery response became authority: response=%+v resolve_calls=%d", resp, router.resolveCalls)
			}
			if len(repo.orders) != 0 || len(repo.fills) != 0 || len(repo.events) != 0 {
				t.Fatalf("incomplete recovery persisted authority: orders=%+v fills=%+v events=%+v", repo.orders, repo.fills, repo.events)
			}
		})
	}
}

func TestResolveOrderAttempt_notFoundReturnsFailed(t *testing.T) {
	meta := testOrderMeta(environmentDemo)
	svc, _ := newTestSvc(meta, nil, executor.OrderResult{}, nil)

	resp, err := svc.ResolveOrderAttempt(context.Background(), &orderv1.ResolveOrderAttemptRequest{
		PortfolioId: 1,
		IntentId:    "missing-intent",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetAttemptStatus() != attemptStatusFailed {
		t.Fatalf("attempt_status = %q, want %s", resp.GetAttemptStatus(), attemptStatusFailed)
	}
	if resp.GetAttemptId() != "" {
		t.Fatalf("attempt_id = %q, want absent identity when no attempt exists", resp.GetAttemptId())
	}
}

func TestResolveOrderAttempt_riskRejectedIsTerminal(t *testing.T) {
	meta := testOrderMeta(environmentDemo)
	svc, repo := newTestSvc(meta, nil, executor.OrderResult{}, nil)
	router := svc.routerExec.(*stubRouterExec)
	repo.attempts = append(repo.attempts, repository.OrderAttempt{
		IntentID:        "intent-risk",
		AttemptID:       "attempt-risk",
		PortfolioID:     1,
		UserID:          7,
		VenueID:         10,
		StrategyID:      9,
		SessionID:       "sess-risk",
		ClientOrderID:   "coid-risk",
		Exchange:        int32(domain.ExchangeBinance),
		Market:          int32(domain.MarketPerpetualFutures),
		Environment:     environmentDemo,
		Symbol:          "BTCUSDT",
		Status:          attemptStatusRiskRejected,
		ErrorMessage:    "route has pending execution",
		RiskStatus:      "REJECT",
		RiskReasonsJSON: `[{"code":"ROUTE_PENDING_EXECUTION","message":"route has pending execution"}]`,
	})

	resp, err := svc.ResolveOrderAttempt(context.Background(), &orderv1.ResolveOrderAttemptRequest{
		PortfolioId: 1,
		IntentId:    "intent-risk",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetAttemptStatus() != attemptStatusRiskRejected {
		t.Fatalf("attempt_status = %q, want %s", resp.GetAttemptStatus(), attemptStatusRiskRejected)
	}
	if resp.GetErrorMessage() != "route has pending execution" {
		t.Fatalf("error_message = %q", resp.GetErrorMessage())
	}
	if router.resolveCalls != 0 {
		t.Fatalf("router resolve calls = %d, want 0", router.resolveCalls)
	}
}

func TestResolveOrderAttemptUsesPersistedVenueAfterActiveRouteRotation(t *testing.T) {
	persisted := testOrderMeta(environmentDemo)
	persisted.VenueID = 10
	active := persisted
	active.VenueID = 20
	getter := &rotatingMetaGetter{active: active, persisted: persisted}
	repo := &stubRepo{attempts: []repository.OrderAttempt{dueRecoveringAttempt(time.Now().UTC())}}
	router := &stubRouterExec{resolveResult: completeRecoveryResult()}
	svc := NewOrderGRPCService(getter, router, repo)

	resp, err := svc.ResolveOrderAttempt(context.Background(), &orderv1.ResolveOrderAttemptRequest{
		PortfolioId: 1,
		AttemptId:   "attempt-91",
	})
	if err != nil {
		t.Fatalf("ResolveOrderAttempt: %v", err)
	}
	if resp.GetAttemptStatus() != attemptStatusRecovered {
		t.Fatalf("attempt_status = %q, want %q", resp.GetAttemptStatus(), attemptStatusRecovered)
	}
	if getter.activeCalls != 0 || getter.persistedCalls != 1 {
		t.Fatalf("metadata calls active=%d persisted=%d, want 0/1", getter.activeCalls, getter.persistedCalls)
	}
}

func TestResolveOrderAttemptRejectsPersistedOwnerMismatchBeforeAdapter(t *testing.T) {
	attempt := dueRecoveringAttempt(time.Now().UTC())
	persisted := testOrderMeta(environmentDemo)
	persisted.UserID = attempt.UserID + 1
	repo := &stubRepo{attempts: []repository.OrderAttempt{attempt}}
	router := &stubRouterExec{resolveResult: completeRecoveryResult()}
	svc := NewOrderGRPCService(&rotatingMetaGetter{persisted: persisted}, router, repo)

	resp, err := svc.ResolveOrderAttempt(context.Background(), &orderv1.ResolveOrderAttemptRequest{
		PortfolioId: attempt.PortfolioID,
		AttemptId:   attempt.AttemptID,
	})
	if err == nil || resp != nil {
		t.Fatalf("resp=%+v err=%v, want persisted owner mismatch rejection", resp, err)
	}
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("code = %v, want FailedPrecondition", status.Code(err))
	}
	if router.resolveCalls != 0 || repo.finalizeCalls != 0 || len(repo.orders) != 0 || len(repo.fills) != 0 {
		t.Fatalf("owner mismatch side effects: resolve=%d finalize=%d orders=%+v fills=%+v", router.resolveCalls, repo.finalizeCalls, repo.orders, repo.fills)
	}
}

func TestResolveOrderAttemptRecoveryFailedIsIdempotentTerminal(t *testing.T) {
	attempt := dueRecoveringAttempt(time.Now().UTC())
	attempt.Status = attemptStatusRecoveryFailed
	repo := &stubRepo{attempts: []repository.OrderAttempt{attempt}}
	getter := &rotatingMetaGetter{active: testOrderMeta(environmentDemo), persisted: testOrderMeta(environmentDemo)}
	router := &stubRouterExec{}
	pub := &recordingNotificationPublisher{}
	svc := NewOrderGRPCService(getter, router, repo, pub)

	resp, err := svc.ResolveOrderAttempt(context.Background(), &orderv1.ResolveOrderAttemptRequest{PortfolioId: 1, AttemptId: attempt.AttemptID})
	if err != nil {
		t.Fatalf("ResolveOrderAttempt: %v", err)
	}
	if resp.GetAttemptStatus() != attemptStatusRecoveryFailed || getter.activeCalls != 0 || getter.persistedCalls != 0 ||
		router.resolveCalls != 0 || repo.finalizeCalls != 0 || len(pub.events) != 0 {
		t.Fatalf("terminal requery caused side effects: resp=%+v getter=%+v router=%+v finalize=%d notifications=%+v", resp, getter, router, repo.finalizeCalls, pub.events)
	}
}

func TestResolveOrderAttemptDoesNotClaimRecoveryWhenSchedulePersistenceFails(t *testing.T) {
	tests := []struct {
		name         string
		finalizeErrs []error
		resolveErr   error
		wantCalls    int
	}{
		{name: "initial schedule", finalizeErrs: []error{errors.New("schedule write failed")}, wantCalls: 0},
		{name: "retry schedule", finalizeErrs: []error{nil, errors.New("retry write failed")}, resolveErr: errors.New("REST unavailable"), wantCalls: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			attempt := dueRecoveringAttempt(time.Now().UTC())
			repo := &stubRepo{attempts: []repository.OrderAttempt{attempt}, finalizeErrs: tt.finalizeErrs}
			router := &stubRouterExec{resolveErr: tt.resolveErr}
			pub := &recordingNotificationPublisher{}
			svc := NewOrderGRPCService(&stubMetaGetter{meta: testOrderMeta(environmentDemo)}, router, repo, pub)
			resp, err := svc.ResolveOrderAttempt(context.Background(), &orderv1.ResolveOrderAttemptRequest{PortfolioId: 1, AttemptId: attempt.AttemptID})
			if err == nil || resp != nil {
				t.Fatalf("resp=%+v err=%v, want explicit persistence error", resp, err)
			}
			if router.resolveCalls != tt.wantCalls || len(pub.events) != 0 || len(repo.orders) != 0 || len(repo.fills) != 0 {
				t.Fatalf("persistence failure side effects resolve=%d notifications=%+v orders=%+v fills=%+v", router.resolveCalls, pub.events, repo.orders, repo.fills)
			}
		})
	}
}

func TestQueryOrderAttempts_requiresUserID(t *testing.T) {
	svc, _ := newTestSvc(portfoliometa.Meta{}, nil, executor.OrderResult{}, nil)
	_, err := svc.QueryOrderAttempts(context.Background(), &orderv1.QueryOrderAttemptsRequest{})
	if err == nil {
		t.Fatal("expected error")
	}
	if s, _ := status.FromError(err); s.Code() != codes.InvalidArgument {
		t.Errorf("want InvalidArgument, got %v", s.Code())
	}
}

func TestQueryOrderAttemptsAndOrdersAndFills(t *testing.T) {
	svc, repo := newTestSvc(portfoliometa.Meta{}, nil, executor.OrderResult{}, nil)
	goodTillDate := time.Unix(1893456000, 0).UTC()
	nextCheckAt := time.Unix(1893456060, 0).UTC()
	recoveryDeadlineAt := time.Unix(1894665600, 0).UTC()
	forceClosedAt := time.Unix(1894665660, 0).UTC()
	repo.attempts = append(repo.attempts, repository.OrderAttempt{
		AttemptID:       "a1",
		IntentID:        "i1",
		Status:          "RISK_REJECTED",
		PostOnly:        true,
		GoodTillDate:    &goodTillDate,
		ReduceOnly:      true,
		RiskStatus:      "REJECT",
		RiskReasonsJSON: `[{"code":"ROUTE_PENDING_EXECUTION"}]`,
	})
	repo.orders = append(repo.orders, repository.Order{
		OrderID:            "o1",
		IntentID:           "i1",
		Status:             "NEW",
		PostOnly:           true,
		GoodTillDate:       &goodTillDate,
		ReduceOnly:         true,
		RecoveryStatus:     "PARTIALLY_FILLED",
		NextCheckAt:        &nextCheckAt,
		RecoveryDeadlineAt: &recoveryDeadlineAt,
		LastRecoveryError:  "trade fee pending",
		ForceClosedAt:      &forceClosedAt,
	})
	repo.fills = append(repo.fills, repository.OrderFill{FillID: "f1", OrderID: "o1", IntentID: "i1"})

	attemptsResp, err := svc.QueryOrderAttempts(context.Background(), &orderv1.QueryOrderAttemptsRequest{UserId: 1, Limit: 10})
	if err != nil {
		t.Fatalf("QueryOrderAttempts err: %v", err)
	}
	if attemptsResp.GetTotal() != 1 || len(attemptsResp.GetAttempts()) != 1 {
		t.Fatalf("attempts total/items = %d/%d", attemptsResp.GetTotal(), len(attemptsResp.GetAttempts()))
	}
	if attemptsResp.GetAttempts()[0].GetRiskStatus() != "REJECT" || !strings.Contains(attemptsResp.GetAttempts()[0].GetRiskReasonsJson(), "ROUTE_PENDING_EXECUTION") {
		t.Fatalf("attempt risk fields = %+v", attemptsResp.GetAttempts()[0])
	}
	attempt := attemptsResp.GetAttempts()[0]
	if !attempt.GetPostOnly() || !attempt.GetReduceOnly() || attempt.GetGoodTillDate().AsTime().Unix() != goodTillDate.Unix() {
		t.Fatalf("attempt order semantics = %+v, want post_only/reduce_only/good_till_date", attempt)
	}

	ordersResp, err := svc.QueryOrders(context.Background(), &orderv1.QueryOrdersRequest{UserId: 1, Limit: 10})
	if err != nil {
		t.Fatalf("QueryOrders err: %v", err)
	}
	if ordersResp.GetTotal() != 1 || len(ordersResp.GetOrders()) != 1 {
		t.Fatalf("orders total/items = %d/%d", ordersResp.GetTotal(), len(ordersResp.GetOrders()))
	}
	order := ordersResp.GetOrders()[0]
	if !order.GetPostOnly() || !order.GetReduceOnly() || order.GetGoodTillDate().AsTime().Unix() != goodTillDate.Unix() {
		t.Fatalf("order semantics = %+v, want post_only/reduce_only/good_till_date", order)
	}
	if order.GetRecoveryStatus() != "PARTIALLY_FILLED" ||
		order.GetNextCheckAt().AsTime().Unix() != nextCheckAt.Unix() ||
		order.GetRecoveryDeadlineAt().AsTime().Unix() != recoveryDeadlineAt.Unix() ||
		order.GetLastRecoveryError() != "trade fee pending" ||
		order.GetForceClosedAt().AsTime().Unix() != forceClosedAt.Unix() {
		t.Fatalf("order recovery fields = %+v", order)
	}

	fillsResp, err := svc.QueryOrderFills(context.Background(), &orderv1.QueryOrderFillsRequest{UserId: 1, Limit: 10})
	if err != nil {
		t.Fatalf("QueryOrderFills err: %v", err)
	}
	if fillsResp.GetTotal() != 1 || len(fillsResp.GetFills()) != 1 {
		t.Fatalf("fills total/items = %d/%d", fillsResp.GetTotal(), len(fillsResp.GetFills()))
	}
}

func TestQueryOrderIntents_requiresUserID(t *testing.T) {
	svc, _ := newTestSvc(portfoliometa.Meta{}, nil, executor.OrderResult{}, nil)
	_, err := svc.QueryOrderIntents(context.Background(), &orderv1.QueryOrderIntentsRequest{})
	if err == nil {
		t.Fatal("expected error")
	}
	if s, _ := status.FromError(err); s.Code() != codes.InvalidArgument {
		t.Errorf("want InvalidArgument, got %v", s.Code())
	}
}

func TestQueryOrderIntents_returnsItemsAndTotal(t *testing.T) {
	svc, repo := newTestSvc(portfoliometa.Meta{}, nil, executor.OrderResult{}, nil)
	goodTillDate := time.Unix(1893456000, 0).UTC()
	repo.intents = append(repo.intents,
		repository.OrderIntent{
			IntentID:            "i1",
			Symbol:              "BTCUSDT",
			Side:                "BUY",
			RequestedQtyDecimal: "1",
			PostOnly:            true,
			GoodTillDate:        &goodTillDate,
			ReduceOnly:          true,
			SessionID:           "sess-1",
			Status:              "REJECTED",
			RejectCode:          "ROUTE_PENDING_EXECUTION",
			RejectMessage:       "route has pending execution",
		},
		repository.OrderIntent{IntentID: "i2", Symbol: "ETHUSDT", Side: "SELL", RequestedQtyDecimal: "2", SessionID: "sess-1"},
	)
	resp, err := svc.QueryOrderIntents(context.Background(), &orderv1.QueryOrderIntentsRequest{UserId: 1, Limit: 10})
	if err != nil {
		t.Fatalf("QueryOrderIntents err: %v", err)
	}
	if resp.GetTotal() != 2 || len(resp.GetIntents()) != 2 {
		t.Fatalf("intents total/items = %d/%d", resp.GetTotal(), len(resp.GetIntents()))
	}
	if resp.GetIntents()[0].GetStatus() != "REJECTED" || resp.GetIntents()[0].GetRejectCode() != "ROUTE_PENDING_EXECUTION" {
		t.Fatalf("intent reject fields = %+v", resp.GetIntents()[0])
	}
	if !resp.GetIntents()[0].GetPostOnly() || !resp.GetIntents()[0].GetReduceOnly() || resp.GetIntents()[0].GetGoodTillDate().AsTime().Unix() != goodTillDate.Unix() {
		t.Fatalf("intent order semantics = %+v, want post_only/reduce_only/good_till_date", resp.GetIntents()[0])
	}
}

func TestQueryOrderAttempts_filtersByIntent(t *testing.T) {
	svc, repo := newTestSvc(portfoliometa.Meta{}, nil, executor.OrderResult{}, nil)
	repo.attempts = append(repo.attempts,
		repository.OrderAttempt{AttemptID: "a1", IntentID: "i1"},
		repository.OrderAttempt{AttemptID: "a2", IntentID: "i1"},
		repository.OrderAttempt{AttemptID: "a3", IntentID: "i2"},
	)
	resp, err := svc.QueryOrderAttempts(context.Background(), &orderv1.QueryOrderAttemptsRequest{UserId: 1, IntentId: "i1", Limit: 10})
	if err != nil {
		t.Fatalf("QueryOrderAttempts err: %v", err)
	}
	if resp.GetTotal() != 2 || len(resp.GetAttempts()) != 2 {
		t.Fatalf("attempts total/items = %d/%d", resp.GetTotal(), len(resp.GetAttempts()))
	}
}

func TestQueryOrders_filtersByAttempt(t *testing.T) {
	svc, repo := newTestSvc(portfoliometa.Meta{}, nil, executor.OrderResult{}, nil)
	repo.orders = append(repo.orders,
		repository.Order{OrderID: "o1", AttemptID: "a1", IntentID: "i1"},
		repository.Order{OrderID: "o2", AttemptID: "a2", IntentID: "i1"},
	)
	resp, err := svc.QueryOrders(context.Background(), &orderv1.QueryOrdersRequest{UserId: 1, AttemptId: "a2", Limit: 10})
	if err != nil {
		t.Fatalf("QueryOrders err: %v", err)
	}
	if resp.GetTotal() != 1 || len(resp.GetOrders()) != 1 || resp.GetOrders()[0].GetOrderId() != "o2" {
		t.Fatalf("orders total=%d items=%d first=%v", resp.GetTotal(), len(resp.GetOrders()), resp.GetOrders())
	}
}

func TestQueryOrderFills_filtersByOrder(t *testing.T) {
	svc, repo := newTestSvc(portfoliometa.Meta{}, nil, executor.OrderResult{}, nil)
	repo.fills = append(repo.fills,
		repository.OrderFill{FillID: "f1", OrderID: "o1", AttemptID: "a1", IntentID: "i1"},
		repository.OrderFill{FillID: "f2", OrderID: "o1", AttemptID: "a1", IntentID: "i1"},
		repository.OrderFill{FillID: "f3", OrderID: "o2", AttemptID: "a2", IntentID: "i1"},
	)
	resp, err := svc.QueryOrderFills(context.Background(), &orderv1.QueryOrderFillsRequest{UserId: 1, OrderId: "o1", Limit: 10})
	if err != nil {
		t.Fatalf("QueryOrderFills err: %v", err)
	}
	if resp.GetTotal() != 2 || len(resp.GetFills()) != 2 {
		t.Fatalf("fills total/items = %d/%d", resp.GetTotal(), len(resp.GetFills()))
	}
}

func TestListOrderLifecycleEventsAfterCursor(t *testing.T) {
	svc, repo := newTestSvc(portfoliometa.Meta{}, nil, executor.OrderResult{}, nil)
	repo.events = append(repo.events,
		lifecycle.Event{EventID: 1, SessionID: "sess-1", EventType: "fill", EventSource: lifecycle.EventSourceRESTRecovery, OrderStatus: "PARTIALLY_FILLED"},
		lifecycle.Event{
			EventID:      2,
			SessionID:    "sess-1",
			Environment:  environmentDemo,
			Exchange:     exchangeBinance,
			Market:       marketPerpetualFutures,
			PositionSide: positionSideBoth,
			Side:         "BUY",
			EventType:    "fill",
			EventSource:  lifecycle.EventSourceWebsocket,
			OrderStatus:  "FILLED",
			FillDelta:    lifecycle.FillDelta{Symbol: "ETHUSDT", QtyDecimal: "0.2", FillPriceDecimal: "3000", FeeDecimal: "0", QuoteQtyDecimal: "600"},
		},
		lifecycle.Event{EventID: 3, SessionID: "other", EventType: "fill", EventSource: lifecycle.EventSourceRESTRecovery},
	)

	resp, err := svc.ListOrderLifecycleEvents(context.Background(), &orderv1.ListOrderLifecycleEventsRequest{
		SessionId:    "sess-1",
		AfterEventId: 1,
		Limit:        10,
	})
	if err != nil {
		t.Fatalf("ListOrderLifecycleEvents err: %v", err)
	}
	if len(resp.GetEvents()) != 1 {
		t.Fatalf("events len = %d, want 1", len(resp.GetEvents()))
	}
	event := resp.GetEvents()[0]
	if event.GetEventId() != 2 || event.GetOrderStatus() != "FILLED" || event.GetFillDelta().GetSymbol() != "ETHUSDT" {
		t.Fatalf("event = %+v, want cursor event 2", event)
	}
	if event.GetEventSource() != lifecycle.EventSourceWebsocket {
		t.Fatalf("event_source = %q, want %s", event.GetEventSource(), lifecycle.EventSourceWebsocket)
	}
	if event.GetEnvironment() != environmentDemo || event.GetExchange() != exchangeBinance ||
		event.GetMarket() != marketPerpetualFutures || event.GetPositionSide() != positionSideBoth || event.GetSide() != "BUY" {
		t.Fatalf("event route facts = %+v, want binance futures BUY", event)
	}
}

func TestEmitLifecycleEventsSkipsAmbiguousRouteFacts(t *testing.T) {
	svc, repo := newTestSvc(portfoliometa.Meta{}, nil, executor.OrderResult{}, nil)
	order := &repository.Order{
		OrderID:            "order-ambiguous",
		ExchangeOrderID:    "exchange-ambiguous",
		Symbol:             "ETHUSDT",
		Status:             "FILLED",
		OrigQtyDecimal:     "0.1",
		ExecutedQtyDecimal: "0.1",
	}
	fills := []repository.OrderFill{{
		FillID:           "fill-ambiguous",
		OrderID:          "order-ambiguous",
		ExchangeOrderID:  "exchange-ambiguous",
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		QtyDecimal:       "0.1",
		FillPriceDecimal: "2500",
		FeeDecimal:       "0",
		QuoteQtyDecimal:  "250",
		Status:           "FILLED",
	}}

	svc.emitLifecycleEvents(context.Background(), order, fills)

	if len(repo.events) != 0 {
		t.Fatalf("events = %+v, want no ambiguous lifecycle event", repo.events)
	}
}

func TestProtoFillCarriesExecutionMark(t *testing.T) {
	observed := time.UnixMilli(1700000000000).UTC()
	received := observed.Add(7 * time.Millisecond)
	got := toProtoFill(repository.OrderFill{
		Time: observed.Add(time.Second), FillID: "fill-1", ExecutionMark: &lifecycle.ExecutionMark{
			PriceDecimal: "806.83070477", ObservedAt: observed, ReceivedAt: received, Source: "binance_mark_price_stream_1s",
		},
	})
	if got.GetExecutionMark() == nil || got.GetExecutionMark().GetPriceDecimal() != "806.83070477" || got.GetExecutionMark().GetObservedAt().AsTime() != observed || got.GetExecutionMark().GetReceivedAt().AsTime() != received || got.GetExecutionMark().GetSource() != "binance_mark_price_stream_1s" {
		t.Fatalf("proto execution mark = %+v", got.GetExecutionMark())
	}
}

func TestEmitLifecycleEventsAllowsPositionSideBoth(t *testing.T) {
	svc, repo := newTestSvc(portfoliometa.Meta{}, nil, executor.OrderResult{}, nil)
	order := &repository.Order{
		OrderID:            "order-1",
		ExchangeOrderID:    "exchange-1",
		ClientOrderID:      "client-1",
		PortfolioID:        1,
		VenueID:            10,
		UserID:             77,
		Environment:        environmentBacktest,
		Exchange:           exchangeBinance,
		Market:             marketPerpetualFutures,
		PositionSide:       positionSideBoth,
		Symbol:             "ETHUSDT",
		Side:               "BUY",
		Status:             "FILLED",
		OrigQtyDecimal:     "0.1",
		ExecutedQtyDecimal: "0.1",
	}
	fills := []repository.OrderFill{{
		FillID:           "fill-1",
		ExchangeTradeID:  "trade-1",
		OrderID:          "order-1",
		ExchangeOrderID:  "exchange-1",
		PortfolioID:      1,
		VenueID:          10,
		UserID:           77,
		Environment:      environmentBacktest,
		Exchange:         exchangeBinance,
		Market:           marketPerpetualFutures,
		PositionSide:     positionSideBoth,
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		QtyDecimal:       "0.1",
		FillPriceDecimal: "2500",
		FeeDecimal:       "0",
		QuoteQtyDecimal:  "250",
		Status:           "FILLED",
	}}

	svc.emitLifecycleEvents(context.Background(), order, fills)

	if len(repo.events) != 1 {
		t.Fatalf("events = %+v, want one valid lifecycle event", repo.events)
	}
	if repo.events[0].PositionSide != positionSideBoth {
		t.Fatalf("position_side = %d, want BOTH/0", repo.events[0].PositionSide)
	}
	if repo.events[0].EventSource != lifecycle.EventSourcePlaceOrder {
		t.Fatalf("event_source = %q, want %s", repo.events[0].EventSource, lifecycle.EventSourcePlaceOrder)
	}
}

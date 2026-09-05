package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/hushine-tech/core-service/gen/orderv1"
	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/capability"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/logger"
	ordermetrics "github.com/hushine-tech/core-service/internal/order"
	"github.com/hushine-tech/core-service/internal/order/executor"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
	ordernotify "github.com/hushine-tech/core-service/internal/order/notification"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
	"github.com/hushine-tech/core-service/internal/order/repository"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
	"github.com/hushine-tech/core-service/internal/order/spotclose"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// MetaGetter fetches portfolio metadata (allows test injection).
type MetaGetter interface {
	Get(ctx context.Context, portfolioID int64, exchange int32, market int32) (portfoliometa.Meta, error)
	GetForVenue(ctx context.Context, portfolioID, venueID int64, exchange, environment, market int32) (portfoliometa.Meta, error)
	ValidateActiveSession(ctx context.Context, meta portfoliometa.Meta, strategyID int64, sessionID string) error
}

// RouterExecutor routes and executes orders (allows test injection).
type RouterExecutor interface {
	Execute(ctx context.Context, req executor.OrderRequest, meta portfoliometa.Meta) (executor.OrderResult, error)
	Resolve(ctx context.Context, req executor.RecoveryRequest, meta portfoliometa.Meta) (executor.OrderResult, error)
}

type SpotClosePlanner interface {
	Close(context.Context, spotclose.Request) (spotclose.Result, error)
}

// OrderGRPCService implements the OrderService gRPC interface.
type OrderGRPCService struct {
	orderv1.UnimplementedOrderServiceServer
	metaGetter         MetaGetter
	routerExec         RouterExecutor
	repo               repository.Repository
	notifier           ordernotify.Publisher
	riskGate           orderrisk.Gate
	spotFactsReader    orderrisk.SpotFactsReader
	spotPolicy         *capability.Policy
	spotClosePlanner   SpotClosePlanner
	spotAdmissionGuard spotclose.AdmissionGuard
}

func (s *OrderGRPCService) SetSpotClosePlanner(planner SpotClosePlanner, guard spotclose.AdmissionGuard) {
	s.spotClosePlanner = planner
	s.spotAdmissionGuard = guard
}

const (
	attemptStatusPending        = "PENDING"
	attemptStatusAccepted       = "ACCEPTED"
	attemptStatusFailed         = "FAILED"
	attemptStatusUnknown        = "UNKNOWN"
	attemptStatusRecovering     = "RECOVERING"
	attemptStatusRecovered      = "RECOVERED"
	attemptStatusRecoveryFailed = "RECOVERY_FAILED"
	attemptStatusRiskRejected   = "RISK_REJECTED"

	defaultOrderRecoveryNextCheckDelay = 5 * time.Second
	defaultOrderRecoveryDeadline       = 14 * 24 * time.Hour

	environmentBacktest = int32(0)
	environmentDemo     = int32(1)
	environmentLive     = int32(2)

	exchangeBinance = int32(1)
	exchangeOKX     = int32(2)

	marketSpot             = int32(1)
	marketPerpetualFutures = int32(2)
	marketDeliveryFutures  = int32(3)

	positionSideBoth  = portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_BOTH
	positionSideLong  = portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_LONG
	positionSideShort = portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_SHORT

	orderTypeMarket = int32(1)
	orderTypeLimit  = int32(2)
)

func NewOrderGRPCService(meta MetaGetter, router RouterExecutor, repo repository.Repository, notifierOpt ...ordernotify.Publisher) *OrderGRPCService {
	var notifier ordernotify.Publisher = ordernotify.NoopPublisher{}
	if len(notifierOpt) > 0 && notifierOpt[0] != nil {
		notifier = notifierOpt[0]
	}
	return &OrderGRPCService{
		metaGetter: meta,
		routerExec: router,
		repo:       repo,
		notifier:   notifier,
		riskGate:   orderrisk.AllowGate{},
		spotPolicy: capability.NewDisabledPolicy(),
	}
}

func (s *OrderGRPCService) SetRiskGate(gate orderrisk.Gate) {
	if gate == nil {
		s.riskGate = orderrisk.AllowGate{}
		return
	}
	s.riskGate = gate
}

func (s *OrderGRPCService) SetSpotFactsReader(reader orderrisk.SpotFactsReader) {
	s.spotFactsReader = reader
}

func (s *OrderGRPCService) SetProductCapabilityPolicy(policy *capability.Policy) {
	if policy == nil {
		s.spotPolicy = capability.NewDisabledPolicy()
		return
	}
	s.spotPolicy = policy
}

func (s *OrderGRPCService) PlaceOrder(ctx context.Context, req *orderv1.PlaceOrderRequest) (*orderv1.PlaceOrderResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	portfolioID := req.GetPortfolioId()
	if portfolioID == 0 {
		return nil, status.Error(codes.InvalidArgument, "portfolio_id is required")
	}
	if req.GetSymbol() == "" {
		return nil, status.Error(codes.InvalidArgument, "symbol is required")
	}
	decimalResponse, err := normalizeOrderRequestDecimals(req)
	if err != nil {
		return nil, err
	}
	if decimalResponse != nil {
		emitSpotRejectedResponse(ctx, decimalResponse)
		return decimalResponse, nil
	}
	qtyIsZero, err := orderrisk.DecimalIsZero(req.GetQtyDecimal())
	if err != nil || qtyIsZero {
		return nil, status.Error(codes.InvalidArgument, "qty must be non-zero")
	}
	if err := validateRouteRequest(req.GetExchange(), req.GetMarket(), req.GetPositionSide()); err != nil {
		return nil, err
	}
	side, err := normalizeOrderSide(req.GetSide())
	if err != nil {
		return nil, err
	}

	meta, err := s.metaGetter.Get(ctx, portfolioID, req.GetExchange(), req.GetMarket())
	if err != nil {
		return nil, err
	}
	if err := validatePositionSide(meta, req.GetPositionSide()); err != nil {
		return nil, err
	}
	admissionOwner, internalSpotClose := spotclose.AdmissionOwnerFromContext(ctx)
	if meta.Market == marketSpot && !internalSpotClose {
		decision := s.spotPolicy.Check(domain.Environment(meta.Environment), capability.SpotActionOrder, strings.TrimSpace(req.GetSessionId()) != "")
		if !decision.Effective {
			return rejectSpotOrder(ctx, req, meta, orderErrorSpec{
				code: decision.Code, message: "spot order capability is not enabled", source: "preflight",
			}), nil
		}
	}
	if err := s.metaGetter.ValidateActiveSession(ctx, meta, req.GetStrategyId(), req.GetSessionId()); err != nil {
		return nil, err
	}
	if meta.Market == marketSpot {
		if internalSpotClose {
			if strings.TrimSpace(req.GetSessionId()) == "" || admissionOwner.Owner.SessionID != strings.TrimSpace(req.GetSessionId()) ||
				admissionOwner.Owner.OperationID == "" || admissionOwner.IntentID != strings.TrimSpace(req.GetIntentId()) ||
				admissionOwner.ClientOrderID == "" || admissionOwner.Generation <= 0 {
				return nil, status.Error(codes.PermissionDenied, "invalid internal Spot close admission owner")
			}
			if s.spotAdmissionGuard == nil {
				return nil, status.Error(codes.FailedPrecondition, "Spot close admission guard is not configured")
			}
			decision := s.spotPolicy.Check(domain.Environment(meta.Environment), capability.SpotActionClose, true)
			if !decision.Effective {
				return rejectSpotOrder(ctx, req, meta, orderErrorSpec{
					code: decision.Code, message: "spot order capability is not enabled", source: "preflight",
				}), nil
			}
		}
		if s.spotAdmissionGuard != nil {
			var owner *spotclose.AdmissionOwner
			if internalSpotClose {
				owner = &admissionOwner
			}
			if err := s.spotAdmissionGuard.ReviewSpotOrderAdmission(ctx, spotclose.AdmissionRequest{
				VenueID: meta.VenueID, Exchange: domain.Exchange(meta.Exchange), Market: domain.Market(meta.Market),
				Symbol: req.GetSymbol(), Owner: owner,
			}); err != nil {
				code := "SPOT_CLOSE_ADMISSION_UNAVAILABLE"
				retryable := true
				if errors.Is(err, spotclose.ErrLeaseConflict) {
					code = spotclose.CodeLeaseConflict
					retryable = false
				}
				return rejectSpotOrder(ctx, req, meta, orderErrorSpec{
					code: code, message: "Spot asset is fenced by an active close operation",
					source: "admission", retryable: retryable,
				}), nil
			}
		}
	}
	orderTypeCode, orderTypeText, timeInForce, err := normalizeOrderContract(req)
	if err != nil {
		if isAuditableOrderContractError(err) {
			resp, recordErr := s.recordOrderContractFailure(ctx, req, side, meta, err)
			if recordErr != nil {
				return nil, recordErr
			}
			return resp, nil
		}
		return nil, err
	}

	var goodTillDate *time.Time
	if req.GetGoodTillDate() != nil {
		t := req.GetGoodTillDate().AsTime().UTC()
		goodTillDate = &t
	}
	riskRequest := orderRiskReviewRequest(
		req,
		meta,
		side,
		orderTypeText,
		timeInForce,
		goodTillDate,
	)
	var spotRiskDecision *orderrisk.Decision
	if meta.Market == marketSpot {
		if s.spotFactsReader == nil {
			return rejectSpotOrder(ctx, req, meta, orderErrorSpec{
				code:      "SPOT_RISK_FACTS_UNAVAILABLE",
				message:   "trusted Spot symbol metadata reader is not configured",
				retryable: true,
				source:    "preflight",
			}), nil
		}
		facts, factsErr := s.spotFactsReader.ReadSpotRiskFacts(
			ctx,
			riskRequest,
		)
		if factsErr != nil {
			spec := classifySpotRiskError(factsErr)
			spec.source = "preflight"
			return rejectSpotOrder(ctx, req, meta, spec), nil
		}
		if violation := orderrisk.ValidateSpotAdmissionMetadata(
			req.GetSymbol(),
			orderTypeText,
			facts.Metadata,
		); violation.Code != "" {
			return rejectSpotOrder(ctx, req, meta, orderErrorSpec{
				code:       violation.Code,
				message:    violation.Message,
				filterType: spotFilterType(violation.Code),
				retryable:  violation.Code == "SPOT_RISK_FACTS_UNAVAILABLE",
				source:     "preflight",
			}), nil
		}
		riskRequest.SpotFacts = &facts
		riskRequest.TrustedSpotFacts = true
		decision, reviewErr := s.reviewRisk(ctx, riskRequest)
		if reviewErr != nil {
			return rejectSpotOrder(ctx, req, meta, classifySpotRiskError(reviewErr)), nil
		}
		spotRiskDecision = &decision
		if decision.Status == orderrisk.DecisionReject {
			code := nonEmpty(decision.ReasonCode, "SPOT_RISK_REJECTED")
			return rejectSpotOrder(ctx, req, meta, orderErrorSpec{
				code: code, message: riskRejectMessage(decision), filterType: spotFilterType(code), source: "risk",
			}), nil
		}
	}

	now := time.Now().UTC()
	eventTime := marketTimeOrNow(req.GetMarketTime(), now)
	intentID := strings.TrimSpace(req.GetIntentId())
	if intentID == "" {
		intentID = uuid.New().String()
	}
	attemptID := uuid.New().String()
	clientOrderID := buildClientOrderID(intentID, attemptID)
	if internalSpotClose {
		clientOrderID = admissionOwner.ClientOrderID
	}
	market := meta.Market

	intent := repository.OrderIntent{
		IntentID:              intentID,
		Time:                  eventTime,
		PortfolioID:           portfolioID,
		VenueID:               meta.VenueID,
		UserID:                meta.UserID,
		StrategyID:            req.GetStrategyId(),
		SessionID:             req.GetSessionId(),
		Environment:           meta.Environment,
		Exchange:              meta.Exchange,
		Market:                market,
		PositionSide:          req.GetPositionSide(),
		OrderType:             orderTypeCode,
		Symbol:                req.GetSymbol(),
		Side:                  side,
		RequestedQtyDecimal:   req.GetQtyDecimal(),
		RequestedPriceDecimal: cloneStringPtr(req.PriceDecimal),
		PostOnly:              req.GetPostOnly(),
		GoodTillDate:          goodTillDate,
		ReduceOnly:            req.GetReduceOnly(),
		Status:                "REQUESTED",
	}
	if err := s.repo.UpsertOrderIntent(ctx, intent); err != nil {
		return nil, status.Errorf(codes.Internal, "upsert order intent: %v", err)
	}

	attempt := repository.OrderAttempt{
		AttemptID:             attemptID,
		IntentID:              intentID,
		Time:                  eventTime,
		PortfolioID:           portfolioID,
		VenueID:               meta.VenueID,
		UserID:                meta.UserID,
		StrategyID:            req.GetStrategyId(),
		SessionID:             req.GetSessionId(),
		Environment:           meta.Environment,
		Exchange:              meta.Exchange,
		Market:                market,
		PositionSide:          req.GetPositionSide(),
		OrderType:             orderTypeCode,
		Symbol:                req.GetSymbol(),
		Side:                  side,
		RequestedQtyDecimal:   req.GetQtyDecimal(),
		RequestedPriceDecimal: cloneStringPtr(req.PriceDecimal),
		PostOnly:              req.GetPostOnly(),
		GoodTillDate:          goodTillDate,
		ReduceOnly:            req.GetReduceOnly(),
		MarkPriceDecimal:      req.GetMarkPriceDecimal(),
		Status:                attemptStatusPending,
		ClientOrderID:         clientOrderID,
	}
	if err := s.repo.CreateOrderAttempt(ctx, attempt); err != nil {
		return nil, status.Errorf(codes.Internal, "create order attempt: %v", err)
	}

	orderReq := executor.OrderRequest{
		PortfolioID:      portfolioID,
		Symbol:           req.GetSymbol(),
		Side:             side,
		QtyDecimal:       req.GetQtyDecimal(),
		PriceDecimal:     cloneStringPtr(req.PriceDecimal),
		MarkPriceDecimal: req.GetMarkPriceDecimal(),
		ClientOrderID:    clientOrderID,
		Exchange:         meta.Exchange,
		Market:           meta.Market,
		PositionSide:     req.GetPositionSide(),
		OrderType:        orderTypeText,
		TimeInForce:      timeInForce,
		PostOnly:         req.GetPostOnly(),
		GoodTillDate:     goodTillDate,
		ReduceOnly:       req.GetReduceOnly(),
	}

	riskDecision := orderrisk.Decision{}
	if spotRiskDecision != nil {
		riskDecision = *spotRiskDecision
	} else {
		var riskErr error
		riskDecision, riskErr = s.reviewRisk(ctx, riskRequest)
		if riskErr != nil {
			riskDecision = orderrisk.Decision{
				Status:     orderrisk.DecisionReject,
				ReasonCode: "RISK_REVIEW_ERROR",
				Violations: []orderrisk.Violation{{
					Code:    "RISK_REVIEW_ERROR",
					Message: riskErr.Error(),
				}},
				ReviewedAt: time.Now().UTC(),
			}
		}
	}
	attempt.RiskStatus = string(riskDecision.Status)
	attempt.RiskReasonsJSON = marshalRiskReasons(riskDecision)
	if riskDecision.Status == orderrisk.DecisionReject {
		attempt.Status = attemptStatusRiskRejected
		attempt.ErrorMessage = nonEmpty(riskDecision.ReasonCode, "RISK_REJECTED")
		attempt.Time = time.Now().UTC()
		intent.Status = "REJECTED"
		intent.RejectCode = attempt.ErrorMessage
		intent.RejectMessage = riskRejectMessage(riskDecision)
		if err := s.finalizeRiskRejectedAttempt(ctx, intent, attempt); err != nil {
			return nil, status.Errorf(codes.Internal, "finalize risk rejected attempt: %v", err)
		}
		s.publishOrderNotification(ctx, attempt, nil)
		return buildPlaceOrderResponse(attempt, nil, nil), nil
	}

	result, execErr := s.routerExec.Execute(ctx, orderReq, meta)
	if execErr != nil {
		attempt.Status = attemptStatusUnknown
		attempt.ErrorMessage = fmt.Sprintf("execution result unknown: %v", execErr)
		attempt.RecoveryError = execErr.Error()
		attempt.Time = time.Now().UTC()
		if err := s.repo.FinalizeOrderAttempt(ctx, attempt, nil, nil); err != nil {
			logger.Error(ctx, "system", fmt.Sprintf("record unknown attempt failed: attempt_id=%s err=%v", attemptID, err))
		}
		resp, resolveErr := s.resolveAttempt(ctx, meta, attempt, req.GetStrategyId(), req.GetSessionId(), market)
		emitSpotRejectedResponse(ctx, resp)
		return resp, resolveErr
	}

	var persistedOrder *repository.Order
	var persistedFills []repository.OrderFill

	if result.FillPending {
		attempt.ExchangeOrderID = trustedRecoveryExchangeOrderID(attempt, result)
		attempt.Status = attemptStatusRecovering
		attempt.ErrorMessage = nonEmpty(result.ErrorMessage, "exchange order facts are pending authoritative recovery")
		attempt.RecoveryError = attempt.ErrorMessage
		return s.resolveAttempt(ctx, meta, attempt, req.GetStrategyId(), req.GetSessionId(), market)
	}
	if strings.TrimSpace(result.ExchangeOrderID) == "" {
		attempt.Status = attemptStatusFailed
		attempt.ErrorMessage = nonEmpty(result.ErrorMessage, "order attempt failed")
		attempt.RecoveryError = ""
	} else {
		var buildErr error
		persistedOrder, persistedFills, buildErr = buildPersistedExecution(attempt, req.GetStrategyId(), req.GetSessionId(), market, result, eventTime)
		if buildErr != nil {
			attempt.ExchangeOrderID = trustedRecoveryExchangeOrderID(attempt, result)
			attempt.Status = attemptStatusUnknown
			attempt.ErrorMessage = fmt.Sprintf("execution result exact decimal invalid: %v", buildErr)
			attempt.RecoveryError = attempt.ErrorMessage
			attempt.Time = time.Now().UTC()
			if err := s.repo.FinalizeOrderAttempt(ctx, attempt, nil, nil); err != nil {
				logger.Error(ctx, "system", fmt.Sprintf("record invalid execution result failed: attempt_id=%s err=%v", attemptID, err))
			}
			resp, resolveErr := s.resolveAttempt(ctx, meta, attempt, req.GetStrategyId(), req.GetSessionId(), market)
			emitSpotRejectedResponse(ctx, resp)
			return resp, resolveErr
		}
		attempt.OrderID = persistedOrder.OrderID
		attempt.ExchangeOrderID = persistedOrder.ExchangeOrderID
		attempt.Status = attemptStatusAccepted
		attempt.ErrorMessage = ""
		attempt.RecoveryError = ""
	}

	attempt.Time = time.Now().UTC()
	if err := s.repo.FinalizeOrderAttempt(ctx, attempt, persistedOrder, persistedFills); err != nil {
		if persistedOrder != nil {
			logger.Error(ctx, "system", fmt.Sprintf(
				"finalize accepted order attempt failed: attempt_id=%s intent_id=%s order_id=%s exchange_order_id=%s client_order_id=%s err=%v",
				attemptID, intentID, persistedOrder.OrderID, persistedOrder.ExchangeOrderID, persistedOrder.ClientOrderID, err,
			))
			attempt.Status = attemptStatusUnknown
			attempt.OrderID = ""
			attempt.ErrorMessage = fmt.Sprintf("local finalize failed after exchange acceptance: %v", err)
			attempt.RecoveryError = attempt.ErrorMessage
			attempt.Time = time.Now().UTC()
			if markErr := s.repo.FinalizeOrderAttempt(ctx, attempt, nil, nil); markErr != nil {
				logger.Error(ctx, "system", fmt.Sprintf("mark unknown after finalize failure failed: attempt_id=%s err=%v", attemptID, markErr))
			}
			resp, resolveErr := s.resolveAttempt(ctx, meta, attempt, req.GetStrategyId(), req.GetSessionId(), market)
			emitSpotRejectedResponse(ctx, resp)
			return resp, resolveErr
		}
		return nil, status.Errorf(codes.Internal, "finalize order attempt: %v", err)
	}

	s.emitLifecycleEvents(ctx, persistedOrder, persistedFills)
	s.publishOrderNotification(ctx, attempt, persistedOrder)
	resp := buildPlaceOrderResponse(attempt, persistedOrder, persistedFills)
	emitSpotRejectedResponse(ctx, resp)
	return resp, nil
}

func (s *OrderGRPCService) QueryOrderIntents(ctx context.Context, req *orderv1.QueryOrderIntentsRequest) (*orderv1.QueryOrderIntentsResponse, error) {
	if req.GetUserId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	limit, offset := normalizePage(req.GetLimit(), req.GetOffset())
	items, total, err := s.repo.QueryOrderIntentsPaginated(ctx, req.GetUserId(), req.GetPortfolioId(), req.GetStrategyId(), req.GetSessionId(), limit, offset)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "query order intents: %v", err)
	}
	out := make([]*orderv1.OrderIntentEntry, 0, len(items))
	for _, item := range items {
		out = append(out, toProtoIntent(item))
	}
	return &orderv1.QueryOrderIntentsResponse{Intents: out, Total: total}, nil
}

func (s *OrderGRPCService) QueryOrderAttempts(ctx context.Context, req *orderv1.QueryOrderAttemptsRequest) (*orderv1.QueryOrderAttemptsResponse, error) {
	if req.GetUserId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	limit, offset := normalizePage(req.GetLimit(), req.GetOffset())
	items, total, err := s.repo.QueryOrderAttemptsPaginated(ctx, req.GetUserId(), req.GetPortfolioId(), req.GetStrategyId(), req.GetSessionId(), req.GetIntentId(), limit, offset)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "query order attempts: %v", err)
	}
	out := make([]*orderv1.OrderAttemptEntry, 0, len(items))
	for _, item := range items {
		out = append(out, toProtoAttempt(item))
	}
	return &orderv1.QueryOrderAttemptsResponse{Attempts: out, Total: total}, nil
}

func (s *OrderGRPCService) QueryOrders(ctx context.Context, req *orderv1.QueryOrdersRequest) (*orderv1.QueryOrdersResponse, error) {
	if req.GetUserId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	limit, offset := normalizePage(req.GetLimit(), req.GetOffset())
	items, total, err := s.repo.QueryOrdersPaginated(ctx, req.GetUserId(), req.GetPortfolioId(), req.GetStrategyId(), req.GetSessionId(), req.GetIntentId(), req.GetAttemptId(), limit, offset)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "query orders: %v", err)
	}
	out := make([]*orderv1.ExchangeOrderEntry, 0, len(items))
	for _, item := range items {
		out = append(out, toProtoOrder(item))
	}
	return &orderv1.QueryOrdersResponse{Orders: out, Total: total}, nil
}

func (s *OrderGRPCService) QueryOrderFills(ctx context.Context, req *orderv1.QueryOrderFillsRequest) (*orderv1.QueryOrderFillsResponse, error) {
	if req.GetUserId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	limit, offset := normalizePage(req.GetLimit(), req.GetOffset())
	items, total, err := s.repo.QueryOrderFillsPaginated(ctx, req.GetUserId(), req.GetPortfolioId(), req.GetStrategyId(), req.GetSessionId(), req.GetIntentId(), req.GetAttemptId(), req.GetOrderId(), limit, offset)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "query order fills: %v", err)
	}
	out := make([]*orderv1.OrderFillEntry, 0, len(items))
	for _, item := range items {
		out = append(out, toProtoFill(item))
	}
	return &orderv1.QueryOrderFillsResponse{Fills: out, Total: total}, nil
}

func (s *OrderGRPCService) ListOrderLifecycleEvents(ctx context.Context, req *orderv1.ListOrderLifecycleEventsRequest) (*orderv1.ListOrderLifecycleEventsResponse, error) {
	sessionID := strings.TrimSpace(req.GetSessionId())
	if sessionID == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	limit, _ := normalizePage(req.GetLimit(), 0)
	items, err := s.repo.ListLifecycleEvents(ctx, sessionID, req.GetAfterEventId(), limit)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list order lifecycle events: %v", err)
	}
	out := make([]*orderv1.OrderLifecycleEventEntry, 0, len(items))
	for _, item := range items {
		out = append(out, toProtoLifecycleEvent(item))
	}
	return &orderv1.ListOrderLifecycleEventsResponse{Events: out}, nil
}

func (s *OrderGRPCService) reviewRisk(
	ctx context.Context,
	req orderrisk.ReviewRequest,
) (orderrisk.Decision, error) {
	gate := s.riskGate
	if gate == nil {
		gate = orderrisk.AllowGate{}
	}
	return gate.Review(ctx, req)
}

func orderRiskReviewRequest(
	req *orderv1.PlaceOrderRequest,
	meta portfoliometa.Meta,
	side string,
	orderType string,
	timeInForce string,
	goodTillDate *time.Time,
) orderrisk.ReviewRequest {
	return orderrisk.ReviewRequest{
		PortfolioID:        req.GetPortfolioId(),
		VenueID:            meta.VenueID,
		UserID:             meta.UserID,
		SessionID:          req.GetSessionId(),
		Environment:        meta.Environment,
		Exchange:           meta.Exchange,
		Market:             meta.Market,
		PositionSide:       req.GetPositionSide(),
		Symbol:             req.GetSymbol(),
		Side:               side,
		QtyDecimal:         req.GetQtyDecimal(),
		PriceDecimal:       cloneStringPtr(req.PriceDecimal),
		MarkPriceDecimal:   req.GetMarkPriceDecimal(),
		SpotRiskSnapshotID: req.GetSpotRiskSnapshotId(),
		Credential:         adapterCredentialFromMeta(meta),
		OrderType:          orderType,
		TimeInForce:        timeInForce,
		PostOnly:           req.GetPostOnly(),
		GoodTillDate:       goodTillDate,
		ReduceOnly:         req.GetReduceOnly(),
	}
}

func adapterCredentialFromMeta(meta portfoliometa.Meta) adapter.ParsedCredential {
	return adapter.ParsedCredential{
		Exchange:    domain.Exchange(meta.Exchange),
		Environment: domain.Environment(meta.Environment),
		Raw:         json.RawMessage(meta.CredentialJSON),
		Metadata: map[string]string{
			"api_key":    meta.APIKey,
			"api_secret": meta.APISecret,
		},
	}
}

type riskRejectedAttemptFinalizer interface {
	FinalizeRiskRejectedAttempt(ctx context.Context, intent repository.OrderIntent, attempt repository.OrderAttempt) error
}

func (s *OrderGRPCService) finalizeRiskRejectedAttempt(ctx context.Context, intent repository.OrderIntent, attempt repository.OrderAttempt) error {
	if finalizer, ok := s.repo.(riskRejectedAttemptFinalizer); ok {
		return finalizer.FinalizeRiskRejectedAttempt(ctx, intent, attempt)
	}
	if err := s.repo.UpsertOrderIntent(ctx, intent); err != nil {
		return err
	}
	return s.repo.FinalizeOrderAttempt(ctx, attempt, nil, nil)
}

func (s *OrderGRPCService) recordOrderContractFailure(
	ctx context.Context,
	req *orderv1.PlaceOrderRequest,
	side string,
	meta portfoliometa.Meta,
	contractErr error,
) (*orderv1.PlaceOrderResponse, error) {
	now := time.Now().UTC()
	eventTime := marketTimeOrNow(req.GetMarketTime(), now)
	intentID := strings.TrimSpace(req.GetIntentId())
	if intentID == "" {
		intentID = uuid.New().String()
	}
	attemptID := uuid.New().String()
	clientOrderID := buildClientOrderID(intentID, attemptID)
	message := statusMessage(contractErr)
	var goodTillDate *time.Time
	if req.GetGoodTillDate() != nil {
		t := req.GetGoodTillDate().AsTime().UTC()
		goodTillDate = &t
	}
	orderTypeCode := orderTypeCodeForRejectedContract(req)
	decision := orderrisk.Decision{
		Status:     orderrisk.DecisionReject,
		ReasonCode: "ORDER_CONTRACT_INVALID",
		Violations: []orderrisk.Violation{{
			Code:    "ORDER_CONTRACT_INVALID",
			Message: message,
		}},
		ReviewedAt: now,
	}
	intent := repository.OrderIntent{
		IntentID:              intentID,
		Time:                  eventTime,
		PortfolioID:           req.GetPortfolioId(),
		VenueID:               meta.VenueID,
		UserID:                meta.UserID,
		StrategyID:            req.GetStrategyId(),
		SessionID:             req.GetSessionId(),
		Environment:           meta.Environment,
		Exchange:              meta.Exchange,
		Market:                meta.Market,
		PositionSide:          req.GetPositionSide(),
		OrderType:             orderTypeCode,
		Symbol:                req.GetSymbol(),
		Side:                  side,
		RequestedQtyDecimal:   req.GetQtyDecimal(),
		RequestedPriceDecimal: cloneStringPtr(req.PriceDecimal),
		PostOnly:              req.GetPostOnly(),
		GoodTillDate:          goodTillDate,
		ReduceOnly:            req.GetReduceOnly(),
		Status:                "REJECTED",
		RejectCode:            "ORDER_CONTRACT_INVALID",
		RejectMessage:         message,
	}
	attempt := repository.OrderAttempt{
		AttemptID:             attemptID,
		IntentID:              intentID,
		Time:                  eventTime,
		PortfolioID:           req.GetPortfolioId(),
		VenueID:               meta.VenueID,
		UserID:                meta.UserID,
		StrategyID:            req.GetStrategyId(),
		SessionID:             req.GetSessionId(),
		Environment:           meta.Environment,
		Exchange:              meta.Exchange,
		Market:                meta.Market,
		PositionSide:          req.GetPositionSide(),
		OrderType:             orderTypeCode,
		Symbol:                req.GetSymbol(),
		Side:                  side,
		RequestedQtyDecimal:   req.GetQtyDecimal(),
		RequestedPriceDecimal: cloneStringPtr(req.PriceDecimal),
		PostOnly:              req.GetPostOnly(),
		GoodTillDate:          goodTillDate,
		ReduceOnly:            req.GetReduceOnly(),
		MarkPriceDecimal:      req.GetMarkPriceDecimal(),
		Status:                attemptStatusFailed,
		ErrorMessage:          message,
		ClientOrderID:         clientOrderID,
		RiskStatus:            string(orderrisk.DecisionReject),
		RiskReasonsJSON:       marshalRiskReasons(decision),
	}
	if err := s.repo.UpsertOrderIntent(ctx, intent); err != nil {
		return nil, status.Errorf(codes.Internal, "upsert rejected order intent: %v", err)
	}
	if err := s.repo.CreateOrderAttempt(ctx, attempt); err != nil {
		return nil, status.Errorf(codes.Internal, "create rejected order attempt: %v", err)
	}
	s.publishOrderNotification(ctx, attempt, nil)
	resp := buildPlaceOrderResponse(attempt, nil, nil)
	emitSpotRejectedResponse(ctx, resp)
	return resp, nil
}

func marshalRiskReasons(decision orderrisk.Decision) string {
	violations := decision.Violations
	if len(violations) == 0 && strings.TrimSpace(decision.ReasonCode) != "" {
		violations = []orderrisk.Violation{{Code: decision.ReasonCode}}
	}
	if len(violations) == 0 {
		return "[]"
	}
	payload, err := json.Marshal(violations)
	if err != nil {
		return "[]"
	}
	return string(payload)
}

func riskRejectMessage(decision orderrisk.Decision) string {
	if len(decision.Violations) > 0 {
		return decision.Violations[0].Message
	}
	return decision.ReasonCode
}

func (s *OrderGRPCService) ResolveOrderAttempt(ctx context.Context, req *orderv1.ResolveOrderAttemptRequest) (*orderv1.ResolveOrderAttemptResponse, error) {
	portfolioID := req.GetPortfolioId()
	if portfolioID == 0 {
		return nil, status.Error(codes.InvalidArgument, "portfolio_id is required")
	}
	if strings.TrimSpace(req.GetIntentId()) == "" && strings.TrimSpace(req.GetAttemptId()) == "" && strings.TrimSpace(req.GetClientOrderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "intent_id, attempt_id, or client_order_id is required")
	}

	attempt, err := s.repo.FindOrderAttempt(ctx, 0, portfolioID, req.GetIntentId(), req.GetAttemptId(), req.GetClientOrderId())
	if err != nil {
		if err == repository.ErrNotFound {
			return &orderv1.ResolveOrderAttemptResponse{
				IntentId:      req.GetIntentId(),
				AttemptStatus: attemptStatusFailed,
				ErrorMessage:  "attempt not found; no local execution record exists",
				ClientOrderId: req.GetClientOrderId(),
			}, nil
		}
		return nil, status.Errorf(codes.Internal, "find order attempt: %v", err)
	}

	if attempt.Status == attemptStatusFailed || attempt.Status == attemptStatusAccepted || attempt.Status == attemptStatusRecovered || attempt.Status == attemptStatusRecoveryFailed || attempt.Status == attemptStatusRiskRejected {
		order, fills := s.loadPersistedExecution(ctx, attempt.AttemptID)
		resp := buildPlaceOrderResponse(attempt, order, fills)
		return &orderv1.ResolveOrderAttemptResponse{
			IntentId:      resp.GetIntentId(),
			AttemptId:     resp.GetAttemptId(),
			AttemptStatus: resp.GetAttemptStatus(),
			ErrorMessage:  resp.GetErrorMessage(),
			Order:         resp.GetOrder(),
			FillDeltas:    resp.GetFillDeltas(),
			ClientOrderId: resp.GetClientOrderId(),
			Error:         resp.GetError(),
		}, nil
	}

	meta, err := s.metaGetter.GetForVenue(ctx, portfolioID, attempt.VenueID, attempt.Exchange, attempt.Environment, attempt.Market)
	if err != nil {
		return nil, err
	}

	resp, err := s.resolveAttempt(ctx, meta, attempt, attempt.StrategyID, attempt.SessionID, attempt.Market)
	if err != nil {
		return nil, err
	}
	return &orderv1.ResolveOrderAttemptResponse{
		IntentId:      resp.GetIntentId(),
		AttemptId:     resp.GetAttemptId(),
		AttemptStatus: resp.GetAttemptStatus(),
		ErrorMessage:  resp.GetErrorMessage(),
		Order:         resp.GetOrder(),
		FillDeltas:    resp.GetFillDeltas(),
		ClientOrderId: resp.GetClientOrderId(),
		Error:         resp.GetError(),
	}, nil
}

func normalizePage(limitRaw, offsetRaw int32) (int, int) {
	limit := int(limitRaw)
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	offset := int(offsetRaw)
	if offset < 0 {
		offset = 0
	}
	return limit, offset
}

func (s *OrderGRPCService) resolveAttempt(
	ctx context.Context,
	meta portfoliometa.Meta,
	attempt repository.OrderAttempt,
	strategyID int64,
	sessionID string,
	market int32,
) (*orderv1.PlaceOrderResponse, error) {
	return s.resolveAttemptAt(ctx, meta, attempt, strategyID, sessionID, market, time.Now().UTC())
}

func (s *OrderGRPCService) resolveAttemptAt(
	ctx context.Context,
	meta portfoliometa.Meta,
	attempt repository.OrderAttempt,
	strategyID int64,
	sessionID string,
	market int32,
	now time.Time,
) (*orderv1.PlaceOrderResponse, error) {
	now = now.UTC()
	if meta.PortfolioID != attempt.PortfolioID || meta.VenueID != attempt.VenueID || meta.UserID != attempt.UserID ||
		meta.Exchange != attempt.Exchange || meta.Environment != attempt.Environment || meta.Market != attempt.Market || market != attempt.Market {
		return nil, status.Error(codes.FailedPrecondition, "recovery metadata does not match persisted attempt route")
	}
	if attempt.RecoveryDeadlineAt != nil && !now.Before(*attempt.RecoveryDeadlineAt) {
		if err := s.expireAttemptRecovery(ctx, attempt, now); err != nil {
			return nil, recoveryPersistenceError(attempt, "terminal recovery failure", err)
		}
		attempt.Status = attemptStatusRecoveryFailed
		attempt.ErrorMessage = "order recovery deadline exceeded"
		attempt.RecoveryError = attempt.ErrorMessage
		attempt.Time = now
		attempt.NextRecoveryAt = nil
		return buildPlaceOrderResponse(attempt, nil, nil), nil
	}
	resolveReq := executor.RecoveryRequest{
		PortfolioID:     attempt.PortfolioID,
		Symbol:          attempt.Symbol,
		Side:            attempt.Side,
		OrigQtyDecimal:  attempt.RequestedQtyDecimal,
		ClientOrderID:   attempt.ClientOrderID,
		ExchangeOrderID: attempt.ExchangeOrderID,
	}
	logger.Warn(ctx, "system", fmt.Sprintf(
		"order recovery start: intent_id=%s attempt_id=%s client_order_id=%s exchange_order_id=%s symbol=%s market=%d",
		attempt.IntentID, attempt.AttemptID, attempt.ClientOrderID, attempt.ExchangeOrderID, attempt.Symbol, market,
	))

	attempt.Status = attemptStatusRecovering
	attempt.Time = now
	scheduleAttemptRecovery(&attempt, attempt.Time)
	if err := s.repo.FinalizeOrderAttempt(ctx, attempt, nil, nil); err != nil {
		return nil, recoveryPersistenceError(attempt, "initial recovery schedule", err)
	}

	result, err := s.routerExec.Resolve(ctx, resolveReq, meta)
	if err != nil {
		if err == executor.ErrOrderNotFound && strings.TrimSpace(attempt.ExchangeOrderID) == "" {
			logger.Warn(ctx, "system", fmt.Sprintf(
				"order recovery confirmed absent: intent_id=%s attempt_id=%s client_order_id=%s",
				attempt.IntentID, attempt.AttemptID, attempt.ClientOrderID,
			))
			attempt.Status = attemptStatusFailed
			attempt.ErrorMessage = nonEmpty(attempt.ErrorMessage, "attempt confirmed absent after recovery query")
			attempt.RecoveryError = ""
			attempt.Time = now
			attempt.NextRecoveryAt = nil
			if finalizeErr := s.repo.FinalizeOrderAttempt(ctx, attempt, nil, nil); finalizeErr != nil {
				return nil, recoveryPersistenceError(attempt, "confirmed absence", finalizeErr)
			}
			s.publishOrderNotification(ctx, attempt, nil)
			return buildPlaceOrderResponse(attempt, nil, nil), nil
		}
		attempt.Status = attemptStatusRecovering
		attempt.RecoveryError = err.Error()
		attempt.ErrorMessage = nonEmpty(attempt.ErrorMessage, "recovery query remains pending")
		logger.Warn(ctx, "system", fmt.Sprintf(
			"order recovery query pending: intent_id=%s attempt_id=%s client_order_id=%s exchange_order_id=%s err=%v",
			attempt.IntentID, attempt.AttemptID, attempt.ClientOrderID, attempt.ExchangeOrderID, err,
		))
		attempt.Time = now
		if finalizeErr := s.repo.FinalizeOrderAttempt(ctx, attempt, nil, nil); finalizeErr != nil {
			return nil, recoveryPersistenceError(attempt, "retry schedule", finalizeErr)
		}
		s.publishOrderNotification(ctx, attempt, nil)
		return buildPlaceOrderResponse(attempt, nil, nil), nil
	}

	if result.FillPending {
		attempt.ExchangeOrderID = trustedRecoveryExchangeOrderID(attempt, result)
		attempt.Status = attemptStatusRecovering
		attempt.ErrorMessage = nonEmpty(result.ErrorMessage, "exchange order facts are pending authoritative recovery")
		attempt.RecoveryError = attempt.ErrorMessage
		attempt.Time = now
		if finalizeErr := s.repo.FinalizeOrderAttempt(ctx, attempt, nil, nil); finalizeErr != nil {
			return nil, recoveryPersistenceError(attempt, "retry schedule", finalizeErr)
		}
		logger.Warn(ctx, "system", fmt.Sprintf(
			"order recovery still pending authoritative facts: intent_id=%s attempt_id=%s client_order_id=%s exchange_order_id=%s err=%s",
			attempt.IntentID, attempt.AttemptID, attempt.ClientOrderID, attempt.ExchangeOrderID, attempt.ErrorMessage,
		))
		s.publishOrderNotification(ctx, attempt, nil)
		return buildPlaceOrderResponse(attempt, nil, nil), nil
	}

	if strings.TrimSpace(result.ExchangeOrderID) == "" {
		if strings.TrimSpace(attempt.ExchangeOrderID) != "" {
			attempt.Status = attemptStatusRecovering
			attempt.ErrorMessage = nonEmpty(result.ErrorMessage, "recovery response omitted known exchange order identity")
			attempt.RecoveryError = attempt.ErrorMessage
			attempt.Time = now
			if finalizeErr := s.repo.FinalizeOrderAttempt(ctx, attempt, nil, nil); finalizeErr != nil {
				return nil, recoveryPersistenceError(attempt, "retry schedule", finalizeErr)
			}
			s.publishOrderNotification(ctx, attempt, nil)
			return buildPlaceOrderResponse(attempt, nil, nil), nil
		}
		attempt.Status = attemptStatusFailed
		attempt.ErrorMessage = nonEmpty(attempt.ErrorMessage, "attempt confirmed absent after recovery query")
		attempt.RecoveryError = ""
		attempt.Time = now
		attempt.NextRecoveryAt = nil
		if finalizeErr := s.repo.FinalizeOrderAttempt(ctx, attempt, nil, nil); finalizeErr != nil {
			return nil, recoveryPersistenceError(attempt, "confirmed absence", finalizeErr)
		}
		s.publishOrderNotification(ctx, attempt, nil)
		return buildPlaceOrderResponse(attempt, nil, nil), nil
	}
	persistedOrder, persistedFills, buildErr := buildPersistedExecution(attempt, strategyID, sessionID, market, result, now)
	if buildErr != nil {
		attempt.Status = attemptStatusRecovering
		attempt.ErrorMessage = nonEmpty(attempt.ErrorMessage, "recovered execution facts remain incomplete")
		attempt.RecoveryError = buildErr.Error()
		attempt.Time = now
		if finalizeErr := s.repo.FinalizeOrderAttempt(ctx, attempt, nil, nil); finalizeErr != nil {
			return nil, recoveryPersistenceError(attempt, "retry schedule", finalizeErr)
		}
		s.publishOrderNotification(ctx, attempt, nil)
		return buildPlaceOrderResponse(attempt, nil, nil), nil
	}
	attempt.OrderID = persistedOrder.OrderID
	attempt.ExchangeOrderID = persistedOrder.ExchangeOrderID
	attempt.Status = attemptStatusRecovered
	attempt.ErrorMessage = ""
	attempt.RecoveryError = ""
	attempt.Time = now
	attempt.NextRecoveryAt = nil
	if finalizeErr := s.repo.FinalizeOrderAttempt(ctx, attempt, persistedOrder, persistedFills); finalizeErr != nil {
		logger.Error(ctx, "system", fmt.Sprintf(
			"order recovery persist failed: intent_id=%s attempt_id=%s client_order_id=%s err=%v",
			attempt.IntentID, attempt.AttemptID, attempt.ClientOrderID, finalizeErr,
		))
		return nil, recoveryPersistenceError(attempt, "recovered execution", finalizeErr)
	}
	s.emitLifecycleEvents(ctx, persistedOrder, persistedFills)
	logger.Info(ctx, "system", fmt.Sprintf(
		"order recovery completed: intent_id=%s attempt_id=%s client_order_id=%s exchange_order_id=%s",
		attempt.IntentID, attempt.AttemptID, attempt.ClientOrderID, persistedOrder.ExchangeOrderID,
	))
	s.publishOrderNotification(ctx, attempt, persistedOrder)
	return buildPlaceOrderResponse(attempt, persistedOrder, persistedFills), nil
}

func recoveryPersistenceError(attempt repository.OrderAttempt, stage string, err error) error {
	return status.Errorf(codes.Internal, "persist %s: attempt_id=%s exchange_order_id=%s: %v", stage, attempt.AttemptID, attempt.ExchangeOrderID, err)
}

func (s *OrderGRPCService) emitLifecycleEvents(ctx context.Context, order *repository.Order, fills []repository.OrderFill) {
	if order == nil || len(fills) == 0 {
		return
	}
	for _, fill := range fills {
		event := lifecycle.Event{
			SessionID:       fill.SessionID,
			PortfolioID:     fill.PortfolioID,
			VenueID:         fill.VenueID,
			Environment:     fill.Environment,
			Exchange:        fill.Exchange,
			Market:          fill.Market,
			PositionSide:    fill.PositionSide,
			Side:            fill.Side,
			IntentID:        fill.IntentID,
			AttemptID:       fill.AttemptID,
			OrderID:         fill.OrderID,
			ExchangeOrderID: fill.ExchangeOrderID,
			ExchangeTradeID: fill.ExchangeTradeID,
			EventType:       "fill",
			EventSource:     lifecycle.EventSourcePlaceOrder,
			OrderStatus:     order.Status,
			FillDelta: lifecycle.FillDelta{
				ExchangeTradeID:  fill.ExchangeTradeID,
				ExchangeOrderID:  fill.ExchangeOrderID,
				Symbol:           fill.Symbol,
				QtyDecimal:       fill.QtyDecimal,
				FillPriceDecimal: fill.FillPriceDecimal,
				FeeDecimal:       fill.FeeDecimal,
				QuoteQtyDecimal:  fill.QuoteQtyDecimal,
				FeeAsset:         fill.FeeAsset,
				TradeTime:        fill.Time,
				ExecutionMark:    cloneExecutionMark(fill.ExecutionMark),
			},
			OrderState: lifecycle.OrderState{
				ExchangeOrderID:           order.ExchangeOrderID,
				ClientOrderID:             order.ClientOrderID,
				Symbol:                    order.Symbol,
				Side:                      order.Side,
				Status:                    order.Status,
				OrigQtyDecimal:            order.OrigQtyDecimal,
				ExecutedQtyDecimal:        order.ExecutedQtyDecimal,
				RemainingQtyDecimal:       order.RemainingQtyDecimal,
				AvgPriceDecimal:           order.AvgPriceDecimal,
				PriceDecimal:              cloneStringPtr(order.PriceDecimal),
				CumulativeQuoteQtyDecimal: order.CumulativeQuoteQtyDecimal,
				UpdatedAt:                 order.Time,
			},
			OccurredAt: fill.Time,
		}
		if err := lifecycle.ValidateEventRouteFacts(event); err != nil {
			logger.Error(ctx, "system", fmt.Sprintf("skip invalid lifecycle event: order_id=%s fill_id=%s err=%v", fill.OrderID, fill.FillID, err))
			continue
		}
		if _, err := s.repo.SaveLifecycleEvent(ctx, event); err != nil {
			logger.Error(ctx, "system", fmt.Sprintf("save lifecycle event failed: order_id=%s fill_id=%s err=%v", fill.OrderID, fill.FillID, err))
		}
	}
}

func (s *OrderGRPCService) publishOrderNotification(ctx context.Context, attempt repository.OrderAttempt, order *repository.Order) {
	if attempt.Environment == environmentBacktest {
		return
	}
	eventType, severity, title, ok := orderNotificationClass(attempt.Status)
	if !ok {
		return
	}
	event := ordernotify.Event{
		SchemaVersion: ordernotify.SchemaVersion,
		UserID:        attempt.UserID,
		Category:      ordernotify.CategoryStrategy,
		EventType:     eventType,
		Severity:      severity,
		PortfolioID:   attempt.PortfolioID,
		StrategyID:    attempt.StrategyID,
		SessionID:     attempt.SessionID,
		AttemptID:     attempt.AttemptID,
		Title:         title,
		Message:       orderNotificationMessage(attempt, order),
		DedupeKey:     fmt.Sprintf("order:%s:%s", attempt.AttemptID, eventType),
		Metadata: map[string]string{
			"attempt_id":      attempt.AttemptID,
			"intent_id":       attempt.IntentID,
			"symbol":          attempt.Symbol,
			"side":            attempt.Side,
			"attempt_status":  attempt.Status,
			"client_order_id": attempt.ClientOrderID,
		},
	}
	if triggerTime := orderNotificationTriggerTime(attempt, order); !triggerTime.IsZero() {
		event.Metadata["trigger_time"] = triggerTime.UTC().Format(time.RFC3339)
	}
	if order != nil {
		event.OrderID = order.OrderID
		event.Metadata["order_id"] = order.OrderID
		event.Metadata["exchange_order_id"] = order.ExchangeOrderID
		event.Metadata["order_status"] = order.Status
	}
	if err := s.notifier.Publish(ctx, event); err != nil {
		logger.Warn(ctx, "system", fmt.Sprintf("publish order notification failed: attempt_id=%s err=%v", attempt.AttemptID, err))
	}
}

func orderNotificationClass(status string) (eventType, severity, title string, ok bool) {
	switch status {
	case attemptStatusAccepted, attemptStatusRecovered:
		if status == attemptStatusRecovered {
			return ordernotify.EventOrderRecovered, ordernotify.SeverityInfo, "Order recovered", true
		}
		return ordernotify.EventOrderAccepted, ordernotify.SeverityInfo, "Order accepted", true
	case attemptStatusRiskRejected:
		return ordernotify.EventOrderFailed, ordernotify.SeverityError, "Order risk rejected", true
	case attemptStatusFailed, attemptStatusRecoveryFailed:
		if status == attemptStatusRecoveryFailed {
			return ordernotify.EventOrderRecoveryFailed, ordernotify.SeverityError, "Order recovery failed", true
		}
		return ordernotify.EventOrderFailed, ordernotify.SeverityError, "Order failed", true
	case attemptStatusRecovering, attemptStatusUnknown:
		return ordernotify.EventOrderRecovering, ordernotify.SeverityWarn, "Order recovering", true
	default:
		return "", "", "", false
	}
}

func orderNotificationMessage(attempt repository.OrderAttempt, order *repository.Order) string {
	base := fmt.Sprintf("%s %s qty=%s status=%s", attempt.Side, attempt.Symbol, attempt.RequestedQtyDecimal, attempt.Status)
	if msg := strings.TrimSpace(nonEmpty(attempt.ErrorMessage, attempt.RecoveryError)); msg != "" {
		base = fmt.Sprintf("%s: %s", base, msg)
	}
	return base + "\n" + orderNotificationDetails(attempt, order)
}

func orderNotificationDetails(attempt repository.OrderAttempt, order *repository.Order) string {
	orderID := strings.TrimSpace(attempt.OrderID)
	exchangeOrderID := strings.TrimSpace(attempt.ExchangeOrderID)
	if order != nil {
		orderID = nonEmpty(order.OrderID, orderID)
		exchangeOrderID = nonEmpty(order.ExchangeOrderID, exchangeOrderID)
	}
	if orderID == "" {
		orderID = "-"
	}
	if exchangeOrderID == "" {
		exchangeOrderID = "-"
	}
	triggerTime := orderNotificationTriggerTime(attempt, order)
	triggerText := "-"
	if !triggerTime.IsZero() {
		triggerText = triggerTime.UTC().Format(time.RFC3339)
	}
	return fmt.Sprintf(
		"order_id=%s exchange_order_id=%s attempt_id=%s trigger_time=%s",
		orderID,
		exchangeOrderID,
		attempt.AttemptID,
		triggerText,
	)
}

func orderNotificationTriggerTime(attempt repository.OrderAttempt, order *repository.Order) time.Time {
	if order != nil && !order.Time.IsZero() {
		return order.Time
	}
	return attempt.Time
}

func buildPersistedExecution(
	attempt repository.OrderAttempt,
	strategyID int64,
	sessionID string,
	market int32,
	result executor.OrderResult,
	eventTime time.Time,
) (*repository.Order, []repository.OrderFill, error) {
	if err := validateExecutionDecimals(attempt, result); err != nil {
		return nil, nil, err
	}
	now := eventTime.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	localOrderID := nonEmpty(attempt.OrderID, uuid.New().String())
	order := &repository.Order{
		OrderID:                   localOrderID,
		ExchangeOrderID:           result.ExchangeOrderID,
		ClientOrderID:             result.ClientOrderID,
		AttemptID:                 attempt.AttemptID,
		IntentID:                  attempt.IntentID,
		Time:                      now,
		PortfolioID:               attempt.PortfolioID,
		VenueID:                   attempt.VenueID,
		UserID:                    attempt.UserID,
		StrategyID:                strategyID,
		SessionID:                 sessionID,
		Environment:               attempt.Environment,
		Exchange:                  attempt.Exchange,
		Market:                    market,
		PositionSide:              attempt.PositionSide,
		Symbol:                    result.Symbol,
		Side:                      result.Side,
		OrigQtyDecimal:            result.OrigQtyDecimal,
		ExecutedQtyDecimal:        result.ExecutedQtyDecimal,
		RemainingQtyDecimal:       result.RemainingQtyDecimal,
		AvgPriceDecimal:           result.AvgPriceDecimal,
		PriceDecimal:              cloneStringPtr(result.PriceDecimal),
		CumulativeQuoteQtyDecimal: result.CumulativeQuoteQtyDecimal,
		PostOnly:                  attempt.PostOnly,
		GoodTillDate:              attempt.GoodTillDate,
		ReduceOnly:                attempt.ReduceOnly,
		Status:                    result.Status,
		ErrorMessage:              result.ErrorMessage,
	}
	applyRecoveryTracking(order, result, now)

	fills := make([]repository.OrderFill, 0, len(result.Fills))
	for _, fill := range result.Fills {
		fillTime := fill.TradeTime
		if attempt.Environment == environmentBacktest {
			fillTime = now
		}
		fills = append(fills, repository.OrderFill{
			FillID:           uuid.New().String(),
			ExchangeTradeID:  fill.ExchangeTradeID,
			OrderID:          localOrderID,
			ExchangeOrderID:  fill.ExchangeOrderID,
			AttemptID:        attempt.AttemptID,
			IntentID:         attempt.IntentID,
			Time:             fillTime,
			PortfolioID:      attempt.PortfolioID,
			VenueID:          attempt.VenueID,
			UserID:           attempt.UserID,
			Environment:      attempt.Environment,
			Exchange:         attempt.Exchange,
			Market:           market,
			PositionSide:     attempt.PositionSide,
			Symbol:           fill.Symbol,
			Side:             order.Side,
			QtyDecimal:       fill.QtyDecimal,
			FillPriceDecimal: fill.FillPriceDecimal,
			FeeDecimal:       fill.FeeDecimal,
			QuoteQtyDecimal:  fill.QuoteQtyDecimal,
			FeeAsset:         fill.FeeAsset,
			Status:           result.Status,
			StrategyID:       strategyID,
			SessionID:        sessionID,
			ExecutionMark:    cloneExecutionMark(fill.ExecutionMark),
		})
	}
	return order, fills, nil
}

func validateExecutionDecimals(attempt repository.OrderAttempt, result executor.OrderResult) error {
	fills := make([]ordermetrics.RecoveryFillFacts, 0, len(result.Fills))
	for _, fill := range result.Fills {
		fills = append(fills, ordermetrics.RecoveryFillFacts{
			ExchangeTradeID: fill.ExchangeTradeID, ExchangeOrderID: fill.ExchangeOrderID, Symbol: fill.Symbol, QtyDecimal: fill.QtyDecimal,
			FillPriceDecimal: fill.FillPriceDecimal, FeeDecimal: fill.FeeDecimal,
			QuoteQtyDecimal: fill.QuoteQtyDecimal, FeeAsset: fill.FeeAsset, FeeMissing: fill.FeeMissing, TradeTime: fill.TradeTime,
		})
	}
	return ordermetrics.ValidateRecoveryCompleteness(ordermetrics.RecoveryExpectedFacts{
		ExchangeOrderID: attempt.ExchangeOrderID, ClientOrderID: attempt.ClientOrderID,
		Symbol: attempt.Symbol, Side: attempt.Side, OrigQtyDecimal: attempt.RequestedQtyDecimal,
	}, ordermetrics.RecoveryOrderFacts{
		ExchangeOrderID: result.ExchangeOrderID, ClientOrderID: result.ClientOrderID,
		Symbol: result.Symbol, Side: result.Side, Status: result.Status,
		OrigQtyDecimal: result.OrigQtyDecimal, ExecutedQtyDecimal: result.ExecutedQtyDecimal,
		RemainingQtyDecimal: result.RemainingQtyDecimal, AvgPriceDecimal: result.AvgPriceDecimal,
		PriceDecimal: result.PriceDecimal, CumulativeQuoteQtyDecimal: result.CumulativeQuoteQtyDecimal,
	}, fills)
}

func trustedRecoveryExchangeOrderID(attempt repository.OrderAttempt, result executor.OrderResult) string {
	if trusted := strings.TrimSpace(attempt.ExchangeOrderID); trusted != "" {
		return trusted
	}
	candidate := strings.TrimSpace(result.ExchangeOrderID)
	if candidate == "" {
		return ""
	}
	err := ordermetrics.ValidateRecoveryOrderIdentity(ordermetrics.RecoveryExpectedFacts{
		ClientOrderID: attempt.ClientOrderID, Symbol: attempt.Symbol,
		Side: attempt.Side, OrigQtyDecimal: attempt.RequestedQtyDecimal,
	}, ordermetrics.RecoveryOrderFacts{
		ExchangeOrderID: candidate, ClientOrderID: result.ClientOrderID,
		Symbol: result.Symbol, Side: result.Side, Status: result.Status,
		OrigQtyDecimal: result.OrigQtyDecimal,
	})
	if err != nil {
		return ""
	}
	return candidate
}

func scheduleAttemptRecovery(attempt *repository.OrderAttempt, now time.Time) {
	now = now.UTC()
	if attempt.RecoveryStartedAt == nil {
		started := now
		attempt.RecoveryStartedAt = &started
	}
	if attempt.RecoveryDeadlineAt == nil {
		deadline := attempt.RecoveryStartedAt.Add(defaultOrderRecoveryDeadline)
		attempt.RecoveryDeadlineAt = &deadline
	}
	attempt.RecoveryAttempts++
	delay := defaultOrderRecoveryNextCheckDelay
	for retry := 1; retry < attempt.RecoveryAttempts && delay < time.Minute; retry++ {
		delay *= 2
		if delay > time.Minute {
			delay = time.Minute
		}
	}
	next := now.Add(delay)
	attempt.NextRecoveryAt = &next
}

func (s *OrderGRPCService) deferAttemptRecovery(ctx context.Context, attempt repository.OrderAttempt, now time.Time, recoveryErr error) error {
	attempt.Status = attemptStatusRecovering
	attempt.Time = now.UTC()
	scheduleAttemptRecovery(&attempt, attempt.Time)
	attempt.ErrorMessage = nonEmpty(attempt.ErrorMessage, "order recovery remains pending")
	if recoveryErr != nil {
		attempt.RecoveryError = recoveryErr.Error()
	}
	if err := s.repo.FinalizeOrderAttempt(ctx, attempt, nil, nil); err != nil {
		return err
	}
	s.publishOrderNotification(ctx, attempt, nil)
	return nil
}

func (s *OrderGRPCService) expireAttemptRecovery(ctx context.Context, attempt repository.OrderAttempt, now time.Time) error {
	attempt.Status = attemptStatusRecoveryFailed
	attempt.Time = now.UTC()
	attempt.ErrorMessage = "order recovery deadline exceeded"
	attempt.RecoveryError = attempt.ErrorMessage
	attempt.NextRecoveryAt = nil
	if err := s.repo.FinalizeOrderAttempt(ctx, attempt, nil, nil); err != nil {
		return err
	}
	s.publishOrderNotification(ctx, attempt, nil)
	return nil
}

func applyRecoveryTracking(order *repository.Order, result executor.OrderResult, now time.Time) {
	status := recoveryStatusForExecution(result)
	if status == "" {
		return
	}
	startedAt := now
	nextCheckAt := now.Add(defaultOrderRecoveryNextCheckDelay)
	deadlineAt := now.Add(defaultOrderRecoveryDeadline)
	order.RecoveryStatus = status
	order.RecoveryStartedAt = &startedAt
	order.NextCheckAt = &nextCheckAt
	order.RecoveryDeadlineAt = &deadlineAt
	order.LastRecoveryError = strings.TrimSpace(result.ErrorMessage)
}

func recoveryStatusForExecution(result executor.OrderResult) string {
	switch strings.ToUpper(strings.TrimSpace(result.Status)) {
	case "PARTIALLY_FILLED":
		return "PARTIALLY_FILLED"
	case "NEW":
		return "OPEN"
	default:
		return ""
	}
}

func (s *OrderGRPCService) loadPersistedExecution(ctx context.Context, attemptID string) (*repository.Order, []repository.OrderFill) {
	order, err := s.repo.FindOrderByAttempt(ctx, attemptID)
	if err != nil && err != repository.ErrNotFound {
		logger.Error(ctx, "system", fmt.Sprintf("load order by attempt failed: attempt_id=%s err=%v", attemptID, err))
	}
	var orderPtr *repository.Order
	if err == nil {
		orderCopy := order
		orderPtr = &orderCopy
	}
	fills, fillErr := s.repo.ListOrderFillsByAttempt(ctx, attemptID)
	if fillErr != nil {
		logger.Error(ctx, "system", fmt.Sprintf("list fills by attempt failed: attempt_id=%s err=%v", attemptID, fillErr))
		return orderPtr, nil
	}
	return orderPtr, fills
}

func buildPlaceOrderResponse(attempt repository.OrderAttempt, order *repository.Order, fills []repository.OrderFill) *orderv1.PlaceOrderResponse {
	resp := &orderv1.PlaceOrderResponse{
		IntentId:      attempt.IntentID,
		AttemptId:     attempt.AttemptID,
		AttemptStatus: attempt.Status,
		ErrorMessage:  nonEmpty(attempt.ErrorMessage, attempt.RecoveryError),
		ClientOrderId: attempt.ClientOrderID,
	}
	resp.Error = structuredAttemptError(attempt)
	if order != nil {
		resp.Order = toProtoOrder(*order)
	}
	if len(fills) > 0 {
		resp.FillDeltas = make([]*orderv1.OrderFillEntry, 0, len(fills))
		for _, f := range fills {
			resp.FillDeltas = append(resp.FillDeltas, toProtoFill(f))
		}
	}
	return resp
}

func structuredAttemptError(attempt repository.OrderAttempt) *orderv1.OrderErrorDetail {
	message := strings.TrimSpace(nonEmpty(attempt.ErrorMessage, attempt.RecoveryError))
	if message == "" {
		return nil
	}
	spec := orderErrorSpec{message: message, source: "adapter"}
	switch attempt.Status {
	case attemptStatusRiskRejected:
		spec.code = nonEmpty(stableErrorCode(message), "SPOT_RISK_REJECTED")
		spec.filterType = spotFilterType(spec.code)
		spec.source = "risk"
	case attemptStatusRecoveryFailed:
		if message == "order recovery deadline exceeded" {
			spec.code = "ORDER_RECOVERY_DEADLINE_EXCEEDED"
			spec.source = "reconciliation"
			break
		}
		spec.code = "ORDER_ACCEPTANCE_RECOVERY_REQUIRED"
		spec.source = "reconciliation"
		spec.retryable = true
	case attemptStatusUnknown, attemptStatusRecovering:
		spec.code = "ORDER_ACCEPTANCE_RECOVERY_REQUIRED"
		spec.source = "reconciliation"
		spec.retryable = true
	default:
		spec.code = nonEmpty(stableErrorCode(message), "ORDER_ATTEMPT_FAILED")
		classifyPersistedAdapterFailure(&spec, message)
	}
	return &orderv1.OrderErrorDetail{
		Code:        spec.code,
		Message:     spec.message,
		VenueId:     attempt.VenueID,
		Exchange:    attempt.Exchange,
		Market:      attempt.Market,
		Symbol:      strings.ToUpper(strings.TrimSpace(attempt.Symbol)),
		FilterType:  spec.filterType,
		Environment: attempt.Environment,
		Retryable:   spec.retryable,
		Source:      spec.source,
	}
}

func classifyPersistedAdapterFailure(spec *orderErrorSpec, message string) {
	if spec == nil {
		return
	}
	switch spec.code {
	case "BINANCE_NETWORK":
		spec.source = "adapter"
		spec.retryable = true
	case "BINANCE_HTTP":
		spec.source = "exchange"
		statusCode := httpStatusFromErrorMessage(message)
		spec.retryable = statusCode == 429 || statusCode >= 500
	case adapter.CodeSpotAccountPermission, adapter.CodeSpotAccountSignature, adapter.CodeSpotAccountTradingDisabled:
		spec.source = "exchange"
	case "BINANCE_RESPONSE_SCHEMA", adapter.CodeSpotAccountSchema:
		spec.source = "adapter"
	}
}

func stableErrorCode(message string) string {
	message = strings.TrimSpace(message)
	if message == "" {
		return ""
	}
	end := len(message)
	for i, r := range message {
		if r == ':' || r == ' ' {
			end = i
			break
		}
		if !(r == '_' || r == '-' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9') {
			return ""
		}
	}
	code := message[:end]
	if code == "" || strings.ToUpper(code) != code {
		return ""
	}
	return code
}

func httpStatusFromErrorMessage(message string) int {
	const marker = "status="
	index := strings.Index(message, marker)
	if index < 0 {
		return 0
	}
	value := message[index+len(marker):]
	end := 0
	for end < len(value) && value[end] >= '0' && value[end] <= '9' {
		end++
	}
	if end == 0 {
		return 0
	}
	statusCode, _ := strconv.Atoi(value[:end])
	return statusCode
}

func buildRecoveryFailedResponse(attempt repository.OrderAttempt, recoveryErr string) *orderv1.PlaceOrderResponse {
	attempt.Status = attemptStatusRecoveryFailed
	attempt.RecoveryError = recoveryErr
	if strings.TrimSpace(attempt.ErrorMessage) == "" {
		attempt.ErrorMessage = "recovery failed"
	}
	return buildPlaceOrderResponse(attempt, nil, nil)
}

func buildClientOrderID(intentID, attemptID string) string {
	intentPart := strings.ReplaceAll(strings.TrimSpace(intentID), "-", "")
	attemptPart := strings.ReplaceAll(strings.TrimSpace(attemptID), "-", "")
	if len(intentPart) > 12 {
		intentPart = intentPart[:12]
	}
	if len(attemptPart) > 12 {
		attemptPart = attemptPart[:12]
	}
	return fmt.Sprintf("h-%s-%s", intentPart, attemptPart)
}

func normalizeOrderRequestDecimals(req *orderv1.PlaceOrderRequest) (*orderv1.PlaceOrderResponse, error) {
	qty, err := orderrisk.CanonicalUnsignedDecimal(req.GetQtyDecimal())
	if err != nil {
		return decimalRejection(req, "quantity", err), nil
	}

	var price *string
	if req.PriceDecimal != nil {
		normalized, normalizeErr := orderrisk.CanonicalUnsignedDecimal(req.GetPriceDecimal())
		if normalizeErr != nil {
			return decimalRejection(req, "price", normalizeErr), nil
		}
		price = &normalized
	}

	mark, err := orderrisk.CanonicalUnsignedDecimal(req.GetMarkPriceDecimal())
	if err != nil {
		return decimalRejection(req, "mark_price", err), nil
	}

	req.QtyDecimal = qty
	req.PriceDecimal = price
	req.MarkPriceDecimal = mark
	return nil, nil
}

func decimalRejection(req *orderv1.PlaceOrderRequest, field string, err error) *orderv1.PlaceOrderResponse {
	code := "ORDER_DECIMAL_OUT_OF_RANGE"
	return &orderv1.PlaceOrderResponse{
		AttemptStatus: "REJECTED",
		ErrorMessage:  fmt.Sprintf("%s: %s %v", code, field, err),
		Error: &orderv1.OrderErrorDetail{
			Code:        code,
			Message:     fmt.Sprintf("%s %v", field, err),
			Exchange:    req.GetExchange(),
			Market:      req.GetMarket(),
			Symbol:      strings.ToUpper(strings.TrimSpace(req.GetSymbol())),
			Environment: -1,
			Retryable:   false,
			Source:      "preflight",
		},
	}
}

func emitSpotRejectedResponse(ctx context.Context, response *orderv1.PlaceOrderResponse) {
	if response == nil || response.GetError() == nil || response.GetError().GetMarket() != marketSpot {
		return
	}
	switch response.GetAttemptStatus() {
	case "REJECTED", attemptStatusFailed, attemptStatusRiskRejected, attemptStatusRecoveryFailed:
	default:
		return
	}
	detail := response.GetError()
	ordermetrics.EmitSpotOrderRejected(ctx, ordermetrics.SpotRejectionLabels{
		Exchange:    detail.GetExchange(),
		Market:      detail.GetMarket(),
		Environment: detail.GetEnvironment(),
		Code:        detail.GetCode(),
		Source:      detail.GetSource(),
		Retryable:   detail.GetRetryable(),
	})
}

type orderErrorSpec struct {
	code       string
	message    string
	filterType string
	retryable  bool
	source     string
}

func rejectSpotOrder(ctx context.Context, req *orderv1.PlaceOrderRequest, meta portfoliometa.Meta, spec orderErrorSpec) *orderv1.PlaceOrderResponse {
	response := &orderv1.PlaceOrderResponse{
		AttemptStatus: "REJECTED",
		ErrorMessage:  spec.code + ": " + spec.message,
		Error: &orderv1.OrderErrorDetail{
			Code:        spec.code,
			Message:     spec.message,
			VenueId:     meta.VenueID,
			Exchange:    meta.Exchange,
			Market:      meta.Market,
			Symbol:      strings.ToUpper(strings.TrimSpace(req.GetSymbol())),
			FilterType:  spec.filterType,
			Environment: meta.Environment,
			Retryable:   spec.retryable,
			Source:      spec.source,
		},
	}
	ordermetrics.EmitSpotOrderRejected(ctx, ordermetrics.SpotRejectionLabels{
		Exchange:    meta.Exchange,
		Market:      meta.Market,
		Environment: meta.Environment,
		Code:        spec.code,
		Source:      spec.source,
		Retryable:   spec.retryable,
	})
	return response
}

func classifySpotRiskError(err error) orderErrorSpec {
	spec := orderErrorSpec{
		code: "SPOT_RISK_FACTS_UNAVAILABLE", message: err.Error(), source: "adapter",
	}
	var adapterErr adapter.Error
	if errors.As(err, &adapterErr) {
		spec.code = nonEmpty(adapterErr.Code, spec.code)
		spec.retryable = adapterErr.Retryable
		if adapterErr.HTTPStatus != 0 {
			spec.source = "exchange"
		}
		return spec
	}
	var metadataErr adapter.SpotMetadataError
	if errors.As(err, &metadataErr) {
		spec.code = nonEmpty(metadataErr.Code, spec.code)
		return spec
	}
	if errors.Is(err, orderrisk.ErrSpotBacktestFactsUnavailable) {
		spec.code = "SPOT_BACKTEST_FACTS_UNAVAILABLE"
		spec.source = "risk"
	}
	return spec
}

func spotFilterType(code string) string {
	code = strings.ToUpper(strings.TrimSpace(code))
	if strings.HasPrefix(code, "SPOT_FILTER_UNSUPPORTED:") {
		return strings.TrimPrefix(code, "SPOT_FILTER_UNSUPPORTED:")
	}
	switch code {
	case "SPOT_PRICE_FILTER":
		return "PRICE_FILTER"
	case "SPOT_LOT_SIZE":
		return "LOT_SIZE"
	case "SPOT_MARKET_LOT_SIZE":
		return "MARKET_LOT_SIZE"
	case "SPOT_MIN_NOTIONAL":
		return "MIN_NOTIONAL"
	case "SPOT_NOTIONAL":
		return "NOTIONAL"
	case "SPOT_PERCENT_PRICE":
		return "PERCENT_PRICE"
	case "SPOT_PERCENT_PRICE_BY_SIDE":
		return "PERCENT_PRICE_BY_SIDE"
	case "SPOT_MAX_POSITION":
		return "MAX_POSITION"
	case "SPOT_MAX_ASSET":
		return "MAX_ASSET"
	case "SPOT_MAX_NUM_ORDERS":
		return "MAX_NUM_ORDERS"
	default:
		return ""
	}
}

func cloneStringPtr(value *string) *string {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func toProtoIntent(item repository.OrderIntent) *orderv1.OrderIntentEntry {
	out := &orderv1.OrderIntentEntry{
		Time:                timestamppb.New(item.Time),
		IntentId:            item.IntentID,
		PortfolioId:         item.PortfolioID,
		VenueId:             item.VenueID,
		Symbol:              item.Symbol,
		Side:                item.Side,
		StrategyId:          item.StrategyID,
		Environment:         item.Environment,
		Exchange:            item.Exchange,
		Market:              item.Market,
		PositionSide:        item.PositionSide,
		SessionId:           item.SessionID,
		Status:              item.Status,
		RejectCode:          item.RejectCode,
		RejectMessage:       item.RejectMessage,
		PostOnly:            item.PostOnly,
		GoodTillDate:        timestampPtrOrNil(item.GoodTillDate),
		ReduceOnly:          item.ReduceOnly,
		RequestedQtyDecimal: item.RequestedQtyDecimal,
	}
	if item.RequestedPriceDecimal != nil {
		out.RequestedPriceDecimal = cloneStringPtr(item.RequestedPriceDecimal)
	}
	return out
}

func toProtoAttempt(item repository.OrderAttempt) *orderv1.OrderAttemptEntry {
	out := &orderv1.OrderAttemptEntry{
		Time:                timestamppb.New(item.Time),
		AttemptId:           item.AttemptID,
		IntentId:            item.IntentID,
		OrderId:             item.OrderID,
		ExchangeOrderId:     item.ExchangeOrderID,
		PortfolioId:         item.PortfolioID,
		Symbol:              item.Symbol,
		Side:                item.Side,
		Status:              item.Status,
		Environment:         item.Environment,
		ErrorMessage:        item.ErrorMessage,
		StrategyId:          item.StrategyID,
		Market:              item.Market,
		SessionId:           item.SessionID,
		ClientOrderId:       item.ClientOrderID,
		RecoveryError:       item.RecoveryError,
		VenueId:             item.VenueID,
		Exchange:            item.Exchange,
		PositionSide:        item.PositionSide,
		RiskStatus:          item.RiskStatus,
		RiskReasonsJson:     item.RiskReasonsJSON,
		PostOnly:            item.PostOnly,
		GoodTillDate:        timestampPtrOrNil(item.GoodTillDate),
		ReduceOnly:          item.ReduceOnly,
		RequestedQtyDecimal: item.RequestedQtyDecimal,
		MarkPriceDecimal:    item.MarkPriceDecimal,
	}
	if item.RequestedPriceDecimal != nil {
		out.RequestedPriceDecimal = cloneStringPtr(item.RequestedPriceDecimal)
	}
	return out
}

func toProtoOrder(item repository.Order) *orderv1.ExchangeOrderEntry {
	out := &orderv1.ExchangeOrderEntry{
		Time:                      timestamppb.New(item.Time),
		OrderId:                   item.OrderID,
		ExchangeOrderId:           item.ExchangeOrderID,
		ClientOrderId:             item.ClientOrderID,
		AttemptId:                 item.AttemptID,
		IntentId:                  item.IntentID,
		PortfolioId:               item.PortfolioID,
		Symbol:                    item.Symbol,
		Side:                      item.Side,
		Status:                    item.Status,
		Environment:               item.Environment,
		ErrorMessage:              item.ErrorMessage,
		StrategyId:                item.StrategyID,
		Market:                    item.Market,
		SessionId:                 item.SessionID,
		VenueId:                   item.VenueID,
		Exchange:                  item.Exchange,
		PositionSide:              item.PositionSide,
		PostOnly:                  item.PostOnly,
		GoodTillDate:              timestampPtrOrNil(item.GoodTillDate),
		ReduceOnly:                item.ReduceOnly,
		RecoveryStatus:            item.RecoveryStatus,
		NextCheckAt:               timestampPtrOrNil(item.NextCheckAt),
		RecoveryDeadlineAt:        timestampPtrOrNil(item.RecoveryDeadlineAt),
		LastRecoveryError:         item.LastRecoveryError,
		ForceClosedAt:             timestampPtrOrNil(item.ForceClosedAt),
		OrigQtyDecimal:            item.OrigQtyDecimal,
		ExecutedQtyDecimal:        item.ExecutedQtyDecimal,
		RemainingQtyDecimal:       item.RemainingQtyDecimal,
		AvgPriceDecimal:           item.AvgPriceDecimal,
		CumulativeQuoteQtyDecimal: item.CumulativeQuoteQtyDecimal,
	}
	if item.PriceDecimal != nil {
		out.PriceDecimal = cloneStringPtr(item.PriceDecimal)
	}
	return out
}

func toProtoFill(item repository.OrderFill) *orderv1.OrderFillEntry {
	return &orderv1.OrderFillEntry{
		Time:             timestamppb.New(item.Time),
		FillId:           item.FillID,
		ExchangeTradeId:  item.ExchangeTradeID,
		OrderId:          item.OrderID,
		ExchangeOrderId:  item.ExchangeOrderID,
		AttemptId:        item.AttemptID,
		IntentId:         item.IntentID,
		PortfolioId:      item.PortfolioID,
		Symbol:           item.Symbol,
		Side:             item.Side,
		Status:           item.Status,
		Environment:      item.Environment,
		StrategyId:       item.StrategyID,
		Market:           item.Market,
		SessionId:        item.SessionID,
		VenueId:          item.VenueID,
		Exchange:         item.Exchange,
		PositionSide:     item.PositionSide,
		FeeAsset:         item.FeeAsset,
		QtyDecimal:       item.QtyDecimal,
		FillPriceDecimal: item.FillPriceDecimal,
		FeeDecimal:       item.FeeDecimal,
		QuoteQtyDecimal:  item.QuoteQtyDecimal,
		ExecutionMark:    toProtoExecutionMark(item.ExecutionMark),
	}
}

func toProtoLifecycleEvent(item lifecycle.Event) *orderv1.OrderLifecycleEventEntry {
	return &orderv1.OrderLifecycleEventEntry{
		EventId:         item.EventID,
		SessionId:       item.SessionID,
		PortfolioId:     item.PortfolioID,
		VenueId:         item.VenueID,
		Environment:     item.Environment,
		Exchange:        item.Exchange,
		Market:          item.Market,
		PositionSide:    item.PositionSide,
		Side:            item.Side,
		IntentId:        item.IntentID,
		AttemptId:       item.AttemptID,
		OrderId:         item.OrderID,
		ExchangeOrderId: item.ExchangeOrderID,
		ExchangeTradeId: item.ExchangeTradeID,
		EventType:       item.EventType,
		EventSource:     item.EventSource,
		OrderStatus:     item.OrderStatus,
		FillDelta: &orderv1.FillDeltaEntry{
			ExchangeTradeId:  item.FillDelta.ExchangeTradeID,
			ExchangeOrderId:  item.FillDelta.ExchangeOrderID,
			Symbol:           item.FillDelta.Symbol,
			FeeAsset:         item.FillDelta.FeeAsset,
			FeeMissing:       item.FillDelta.FeeMissing,
			TradeTime:        timestampOrNil(item.FillDelta.TradeTime),
			QtyDecimal:       item.FillDelta.QtyDecimal,
			FillPriceDecimal: item.FillDelta.FillPriceDecimal,
			FeeDecimal:       item.FillDelta.FeeDecimal,
			QuoteQtyDecimal:  item.FillDelta.QuoteQtyDecimal,
			ExecutionMark:    toProtoExecutionMark(item.FillDelta.ExecutionMark),
		},
		OrderState: &orderv1.OrderStateEntry{
			ExchangeOrderId:           item.OrderState.ExchangeOrderID,
			ClientOrderId:             item.OrderState.ClientOrderID,
			Symbol:                    item.OrderState.Symbol,
			Status:                    item.OrderState.Status,
			UpdatedAt:                 timestampOrNil(item.OrderState.UpdatedAt),
			OrigQtyDecimal:            item.OrderState.OrigQtyDecimal,
			ExecutedQtyDecimal:        item.OrderState.ExecutedQtyDecimal,
			RemainingQtyDecimal:       item.OrderState.RemainingQtyDecimal,
			AvgPriceDecimal:           item.OrderState.AvgPriceDecimal,
			PriceDecimal:              cloneStringPtr(item.OrderState.PriceDecimal),
			CumulativeQuoteQtyDecimal: item.OrderState.CumulativeQuoteQtyDecimal,
		},
		OccurredAt: timestampOrNil(item.OccurredAt),
		CreatedAt:  timestampOrNil(item.CreatedAt),
	}
}

func timestampOrNil(value time.Time) *timestamppb.Timestamp {
	if value.IsZero() {
		return nil
	}
	return timestamppb.New(value)
}

func cloneExecutionMark(mark *lifecycle.ExecutionMark) *lifecycle.ExecutionMark {
	if mark == nil {
		return nil
	}
	copyMark := *mark
	return &copyMark
}

func toProtoExecutionMark(mark *lifecycle.ExecutionMark) *orderv1.ExecutionMarkEntry {
	if mark == nil {
		return nil
	}
	return &orderv1.ExecutionMarkEntry{
		PriceDecimal: mark.PriceDecimal,
		ObservedAt:   timestampOrNil(mark.ObservedAt),
		ReceivedAt:   timestampOrNil(mark.ReceivedAt),
		Source:       mark.Source,
	}
}

func timestampPtrOrNil(value *time.Time) *timestamppb.Timestamp {
	if value == nil {
		return nil
	}
	return timestampOrNil(*value)
}

func marketTimeOrNow(value *timestamppb.Timestamp, fallback time.Time) time.Time {
	if value == nil || value.CheckValid() != nil {
		return fallback.UTC()
	}
	out := value.AsTime().UTC()
	if out.IsZero() {
		return fallback.UTC()
	}
	return out
}

func nonEmpty(v, fallback string) string {
	if strings.TrimSpace(v) == "" {
		return fallback
	}
	return v
}

func logSaveFailure(ctx context.Context, msg string, err error) {
	logger.Error(ctx, "system", fmt.Sprintf("%s: %v", msg, err))
}

func validateRouteRequest(exchange, market int32, positionSide portfoliov1.FuturesPositionSide) error {
	switch exchange {
	case exchangeBinance, exchangeOKX:
	default:
		return status.Errorf(codes.InvalidArgument, "unsupported exchange: %d", exchange)
	}
	switch market {
	case marketSpot, marketPerpetualFutures, marketDeliveryFutures:
	default:
		return status.Errorf(codes.InvalidArgument, "unsupported market: %d", market)
	}
	switch positionSide {
	case positionSideBoth, positionSideLong, positionSideShort:
		return nil
	default:
		return status.Errorf(codes.InvalidArgument, "unsupported position_side: %d", positionSide)
	}
}

func normalizeOrderSide(side string) (string, error) {
	normalized := strings.ToUpper(strings.TrimSpace(side))
	switch normalized {
	case "BUY", "SELL":
		return normalized, nil
	default:
		return "", status.Errorf(codes.InvalidArgument, "unsupported order side: %q", side)
	}
}

func normalizeOrderContract(req *orderv1.PlaceOrderRequest) (int32, string, string, error) {
	orderType := strings.ToUpper(strings.TrimSpace(req.GetOrderType()))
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
			return 0, "", "", status.Error(codes.InvalidArgument, "market order must not set price")
		}
		if req.GetPostOnly() {
			return 0, "", "", status.Error(codes.InvalidArgument, "market order must not set post_only")
		}
		if strings.TrimSpace(req.GetTimeInForce()) != "" {
			return 0, "", "", status.Error(codes.InvalidArgument, "market order must not set time_in_force")
		}
		if req.GetGoodTillDate() != nil {
			return 0, "", "", status.Error(codes.InvalidArgument, "market order must not set good_till_date")
		}
		return orderTypeMarket, "MARKET", "", nil
	case "LIMIT":
		if req.PriceDecimal == nil {
			return 0, "", "", status.Error(codes.InvalidArgument, "limit order requires positive price")
		}
		priceIsZero, err := orderrisk.DecimalIsZero(req.GetPriceDecimal())
		if err != nil || priceIsZero {
			return 0, "", "", status.Error(codes.InvalidArgument, "limit order requires positive price")
		}
		tif := strings.ToUpper(strings.TrimSpace(req.GetTimeInForce()))
		if tif == "" {
			tif = "GTC"
		}
		if tif == "GTD" && req.GetGoodTillDate() == nil {
			return 0, "", "", status.Error(codes.InvalidArgument, "gtd limit order requires good_till_date")
		}
		if tif != "GTC" && tif != "IOC" && tif != "FOK" && tif != "GTD" {
			return 0, "", "", status.Errorf(codes.FailedPrecondition, "unsupported time_in_force: %s", tif)
		}
		return orderTypeLimit, "LIMIT", tif, nil
	default:
		return 0, "", "", status.Errorf(codes.FailedPrecondition, "unsupported order_type: %s", orderType)
	}
}

func isAuditableOrderContractError(err error) bool {
	return status.Code(err) == codes.FailedPrecondition
}

func statusMessage(err error) string {
	if st, ok := status.FromError(err); ok {
		return st.Message()
	}
	return err.Error()
}

func orderTypeCodeForRejectedContract(req *orderv1.PlaceOrderRequest) int32 {
	switch strings.ToUpper(strings.TrimSpace(req.GetOrderType())) {
	case "LIMIT":
		return orderTypeLimit
	case "MARKET":
		return orderTypeMarket
	default:
		if req.PriceDecimal != nil {
			return orderTypeLimit
		}
		return orderTypeMarket
	}
}

func validatePositionSide(meta portfoliometa.Meta, positionSide portfoliov1.FuturesPositionSide) error {
	if meta.Market == marketSpot {
		if positionSide != positionSideBoth {
			return status.Error(codes.InvalidArgument, "spot orders must not set position_side")
		}
		return nil
	}
	switch strings.ToLower(strings.TrimSpace(meta.PositionMode)) {
	case "hedge":
		if positionSide != positionSideLong && positionSide != positionSideShort {
			return status.Error(codes.InvalidArgument, "hedge futures orders must use position_side=LONG or SHORT")
		}
	case "one_way":
		if positionSide != positionSideBoth {
			return status.Error(codes.InvalidArgument, "one-way futures orders must use position_side=BOTH")
		}
	default:
		return status.Error(codes.FailedPrecondition, "unsupported futures position mode")
	}
	return nil
}

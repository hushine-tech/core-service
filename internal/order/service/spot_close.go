package service

import (
	"context"
	"strings"

	"github.com/hushine-tech/core-service/gen/orderv1"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/order/spotclose"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *OrderGRPCService) CloseSpotTargets(ctx context.Context, req *orderv1.CloseSpotTargetsRequest) (*orderv1.CloseSpotTargetsResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if req.GetUserId() <= 0 || req.GetPortfolioId() <= 0 || req.GetStrategyId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id, portfolio_id, and strategy_id are required")
	}
	if strings.TrimSpace(req.GetSessionId()) == "" || strings.TrimSpace(req.GetOperationId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id and operation_id are required")
	}
	if len(req.GetTargets()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "at least one Spot close target is required")
	}
	if s == nil || s.spotClosePlanner == nil || s.spotAdmissionGuard == nil {
		return nil, status.Error(codes.FailedPrecondition, "Spot close planner/admission guard is not configured")
	}
	targets := make([]spotclose.Target, 0, len(req.GetTargets()))
	for _, raw := range req.GetTargets() {
		if raw == nil {
			return nil, status.Error(codes.InvalidArgument, "Spot close target is required")
		}
		targets = append(targets, spotclose.Target{
			VenueID: raw.GetVenueId(), Exchange: domain.Exchange(raw.GetExchange()),
			Market: domain.Market(raw.GetMarket()), Symbol: strings.ToUpper(strings.TrimSpace(raw.GetSymbol())),
		})
	}
	result, err := s.spotClosePlanner.Close(ctx, spotclose.Request{
		UserID: req.GetUserId(), PortfolioID: req.GetPortfolioId(), StrategyID: req.GetStrategyId(),
		SessionID: strings.TrimSpace(req.GetSessionId()), OperationID: strings.TrimSpace(req.GetOperationId()),
		Targets: targets,
	})
	if err != nil && result.Code == spotclose.CodeReconciliationPersist {
		return nil, status.Error(codes.Internal, spotclose.CodeReconciliationPersist)
	}
	return closeSpotTargetsResponse(result), nil
}

func closeSpotTargetsResponse(result spotclose.Result) *orderv1.CloseSpotTargetsResponse {
	response := &orderv1.CloseSpotTargetsResponse{
		Status: result.Status, Code: result.Code,
		FinalSnapshots:         append(result.FinalSnapshots[:0:0], result.FinalSnapshots...),
		ReconciliationRunId:    result.ReconciliationRunID,
		ReconciliationRequired: result.ReconciliationRequired,
		OperationId:            result.OperationID,
	}
	for _, item := range result.Results {
		response.Results = append(response.Results, &orderv1.SpotCloseTargetResult{
			Target: &orderv1.SpotCloseTarget{
				VenueId: item.Target.VenueID, Exchange: int32(item.Target.Exchange),
				Market: int32(item.Target.Market), Symbol: item.Target.Symbol,
			},
			BaseAsset: item.BaseAsset, PlannedQtyDecimal: item.PlannedQtyDecimal,
			OrderId: item.OrderID, Status: item.Status, Code: item.Code, Message: item.Message,
		})
	}
	return response
}

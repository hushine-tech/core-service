package service

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
	"github.com/hushine-tech/core-service/internal/repository"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const validCode = `
class MyStrategy:
    def on_market_data(self, data, wallet):
        return None
`

const validAnnotatedCode = `
from strategy_service.types import MarketData, OrderDecision

class MyStrategy:
    def on_market_data(
        self,
        data: MarketData,
        wallet,
    ) -> OrderDecision | None:
        return None
`

const strategyTestUserID int64 = 11

func TestPortfolioProtoInitialStatusDescriptor(t *testing.T) {
	request := portfoliov1.File_portfolio_service_proto.Messages().ByName("SaveSessionRequest")
	if request == nil {
		t.Fatal("SaveSessionRequest is missing")
	}
	field := request.Fields().ByName("initial_status")
	if field == nil {
		t.Fatal("SaveSessionRequest.initial_status is missing")
	}
	if field.Number() != 15 {
		t.Fatalf("SaveSessionRequest.initial_status tag = %d, want 15", field.Number())
	}
	if userID := request.Fields().ByName("user_id"); userID == nil || userID.Number() != 100 {
		t.Fatalf("SaveSessionRequest.user_id = %v, want tag 100", userID)
	}
}

func TestPortfolioProtoExposesOnlyCurrentSnapshotRPCs(t *testing.T) {
	service := portfoliov1.File_portfolio_service_proto.Services().ByName("PortfolioService")
	if service == nil {
		t.Fatal("PortfolioService is missing")
	}
	if method := service.Methods().ByName("UpdatePortfolioSnapshot"); method != nil {
		t.Fatalf("removed UpdatePortfolioSnapshot RPC still exists at index %d", method.Index())
	}
	for _, methodName := range []protoreflect.Name{"GetPortfolioSnapshot", "UpdatePortfolioWalletState"} {
		if service.Methods().ByName(methodName) == nil {
			t.Fatalf("current %s RPC is missing", methodName)
		}
	}
	for _, messageName := range []protoreflect.Name{"UpdatePortfolioSnapshotRequest", "UpdatePortfolioSnapshotResponse"} {
		if message := portfoliov1.File_portfolio_service_proto.Messages().ByName(messageName); message != nil {
			t.Fatalf("removed %s message still exists", messageName)
		}
	}
}

func TestPortfolioProtoSessionWideLeverageFieldsDoNotExist(t *testing.T) {
	for _, messageName := range []string{
		"PreflightStrategySessionRequest",
		"StrategySessionEntry",
		"SaveSessionRequest",
	} {
		message := portfoliov1.File_portfolio_service_proto.Messages().ByName(protoreflect.Name(messageName))
		if message == nil {
			t.Errorf("%s is missing", messageName)
			continue
		}
		if field := message.Fields().ByName("leverage"); field != nil {
			t.Errorf("%s.leverage still exists at tag %d", messageName, field.Number())
		}
	}
}

func TestPortfolioProtoStrategyLaunchIdentityAndStatusCASDescriptors(t *testing.T) {
	session := portfoliov1.File_portfolio_service_proto.Messages().ByName("StrategySessionEntry")
	if session == nil {
		t.Fatal("StrategySessionEntry is missing")
	}
	if field := session.Fields().ByName("launch_operation_id"); field == nil || field.Number() != 27 {
		t.Fatalf("StrategySessionEntry.launch_operation_id = %v, want tag 27", field)
	}

	update := portfoliov1.File_portfolio_service_proto.Messages().ByName("UpdateSessionRequest")
	if update == nil {
		t.Fatal("UpdateSessionRequest is missing")
	}
	if field := update.Fields().ByName("expected_status"); field == nil || field.Number() != 7 {
		t.Fatalf("UpdateSessionRequest.expected_status = %v, want tag 7", field)
	}
}

// strategyStubRepo extends stubRepo with controllable strategy operations.
type strategyStubRepo struct {
	stubRepo
	strategies      []domain.Strategy
	nextID          int64
	portfolioStrats []domain.PortfolioStrategy
	stratErr        error
}

type sessionStubRepo struct {
	stubRepo
	sessions map[string]domain.StrategySession
}

func newSessionStubRepo() *sessionStubRepo {
	return &sessionStubRepo{sessions: make(map[string]domain.StrategySession)}
}

func TestStrategySessionReadPathsExposeTargetFactsWithoutCollapsingMixedFacts(t *testing.T) {
	previousBTC, previousETH := int32(3), int32(7)
	mixed := domain.StrategySession{
		SessionID: "session-mixed-facts", PortfolioID: 11, UserID: strategyTestUserID,
		StrategyID: 41, Environment: domain.EnvironmentDemo, Status: "pending",
		RuntimeID: "runtime-1", LaunchOperationID: "launch-mixed-facts",
		TargetFacts: []domain.SessionTargetFact{
			{SessionID: "session-mixed-facts", VenueID: 22, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures, Symbol: "BTCUSDT", EffectiveLeverage: 5, LeverageSource: "strategy_default", PreviousLeverage: &previousBTC, ConfirmedLeverage: 5, RequiredMarginMode: "cross", ConfirmedMarginMode: "cross", RequiredPositionMode: "one_way", ConfirmedPositionMode: "one_way"},
			{SessionID: "session-mixed-facts", VenueID: 22, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures, Symbol: "ETHUSDT", EffectiveLeverage: 10, LeverageSource: "order_target", PreviousLeverage: &previousETH, ConfirmedLeverage: 10, RequiredMarginMode: "isolated", ConfirmedMarginMode: "isolated", RequiredPositionMode: "hedge", ConfirmedPositionMode: "hedge"},
		},
	}

	for _, read := range []struct {
		name string
		call func(*PortfolioGRPCService) (*portfoliov1.StrategySessionEntry, error)
	}{
		{name: "Get", call: func(service *PortfolioGRPCService) (*portfoliov1.StrategySessionEntry, error) {
			resp, err := service.GetSession(context.Background(), &portfoliov1.GetSessionRequest{SessionId: mixed.SessionID, UserId: strategyTestUserID})
			if err != nil {
				return nil, err
			}
			return resp.GetSession(), nil
		}},
		{name: "List", call: func(service *PortfolioGRPCService) (*portfoliov1.StrategySessionEntry, error) {
			resp, err := service.ListSessions(context.Background(), &portfoliov1.ListSessionsRequest{PortfolioId: 11, UserId: strategyTestUserID})
			if err != nil {
				return nil, err
			}
			if len(resp.GetSessions()) != 1 {
				return nil, fmt.Errorf("sessions = %d, want 1", len(resp.GetSessions()))
			}
			return resp.GetSessions()[0], nil
		}},
	} {
		t.Run(read.name, func(t *testing.T) {
			repo := newSessionStubRepo()
			repo.sessions[mixed.SessionID] = mixed
			entry, err := read.call(NewPortfolioGRPCService(repo, nil, nil, nil))
			if err != nil {
				t.Fatal(err)
			}
			if len(entry.GetTargetLeverageFacts()) != 2 {
				t.Fatalf("mixed Session facts = %+v", entry.GetTargetLeverageFacts())
			}
			if entry.GetLaunchOperationId() != "launch-mixed-facts" {
				t.Fatalf("mixed Session launch operation = %q", entry.GetLaunchOperationId())
			}
			if entry.GetTargetLeverageFacts()[0].GetSymbol() != "BTCUSDT" || entry.GetTargetLeverageFacts()[0].GetEffectiveLeverage() != 5 ||
				entry.GetTargetLeverageFacts()[1].GetSymbol() != "ETHUSDT" || entry.GetTargetLeverageFacts()[1].GetEffectiveLeverage() != 10 {
				t.Fatalf("mixed Session facts = %+v", entry.GetTargetLeverageFacts())
			}
			if entry.GetTargetLeverageFacts()[0].GetRequiredMarginMode() != "cross" ||
				entry.GetTargetLeverageFacts()[0].GetConfirmedPositionMode() != "one_way" ||
				entry.GetTargetLeverageFacts()[1].GetRequiredMarginMode() != "isolated" ||
				entry.GetTargetLeverageFacts()[1].GetConfirmedPositionMode() != "hedge" {
				t.Fatalf("mixed Session mode facts = %+v", entry.GetTargetLeverageFacts())
			}
		})
	}

}

func TestGetSessionSpotSessionHasNoFuturesLeverageFacts(t *testing.T) {
	repo := newSessionStubRepo()
	repo.sessions["coordinated-spot"] = domain.StrategySession{
		SessionID: "coordinated-spot", PortfolioID: 11, UserID: strategyTestUserID,
		StrategyID: 41, Environment: domain.EnvironmentDemo, Status: "pending",
		RuntimeID: "runtime-1", LaunchOperationID: "launch-spot",
	}
	service := NewPortfolioGRPCService(repo, nil, nil, nil)

	spot, err := service.GetSession(context.Background(), &portfoliov1.GetSessionRequest{
		SessionId: "coordinated-spot", UserId: strategyTestUserID,
	})
	if err != nil {
		t.Fatalf("GetSession coordinated Spot: %v", err)
	}
	if got := spot.GetSession(); len(got.GetTargetLeverageFacts()) != 0 || got.GetLaunchOperationId() != "launch-spot" {
		t.Fatalf("coordinated Spot facts/launch = %+v/%q, want empty/launch-spot", got.GetTargetLeverageFacts(), got.GetLaunchOperationId())
	}
}

func TestUpdateSessionPreservesOptionalIndicatorFinalizationPending(t *testing.T) {
	repo := newSessionStubRepo()
	repo.sessions["session-finalization-pending"] = domain.StrategySession{
		SessionID:                    "session-finalization-pending",
		Status:                       "running",
		RuntimeID:                    "runtime-1",
		IndicatorFinalizationPending: true,
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	if _, err := svc.UpdateSession(
		context.Background(),
		&portfoliov1.UpdateSessionRequest{
			SessionId: "session-finalization-pending",
			Status:    "running",
			RuntimeId: "runtime-1",
		},
	); err != nil {
		t.Fatal(err)
	}
	if !repo.sessions["session-finalization-pending"].IndicatorFinalizationPending {
		t.Fatal("omitted optional field cleared finalization pending")
	}

	if _, err := svc.UpdateSession(
		context.Background(),
		&portfoliov1.UpdateSessionRequest{
			SessionId:                    "session-finalization-pending",
			Status:                       "running",
			RuntimeId:                    "runtime-1",
			IndicatorFinalizationPending: proto.Bool(false),
		},
	); err != nil {
		t.Fatal(err)
	}
	if repo.sessions["session-finalization-pending"].IndicatorFinalizationPending {
		t.Fatal("explicit false did not clear finalization pending")
	}
}

func TestUpdateSessionExpectedStatusCASDoesNotOverwriteAcceptedRunning(t *testing.T) {
	repo := newSessionStubRepo()
	repo.sessions["session-startup-race"] = domain.StrategySession{
		SessionID: "session-startup-race",
		Status:    "pending",
		RuntimeID: "runtime-1",
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	if _, err := svc.UpdateSession(context.Background(), &portfoliov1.UpdateSessionRequest{
		SessionId:      "session-startup-race",
		Status:         "running",
		RuntimeId:      "runtime-1",
		ExpectedStatus: "pending",
	}); err != nil {
		t.Fatalf("pending -> running CAS: %v", err)
	}
	if _, err := svc.UpdateSession(context.Background(), &portfoliov1.UpdateSessionRequest{
		SessionId:      "session-startup-race",
		Status:         "failed",
		RuntimeId:      "runtime-1",
		ExpectedStatus: "pending",
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("late pending -> failed CAS code = %v, want NotFound (err=%v)", status.Code(err), err)
	}
	if got := repo.sessions["session-startup-race"].Status; got != "running" {
		t.Fatalf("late cleanup changed accepted status to %q", got)
	}
}

func TestUpdateSessionRejectsInvalidExpectedStatus(t *testing.T) {
	repo := newSessionStubRepo()
	repo.sessions["session-invalid-expected"] = domain.StrategySession{
		SessionID: "session-invalid-expected",
		Status:    "pending",
		RuntimeID: "runtime-1",
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.UpdateSession(context.Background(), &portfoliov1.UpdateSessionRequest{
		SessionId:      "session-invalid-expected",
		Status:         "running",
		RuntimeId:      "runtime-1",
		ExpectedStatus: "pendign",
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid expected_status code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
	if got := repo.sessions["session-invalid-expected"].Status; got != "pending" {
		t.Fatalf("invalid expected_status mutated Session to %q", got)
	}
}

func (r *sessionStubRepo) SaveSession(_ context.Context, s domain.StrategySession) error {
	for _, existing := range r.sessions {
		if existing.PortfolioID == s.PortfolioID && (existing.Status == "running" || existing.Status == "stopping") {
			return repository.ErrConflict
		}
	}
	s.UserID = strategyTestUserID
	if s.CreatedAt.IsZero() {
		s.CreatedAt = time.Now().UTC()
	}
	r.sessions[s.SessionID] = s
	return nil
}

func (r *sessionStubRepo) UpdateSession(_ context.Context, sessionID string, status string, barsProcessed int, errMsg string, runtimeID string) error {
	s, ok := r.sessions[sessionID]
	if !ok {
		return repository.ErrNotFound
	}
	if runtimeID != "" && s.RuntimeID != runtimeID {
		return repository.ErrNotFound
	}
	s.Status = status
	s.BarsProcessed = barsProcessed
	s.Error = errMsg
	r.sessions[sessionID] = s
	return nil
}

func (r *sessionStubRepo) UpdateSessionWithIndicatorFinalization(
	ctx context.Context,
	sessionID string,
	status string,
	barsProcessed int,
	sessionError repository.SessionError,
	runtimeID string,
	indicatorFinalizationPending *bool,
	expectedStatus string,
) error {
	if expectedStatus != "" {
		session, ok := r.sessions[sessionID]
		if !ok || !sameSessionStatus(session.Status, expectedStatus) {
			return repository.ErrNotFound
		}
	}
	if err := r.UpdateSession(
		ctx,
		sessionID,
		status,
		barsProcessed,
		sessionError.Text,
		runtimeID,
	); err != nil {
		return err
	}
	session := r.sessions[sessionID]
	session.ErrorCode = sessionError.Code
	session.ErrorMessage = sessionError.Message
	session.ErrorDetailJSON = sessionError.DetailJSON
	r.sessions[sessionID] = session
	if indicatorFinalizationPending != nil {
		session := r.sessions[sessionID]
		session.IndicatorFinalizationPending = *indicatorFinalizationPending
		r.sessions[sessionID] = session
	}
	return nil
}

func (r *sessionStubRepo) GetSession(_ context.Context, sessionID string, userID int64) (domain.StrategySession, error) {
	s, ok := r.sessions[sessionID]
	if !ok {
		return domain.StrategySession{}, repository.ErrNotFound
	}
	if userID > 0 && s.UserID != userID {
		return domain.StrategySession{}, repository.ErrNotFound
	}
	return s, nil
}

func (r *sessionStubRepo) ListSessions(_ context.Context, portfolioID, userID int64, limit, offset int) ([]domain.StrategySession, error) {
	_ = offset
	out := make([]domain.StrategySession, 0, len(r.sessions))
	for _, s := range r.sessions {
		if portfolioID > 0 && s.PortfolioID != portfolioID {
			continue
		}
		if userID > 0 && s.UserID != userID {
			continue
		}
		out = append(out, s)
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (r *sessionStubRepo) ListSessionsPage(ctx context.Context, filter repository.SessionListFilter) ([]domain.StrategySession, repository.PageMeta, error) {
	out, err := r.ListSessions(ctx, filter.PortfolioID, filter.UserID, 0, 0)
	if err != nil {
		return nil, repository.PageMeta{}, err
	}
	filtered := make([]domain.StrategySession, 0, len(out))
	for _, s := range out {
		if filter.RuntimeID != "" && s.RuntimeID != filter.RuntimeID {
			continue
		}
		if filter.StrategyID > 0 && s.StrategyID != filter.StrategyID {
			continue
		}
		if filter.EnvironmentSet && s.Environment != filter.Environment {
			continue
		}
		if filter.Status != "" && s.Status != filter.Status {
			continue
		}
		filtered = append(filtered, s)
	}
	total := len(filtered)
	offset := filter.Offset
	if offset > total {
		offset = total
	}
	end := total
	if filter.Limit > 0 && offset+filter.Limit < end {
		end = offset + filter.Limit
	}
	return filtered[offset:end], repository.PageMeta{Total: int64(total), HasMore: end < total}, nil
}

func (r *sessionStubRepo) MarkRuntimeSessionsRecoverable(_ context.Context, runtimeID string, errMsg string) (int64, error) {
	var count int64
	for id, s := range r.sessions {
		if s.RuntimeID != runtimeID {
			continue
		}
		if s.Status != "running" && s.Status != "stopping" {
			continue
		}
		s.Status = "recoverable"
		s.Error = errMsg
		r.sessions[id] = s
		count++
	}
	return count, nil
}

func (r *sessionStubRepo) ListRunningSessions(_ context.Context, runtimeID string) ([]domain.StrategySession, error) {
	out := make([]domain.StrategySession, 0, len(r.sessions))
	for _, s := range r.sessions {
		if s.Status != "running" && s.Status != "stopping" {
			continue
		}
		if runtimeID != "" && s.RuntimeID != runtimeID {
			continue
		}
		out = append(out, s)
	}
	return out, nil
}

func (r *strategyStubRepo) CreateStrategy(_ context.Context, s domain.Strategy) (int64, error) {
	if r.stratErr != nil {
		return 0, r.stratErr
	}
	r.nextID++
	s.StrategyID = r.nextID
	s.CreatedAt = time.Now().UTC()
	r.strategies = append(r.strategies, s)
	return r.nextID, nil
}

func (r *strategyStubRepo) GetStrategy(_ context.Context, id, userID int64) (domain.Strategy, error) {
	if r.stratErr != nil {
		return domain.Strategy{}, r.stratErr
	}
	for _, s := range r.strategies {
		if s.StrategyID == id && (userID == 0 || s.UserID == userID) {
			return s, nil
		}
	}
	return domain.Strategy{}, repository.ErrNotFound
}

func (r *strategyStubRepo) ListStrategies(_ context.Context, userID int64, prefix string, activeOnly bool) ([]domain.Strategy, error) {
	if r.stratErr != nil {
		return nil, r.stratErr
	}
	var out []domain.Strategy
	for _, s := range r.strategies {
		if userID > 0 && s.UserID != userID {
			continue
		}
		if prefix != "" && !strings.HasPrefix(s.Name, prefix) {
			continue
		}
		if activeOnly && s.Archived {
			continue
		}
		out = append(out, s)
	}
	return out, nil
}

func (r *strategyStubRepo) ListStrategiesPage(ctx context.Context, userID int64, prefix string, activeOnly bool, limit, offset int) ([]domain.Strategy, repository.PageMeta, error) {
	out, err := r.ListStrategies(ctx, userID, prefix, activeOnly)
	if err != nil {
		return nil, repository.PageMeta{}, err
	}
	total := len(out)
	if offset > total {
		offset = total
	}
	end := total
	if limit > 0 && offset+limit < end {
		end = offset + limit
	}
	return out[offset:end], repository.PageMeta{Total: int64(total), HasMore: end < total}, nil
}

func (r *strategyStubRepo) ArchiveStrategy(_ context.Context, id int64) error {
	if r.stratErr != nil {
		return r.stratErr
	}
	for i, s := range r.strategies {
		if s.StrategyID == id {
			r.strategies[i].Archived = true
			return nil
		}
	}
	return repository.ErrNotFound
}

func (r *strategyStubRepo) MountStrategy(_ context.Context, portfolioID, strategyID int64) error {
	if r.stratErr != nil {
		return r.stratErr
	}
	r.portfolioStrats = append(r.portfolioStrats, domain.PortfolioStrategy{
		PortfolioID: portfolioID, StrategyID: strategyID, MountedAt: time.Now(),
	})
	return nil
}

func (r *strategyStubRepo) UnmountStrategy(_ context.Context, portfolioID, strategyID int64) error {
	if r.stratErr != nil {
		return r.stratErr
	}
	for i, e := range r.portfolioStrats {
		if e.PortfolioID == portfolioID && e.StrategyID == strategyID {
			r.portfolioStrats = append(r.portfolioStrats[:i], r.portfolioStrats[i+1:]...)
			return nil
		}
	}
	return repository.ErrNotFound
}

func (r *strategyStubRepo) ActivateStrategy(_ context.Context, portfolioID, strategyID int64) error {
	if r.stratErr != nil {
		return r.stratErr
	}
	found := false
	for i := range r.portfolioStrats {
		if r.portfolioStrats[i].PortfolioID != portfolioID {
			continue
		}
		if r.portfolioStrats[i].StrategyID == strategyID {
			r.portfolioStrats[i].Active = true
			found = true
		} else {
			r.portfolioStrats[i].Active = false
		}
	}
	if !found {
		return repository.ErrNotFound
	}
	return nil
}

func (r *strategyStubRepo) DeactivateStrategy(_ context.Context, portfolioID, strategyID int64) error {
	if r.stratErr != nil {
		return r.stratErr
	}
	for i := range r.portfolioStrats {
		if r.portfolioStrats[i].PortfolioID == portfolioID && r.portfolioStrats[i].StrategyID == strategyID {
			r.portfolioStrats[i].Active = false
			return nil
		}
	}
	return repository.ErrNotFound
}

func (r *strategyStubRepo) ListPortfolioStrategies(_ context.Context, portfolioID int64) ([]domain.PortfolioStrategy, error) {
	if r.stratErr != nil {
		return nil, r.stratErr
	}
	var out []domain.PortfolioStrategy
	for _, e := range r.portfolioStrats {
		if e.PortfolioID == portfolioID {
			for _, s := range r.strategies {
				if s.StrategyID == e.StrategyID {
					e.Strategy = s
					break
				}
			}
			out = append(out, e)
		}
	}
	return out, nil
}

func (r *strategyStubRepo) GetActiveStrategy(_ context.Context, portfolioID int64) (domain.Strategy, error) {
	if r.stratErr != nil {
		return domain.Strategy{}, r.stratErr
	}
	for _, e := range r.portfolioStrats {
		if e.PortfolioID == portfolioID && e.Active {
			for _, s := range r.strategies {
				if s.StrategyID == e.StrategyID {
					return s, nil
				}
			}
		}
	}
	return domain.Strategy{}, repository.ErrNotFound
}

// ── CreateStrategy tests ──────────────────────────────────────────────────────

func TestCreateStrategy_success(t *testing.T) {
	repo := &strategyStubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	resp, err := svc.CreateStrategy(context.Background(), &portfoliov1.CreateStrategyRequest{
		Name: "my-strat", Version: "1.0.0", Description: "test", Code: validCode, UserId: strategyTestUserID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetStrategy().GetStrategyId() == 0 {
		t.Error("expected non-zero strategy_id")
	}
	if resp.GetStrategy().GetName() != "my-strat" {
		t.Errorf("name: got %q", resp.GetStrategy().GetName())
	}
	if resp.GetStrategy().GetUserId() != strategyTestUserID {
		t.Errorf("user_id: got %d", resp.GetStrategy().GetUserId())
	}
	if resp.GetStrategy().GetRuntimeVersion() != defaultRuntimeVersion {
		t.Errorf("runtime_version: got %q", resp.GetStrategy().GetRuntimeVersion())
	}
	if resp.GetStrategy().GetRuntimeProfile() != defaultRuntimeProfile {
		t.Errorf("runtime_profile: got %q", resp.GetStrategy().GetRuntimeProfile())
	}
}

func TestCreateStrategyCarriesRuntimeMetadata(t *testing.T) {
	repo := &strategyStubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	resp, err := svc.CreateStrategy(context.Background(), &portfoliov1.CreateStrategyRequest{
		Name: "runtime-strat", Version: "1.0.0", Description: "test", Code: validCode,
		UserId: strategyTestUserID, RuntimeVersion: "1.2.3", RuntimeProfile: "platform-python-3.13",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetStrategy().GetRuntimeVersion() != "1.2.3" {
		t.Fatalf("runtime_version = %q, want 1.2.3", resp.GetStrategy().GetRuntimeVersion())
	}
	if repo.strategies[0].RuntimeProfile != "platform-python-3.13" {
		t.Fatalf("stored runtime_profile = %q", repo.strategies[0].RuntimeProfile)
	}
}

func TestCreateStrategy_acceptsAnnotatedOnMarketDataSignature(t *testing.T) {
	repo := &strategyStubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	resp, err := svc.CreateStrategy(context.Background(), &portfoliov1.CreateStrategyRequest{
		Name: "annotated-strat", Version: "1.0.0", Description: "typed", Code: validAnnotatedCode, UserId: strategyTestUserID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetStrategy().GetStrategyId() == 0 {
		t.Error("expected non-zero strategy_id")
	}
}

func TestCreateStrategy_missingClass(t *testing.T) {
	repo := &strategyStubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	_, err := svc.CreateStrategy(context.Background(), &portfoliov1.CreateStrategyRequest{
		Name: "x", Version: "1.0.0", Code: "def on_market_data(self, data, wallet): pass", UserId: strategyTestUserID,
	})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.InvalidArgument {
		t.Errorf("code: got %v, want InvalidArgument", st.Code())
	}
}

func TestCreateStrategy_missingMethod(t *testing.T) {
	repo := &strategyStubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	_, err := svc.CreateStrategy(context.Background(), &portfoliov1.CreateStrategyRequest{
		Name: "x", Version: "1.0.0", Code: "class MyStrategy: pass", UserId: strategyTestUserID,
	})
	st, _ := status.FromError(err)
	if st.Code() != codes.InvalidArgument {
		t.Errorf("code: got %v, want InvalidArgument", st.Code())
	}
}

func TestCreateStrategy_invalidVersion(t *testing.T) {
	repo := &strategyStubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	_, err := svc.CreateStrategy(context.Background(), &portfoliov1.CreateStrategyRequest{
		Name: "x", Version: "v1.0", Code: validCode, UserId: strategyTestUserID,
	})
	st, _ := status.FromError(err)
	if st.Code() != codes.InvalidArgument {
		t.Errorf("code: got %v, want InvalidArgument", st.Code())
	}
}

func TestCreateStrategy_emptyName(t *testing.T) {
	svc := NewPortfolioGRPCService(&strategyStubRepo{}, nil, nil, nil)
	_, err := svc.CreateStrategy(context.Background(), &portfoliov1.CreateStrategyRequest{
		Name: "", Version: "1.0.0", Code: validCode, UserId: strategyTestUserID,
	})
	st, _ := status.FromError(err)
	if st.Code() != codes.InvalidArgument {
		t.Errorf("code: got %v, want InvalidArgument", st.Code())
	}
}

// ── GetStrategy tests ─────────────────────────────────────────────────────────

func TestGetStrategy_success(t *testing.T) {
	repo := &strategyStubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	// Create first
	cr, _ := svc.CreateStrategy(context.Background(), &portfoliov1.CreateStrategyRequest{
		Name: "s1", Version: "1.0.0", Code: validCode, UserId: strategyTestUserID,
	})
	id := cr.GetStrategy().GetStrategyId()

	resp, err := svc.GetStrategy(context.Background(), &portfoliov1.GetStrategyRequest{StrategyId: id, UserId: strategyTestUserID})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetStrategy().GetCode() == "" {
		t.Error("expected code to be populated in GetStrategy")
	}
}

func TestGetStrategy_notFound(t *testing.T) {
	svc := NewPortfolioGRPCService(&strategyStubRepo{}, nil, nil, nil)
	_, err := svc.GetStrategy(context.Background(), &portfoliov1.GetStrategyRequest{StrategyId: 999, UserId: strategyTestUserID})
	st, _ := status.FromError(err)
	if st.Code() != codes.NotFound {
		t.Errorf("code: got %v, want NotFound", st.Code())
	}
}

// ── ArchiveStrategy tests ─────────────────────────────────────────────────────

func TestArchiveStrategy_success(t *testing.T) {
	repo := &strategyStubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	cr, _ := svc.CreateStrategy(context.Background(), &portfoliov1.CreateStrategyRequest{
		Name: "s2", Version: "1.0.0", Code: validCode, UserId: strategyTestUserID,
	})
	id := cr.GetStrategy().GetStrategyId()

	_, err := svc.ArchiveStrategy(context.Background(), &portfoliov1.ArchiveStrategyRequest{StrategyId: id, UserId: strategyTestUserID})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Verify archived
	gr, _ := svc.GetStrategy(context.Background(), &portfoliov1.GetStrategyRequest{StrategyId: id, UserId: strategyTestUserID})
	if !gr.GetStrategy().GetArchived() {
		t.Error("expected strategy to be archived")
	}
}

// ── Mount / Unmount / Activate tests ─────────────────────────────────────────

func TestMountActivateUnmount(t *testing.T) {
	const accID = int64(42)
	repo := &strategyStubRepo{
		stubRepo: stubRepo{
			portfolio: domain.Portfolio{PortfolioID: accID, UserID: strategyTestUserID},
		},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	// Create strategy
	cr, _ := svc.CreateStrategy(context.Background(), &portfoliov1.CreateStrategyRequest{
		Name: "s3", Version: "1.0.0", Code: validCode, UserId: strategyTestUserID,
	})
	sid := cr.GetStrategy().GetStrategyId()

	// Mount
	_, err := svc.MountStrategy(context.Background(), &portfoliov1.MountStrategyRequest{PortfolioId: accID, StrategyId: sid, UserId: strategyTestUserID})
	if err != nil {
		t.Fatalf("MountStrategy: %v", err)
	}

	// Activate
	_, err = svc.ActivateStrategy(context.Background(), &portfoliov1.ActivateStrategyRequest{PortfolioId: accID, StrategyId: sid, UserId: strategyTestUserID})
	if err != nil {
		t.Fatalf("ActivateStrategy: %v", err)
	}

	// GetActiveStrategy
	ar, err := svc.GetActiveStrategy(context.Background(), &portfoliov1.GetActiveStrategyRequest{PortfolioId: accID})
	if err != nil {
		t.Fatalf("GetActiveStrategy: %v", err)
	}
	if ar.GetStrategyId() != sid {
		t.Errorf("active strategy_id: got %d, want %d", ar.GetStrategyId(), sid)
	}
	if ar.GetCode() == "" {
		t.Error("expected code in GetActiveStrategy response")
	}

	// Unmount active → should be rejected
	_, err = svc.UnmountStrategy(context.Background(), &portfoliov1.UnmountStrategyRequest{PortfolioId: accID, StrategyId: sid, UserId: strategyTestUserID})
	if err == nil {
		t.Fatal("expected error when unmounting active strategy")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.FailedPrecondition {
		t.Errorf("unmount active: code got %v, want FailedPrecondition", st.Code())
	}

	// Create + mount + activate a second strategy to deactivate the first
	cr2, _ := svc.CreateStrategy(context.Background(), &portfoliov1.CreateStrategyRequest{
		Name: "s3b", Version: "1.0.0", Code: validCode, UserId: strategyTestUserID,
	})
	sid2 := cr2.GetStrategy().GetStrategyId()
	svc.MountStrategy(context.Background(), &portfoliov1.MountStrategyRequest{PortfolioId: accID, StrategyId: sid2, UserId: strategyTestUserID})       //nolint:errcheck
	svc.ActivateStrategy(context.Background(), &portfoliov1.ActivateStrategyRequest{PortfolioId: accID, StrategyId: sid2, UserId: strategyTestUserID}) //nolint:errcheck

	// Now unmount the first (no longer active)
	_, err = svc.UnmountStrategy(context.Background(), &portfoliov1.UnmountStrategyRequest{PortfolioId: accID, StrategyId: sid, UserId: strategyTestUserID})
	if err != nil {
		t.Fatalf("UnmountStrategy (non-active): %v", err)
	}

	// Active strategy is now sid2
	ar, err = svc.GetActiveStrategy(context.Background(), &portfoliov1.GetActiveStrategyRequest{PortfolioId: accID})
	if err != nil {
		t.Fatalf("GetActiveStrategy after unmount: %v", err)
	}
	if ar.GetStrategyId() != sid2 {
		t.Errorf("expected active strategy_id=%d, got %d", sid2, ar.GetStrategyId())
	}
}

func TestMountStrategy_archivedRejected(t *testing.T) {
	repo := &strategyStubRepo{
		stubRepo: stubRepo{
			portfolio: domain.Portfolio{PortfolioID: 1, UserID: strategyTestUserID},
		},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	cr, _ := svc.CreateStrategy(context.Background(), &portfoliov1.CreateStrategyRequest{
		Name: "s4", Version: "1.0.0", Code: validCode, UserId: strategyTestUserID,
	})
	sid := cr.GetStrategy().GetStrategyId()
	svc.ArchiveStrategy(context.Background(), &portfoliov1.ArchiveStrategyRequest{StrategyId: sid, UserId: strategyTestUserID}) //nolint:errcheck

	_, err := svc.MountStrategy(context.Background(), &portfoliov1.MountStrategyRequest{PortfolioId: 1, StrategyId: sid, UserId: strategyTestUserID})
	st, _ := status.FromError(err)
	if st.Code() != codes.FailedPrecondition {
		t.Errorf("code: got %v, want FailedPrecondition", st.Code())
	}
}

// ── ListStrategies tests ──────────────────────────────────────────────────────

func TestListStrategies(t *testing.T) {
	repo := &strategyStubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	for _, name := range []string{"alpha", "beta", "gamma"} {
		svc.CreateStrategy(context.Background(), &portfoliov1.CreateStrategyRequest{ //nolint:errcheck
			Name: name, Version: "1.0.0", Code: validCode, UserId: strategyTestUserID,
		})
	}
	// Archive one
	gr, _ := svc.GetStrategy(context.Background(), &portfoliov1.GetStrategyRequest{StrategyId: 1, UserId: strategyTestUserID})
	svc.ArchiveStrategy(context.Background(), &portfoliov1.ArchiveStrategyRequest{StrategyId: gr.GetStrategy().GetStrategyId(), UserId: strategyTestUserID}) //nolint:errcheck

	// active_only=true should exclude archived
	resp, err := svc.ListStrategies(context.Background(), &portfoliov1.ListStrategiesRequest{ActiveOnly: true, UserId: strategyTestUserID})
	if err != nil {
		t.Fatalf("ListStrategies: %v", err)
	}
	for _, s := range resp.GetStrategies() {
		if s.GetArchived() {
			t.Errorf("active_only=true returned archived strategy %q", s.GetName())
		}
		// code should not be included in list
		if s.GetCode() != "" {
			t.Errorf("list should not include code for strategy %q", s.GetName())
		}
	}
}

// ── Strategy session runtime binding tests ─────────────────────────────────

func TestSaveGetListSessionCarriesRuntimeName(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId:     "sess-1",
		PortfolioId:   42,
		StrategyId:    7,
		Environment:   2,
		Interval:      "1m",
		RuntimeId:     "rt-hosted-1",
		RuntimeSource: "hosted",
		RuntimeName:   "default",
		InitialStatus: "running",
	})
	if err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	got, err := svc.GetSession(context.Background(), &portfoliov1.GetSessionRequest{
		SessionId: "sess-1",
		UserId:    strategyTestUserID,
	})
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if got.GetSession().GetRuntimeId() != "rt-hosted-1" {
		t.Fatalf("runtime_id = %q, want rt-hosted-1", got.GetSession().GetRuntimeId())
	}
	if got.GetSession().GetRuntimeSource() != "hosted" {
		t.Fatalf("runtime_source = %q, want hosted", got.GetSession().GetRuntimeSource())
	}
	if got.GetSession().GetRuntimeName() != "default" {
		t.Fatalf("runtime_name = %q, want default", got.GetSession().GetRuntimeName())
	}
	list, err := svc.ListSessions(context.Background(), &portfoliov1.ListSessionsRequest{
		PortfolioId: 42,
		UserId:      strategyTestUserID,
	})
	if err != nil {
		t.Fatalf("ListSessions: %v", err)
	}
	if len(list.GetSessions()) != 1 || list.GetSessions()[0].GetRuntimeId() != "rt-hosted-1" {
		t.Fatalf("session list did not carry runtime binding: %+v", list.GetSessions())
	}
}

func TestSaveSessionRequiresRuntimeID(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId:     "sess-no-runtime",
		PortfolioId:   42,
		StrategyId:    7,
		InitialStatus: "running",
	})
	st, _ := status.FromError(err)
	if st.Code() != codes.InvalidArgument {
		t.Fatalf("SaveSession without runtime_id code = %v, want InvalidArgument", st.Code())
	}
}

func TestSaveSessionAllowsDebuggingWithoutStrategy(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId:      "debug-session-1",
		PortfolioId:    42,
		StrategyId:     0,
		Environment:    0,
		Interval:       "1m",
		RuntimeId:      "rt-debug-1",
		RuntimeSource:  "self_hosted",
		RuntimeName:    "debug-local",
		SessionType:    "debugging",
		RuntimeVersion: "1.2.3",
		SessionName:    "manual-debug",
		InitialStatus:  "running",
	})
	if err != nil {
		t.Fatalf("SaveSession debugging: %v", err)
	}

	got, err := svc.GetSession(context.Background(), &portfoliov1.GetSessionRequest{
		SessionId: "debug-session-1",
		UserId:    strategyTestUserID,
	})
	if err != nil {
		t.Fatalf("GetSession debugging: %v", err)
	}
	if got.GetSession().GetStrategyId() != 0 {
		t.Fatalf("strategy_id = %d, want 0", got.GetSession().GetStrategyId())
	}
	if got.GetSession().GetSessionType() != "debugging" {
		t.Fatalf("session_type = %q, want debugging", got.GetSession().GetSessionType())
	}
	if got.GetSession().GetRuntimeVersion() != "1.2.3" {
		t.Fatalf("runtime_version = %q, want 1.2.3", got.GetSession().GetRuntimeVersion())
	}
	if got.GetSession().GetSessionName() != "manual-debug" {
		t.Fatalf("session_name = %q, want manual-debug", got.GetSession().GetSessionName())
	}
}

func TestSaveSessionRejectsBacktestWithoutStrategy(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId:     "bad-session-1",
		PortfolioId:   42,
		StrategyId:    0,
		Environment:   0,
		RuntimeId:     "rt-executor-1",
		SessionType:   "backtest",
		InitialStatus: "running",
	})
	st, _ := status.FromError(err)
	if st.Code() != codes.InvalidArgument {
		t.Fatalf("SaveSession without strategy code = %v, want InvalidArgument", st.Code())
	}
	if !strings.Contains(st.Message(), "session_type=debugging") {
		t.Fatalf("SaveSession error = %q, want debugging guidance", st.Message())
	}
}

func TestSaveSessionActivePortfolioConflict(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId:     "sess-active-1",
		PortfolioId:   42,
		StrategyId:    7,
		RuntimeId:     "rt-1",
		InitialStatus: "running",
	})
	if err != nil {
		t.Fatalf("first SaveSession: %v", err)
	}
	_, err = svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId:     "sess-active-2",
		PortfolioId:   42,
		StrategyId:    8,
		RuntimeId:     "rt-2",
		InitialStatus: "running",
	})
	st, _ := status.FromError(err)
	if st.Code() != codes.FailedPrecondition {
		t.Fatalf("second SaveSession code = %v, want FailedPrecondition", st.Code())
	}
}

func TestSaveSessionPendingPersistsNonActiveStatus(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId:     "sess-pending",
		PortfolioId:   42,
		StrategyId:    7,
		RuntimeId:     "rt-owning",
		InitialStatus: "pending",
	})
	if err != nil {
		t.Fatalf("SaveSession pending: %v", err)
	}
	got := repo.sessions["sess-pending"]
	if got.Status != "pending" {
		t.Fatalf("pending status = %q, want pending", got.Status)
	}
	if isActiveSessionStatus(got.Status) {
		t.Fatal("pending session must not be generally active")
	}
	if got.StartedAt.IsZero() {
		t.Fatal("pending session must retain its startup timestamp")
	}

	_, err = svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId:     "sess-invalid-startup",
		PortfolioId:   43,
		StrategyId:    8,
		RuntimeId:     "rt-owning",
		InitialStatus: "stopping",
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid initial_status code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
}

func TestSaveSessionRequiresExplicitInitialStatus(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId:   "sess-missing-initial-status",
		PortfolioId: 42,
		StrategyId:  7,
		RuntimeId:   "rt-owning",
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty initial_status code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
	if _, ok := repo.sessions["sess-missing-initial-status"]; ok {
		t.Fatal("empty initial_status persisted a Session")
	}
}

func pendingSessionService(t *testing.T, sessionID string) (*PortfolioGRPCService, *sessionStubRepo) {
	t.Helper()
	repo := newSessionStubRepo()
	repo.portfolio = domain.Portfolio{
		PortfolioID: 42,
		UserID:      strategyTestUserID,
		Environment: domain.EnvironmentBacktest,
	}
	repo.sessions[sessionID] = domain.StrategySession{
		SessionID:   sessionID,
		PortfolioID: 42,
		UserID:      strategyTestUserID,
		StrategyID:  7,
		Status:      "pending",
		RuntimeID:   "rt-owning",
	}
	return NewPortfolioGRPCService(repo, nil, nil, nil), repo
}

func TestPendingStrategyStartWalletSnapshotIsAccepted(t *testing.T) {
	svc, repo := pendingSessionService(t, "sess-pending-wallet-snapshot")
	portfolioID := repo.portfolio.PortfolioID
	repo.venues = []domain.Venue{{
		VenueID:      88,
		UserID:       strategyTestUserID,
		PortfolioID:  &portfolioID,
		Exchange:     domain.ExchangeBinance,
		Environment:  domain.EnvironmentBacktest,
		Market:       domain.MarketPerpetualFutures,
		Status:       domain.VenueStatusActive,
		MarginMode:   domain.MarginModeCross,
		PositionMode: domain.PositionModeOneWay,
	}}

	_, err := svc.UpdatePortfolioWalletState(context.Background(), &portfoliov1.UpdatePortfolioWalletStateRequest{
		PortfolioId:    portfolioID,
		UserId:         strategyTestUserID,
		StrategyId:     7,
		SessionId:      "sess-pending-wallet-snapshot",
		SnapshotReason: int32(domain.SnapshotReasonStrategyStart),
		Futures: &portfoliov1.FuturesWallet{
			MarginMode:       "cross",
			PositionMode:     "one_way",
			InitialBalance:   1000,
			WalletBalance:    1000,
			AvailableBalance: 1000,
			MarginBalance:    1000,
		},
	})
	if err != nil {
		t.Fatalf("strategy_start wallet snapshot for pending session: %v", err)
	}
	if len(repo.snapshotTimes) != 1 {
		t.Fatalf("saved wallet snapshot count = %d, want 1", len(repo.snapshotTimes))
	}
}

func TestPendingSessionRejectsOrdersAndWalletMutation(t *testing.T) {
	svc, repo := pendingSessionService(t, "sess-pending-mutation")
	orderMeta := portfoliometa.NewAdapter(repo, nil)
	err := orderMeta.ValidateActiveSession(
		context.Background(),
		portfoliometa.Meta{PortfolioID: 42, UserID: strategyTestUserID},
		7,
		"sess-pending-mutation",
	)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("pending order validation code = %v, want FailedPrecondition (err=%v)", status.Code(err), err)
	}

	_, err = svc.UpdatePortfolioWalletState(context.Background(), &portfoliov1.UpdatePortfolioWalletStateRequest{
		PortfolioId:    42,
		UserId:         strategyTestUserID,
		StrategyId:     7,
		SessionId:      "sess-pending-mutation",
		SnapshotReason: int32(domain.SnapshotReasonPeriodicSample),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("pending wallet mutation code = %v, want FailedPrecondition (err=%v)", status.Code(err), err)
	}
}

func TestRunningSessionCannotTransitionBackToPending(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	_, err := svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId: "sess-no-pending-reentry", PortfolioId: 42, StrategyId: 7, RuntimeId: "rt-owning", InitialStatus: "running",
	})
	if err != nil {
		t.Fatalf("SaveSession: %v", err)
	}
	_, err = svc.UpdateSession(context.Background(), &portfoliov1.UpdateSessionRequest{
		SessionId: "sess-no-pending-reentry", Status: "pending", RuntimeId: "rt-owning",
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("running -> pending code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
}

func TestUpdateSessionRejectsUnknownStatusWithoutMutation(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	_, err := svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId: "sess-unknown-status", PortfolioId: 42, StrategyId: 7, RuntimeId: "rt-owning", InitialStatus: "running",
	})
	if err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	_, err = svc.UpdateSession(context.Background(), &portfoliov1.UpdateSessionRequest{
		SessionId:     "sess-unknown-status",
		Status:        "finishd",
		BarsProcessed: 12,
		RuntimeId:     "rt-owning",
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unknown status code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
	got := repo.sessions["sess-unknown-status"]
	if got.Status != "running" || got.BarsProcessed != 0 {
		t.Fatalf("unknown status mutated session: %+v", got)
	}
}

func TestUpdateSessionRuntimeGuard(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	_, err := svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId:     "sess-guard",
		PortfolioId:   42,
		StrategyId:    7,
		RuntimeId:     "rt-owning",
		RuntimeSource: "hosted",
		RuntimeName:   "default",
		InitialStatus: "running",
	})
	if err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	_, err = svc.UpdateSession(context.Background(), &portfoliov1.UpdateSessionRequest{
		SessionId:     "sess-guard",
		Status:        "stopped",
		BarsProcessed: 3,
		RuntimeId:     "rt-other",
	})
	st, _ := status.FromError(err)
	if st.Code() != codes.NotFound {
		t.Fatalf("wrong runtime update code = %v, want NotFound", st.Code())
	}

	_, err = svc.UpdateSession(context.Background(), &portfoliov1.UpdateSessionRequest{
		SessionId:     "sess-guard",
		Status:        "stopped",
		BarsProcessed: 3,
		RuntimeId:     "rt-owning",
	})
	if err != nil {
		t.Fatalf("owning runtime UpdateSession: %v", err)
	}
	if got := repo.sessions["sess-guard"]; got.Status != "stopped" || got.BarsProcessed != 3 {
		t.Fatalf("session not updated by owning runtime: %+v", got)
	}
}

func TestUpdateSessionRuntimeGuardAllowsRecoverable(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	_, err := svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId:     "sess-recoverable",
		PortfolioId:   42,
		StrategyId:    7,
		RuntimeId:     "rt-owning",
		InitialStatus: "running",
	})
	if err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	_, err = svc.UpdateSession(context.Background(), &portfoliov1.UpdateSessionRequest{
		SessionId: "sess-recoverable",
		Status:    "recoverable",
		Error:     "runtime failed",
		RuntimeId: "rt-owning",
	})
	if err != nil {
		t.Fatalf("UpdateSession recoverable: %v", err)
	}
	got := repo.sessions["sess-recoverable"]
	if got.Status != "recoverable" || got.Error != "runtime failed" {
		t.Fatalf("recoverable transition not persisted: %+v", got)
	}
}

func TestUpdateSessionPersistsTypedErrorWithoutTextClassification(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	_, err := svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId: "sess-typed-error", PortfolioId: 42, StrategyId: 7,
		RuntimeId: "rt-owning", InitialStatus: "running",
	})
	if err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	_, err = svc.UpdateSession(context.Background(), &portfoliov1.UpdateSessionRequest{
		SessionId:       "sess-typed-error",
		Status:          "failed",
		Error:           "legacy display text that does not encode a code",
		ErrorCode:       "PLATFORM_ROUTE_UNAVAILABLE",
		ErrorMessage:    "portfolio route is unavailable",
		ErrorDetailJson: `{"runtime_id":"rt-owning","retryable":true}`,
		RuntimeId:       "rt-owning",
	})
	if err != nil {
		t.Fatalf("UpdateSession: %v", err)
	}
	got := repo.sessions["sess-typed-error"]
	if got.Error != "legacy display text that does not encode a code" ||
		got.ErrorCode != "PLATFORM_ROUTE_UNAVAILABLE" ||
		got.ErrorMessage != "portfolio route is unavailable" ||
		got.ErrorDetailJSON != `{"runtime_id":"rt-owning","retryable":true}` {
		t.Fatalf("typed session error = %+v", got)
	}
}

func TestUpdateSessionRejectsNonObjectErrorDetailWithoutMutation(t *testing.T) {
	for _, test := range []struct {
		name       string
		detailJSON string
	}{
		{name: "array", detailJSON: `["not","an","object"]`},
		{name: "malformed", detailJSON: `{"unterminated":`},
		{name: "scalar", detailJSON: `42`},
	} {
		t.Run(test.name, func(t *testing.T) {
			repo := newSessionStubRepo()
			svc := NewPortfolioGRPCService(repo, nil, nil, nil)
			_, err := svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
				SessionId: "sess-invalid-error-detail", PortfolioId: 42, StrategyId: 7,
				RuntimeId: "rt-owning", InitialStatus: "running",
			})
			if err != nil {
				t.Fatalf("SaveSession: %v", err)
			}

			_, err = svc.UpdateSession(context.Background(), &portfoliov1.UpdateSessionRequest{
				SessionId:       "sess-invalid-error-detail",
				Status:          "failed",
				ErrorCode:       "PLATFORM_ROUTE_UNAVAILABLE",
				ErrorMessage:    "portfolio route is unavailable",
				ErrorDetailJson: test.detailJSON,
				RuntimeId:       "rt-owning",
			})
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("invalid detail code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
			}
			if got := repo.sessions["sess-invalid-error-detail"]; got.Status != "running" {
				t.Fatalf("invalid detail mutated session: %+v", got)
			}
		})
	}
}

func TestUpdateSessionRejectsTerminalSessionMutation(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	_, err := svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId:     "sess-terminal",
		PortfolioId:   42,
		StrategyId:    7,
		RuntimeId:     "rt-owning",
		InitialStatus: "running",
	})
	if err != nil {
		t.Fatalf("SaveSession: %v", err)
	}
	_, err = svc.UpdateSession(context.Background(), &portfoliov1.UpdateSessionRequest{
		SessionId: "sess-terminal",
		Status:    "recoverable",
		Error:     "runtime failed",
		RuntimeId: "rt-owning",
	})
	if err != nil {
		t.Fatalf("terminal UpdateSession: %v", err)
	}

	_, err = svc.UpdateSession(context.Background(), &portfoliov1.UpdateSessionRequest{
		SessionId:     "sess-terminal",
		Status:        "running",
		BarsProcessed: 12,
		RuntimeId:     "rt-owning",
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("terminal mutation code = %v, want FailedPrecondition (err=%v)", status.Code(err), err)
	}
	if got := repo.sessions["sess-terminal"]; got.Status != "recoverable" {
		t.Fatalf("terminal session was mutated: %+v", got)
	}
}

func TestUpdateSessionAllowsIdempotentTerminalFinalization(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	_, err := svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId:     "sess-terminal-final",
		PortfolioId:   42,
		StrategyId:    7,
		RuntimeId:     "rt-owning",
		InitialStatus: "running",
	})
	if err != nil {
		t.Fatalf("SaveSession: %v", err)
	}
	_, err = svc.UpdateSession(context.Background(), &portfoliov1.UpdateSessionRequest{
		SessionId:     "sess-terminal-final",
		Status:        "stopped",
		BarsProcessed: 3,
		RuntimeId:     "rt-owning",
	})
	if err != nil {
		t.Fatalf("first terminal UpdateSession: %v", err)
	}
	_, err = svc.UpdateSession(context.Background(), &portfoliov1.UpdateSessionRequest{
		SessionId:     "sess-terminal-final",
		Status:        "stopped",
		BarsProcessed: 4,
		RuntimeId:     "rt-owning",
	})
	if err != nil {
		t.Fatalf("idempotent terminal UpdateSession: %v", err)
	}
	if got := repo.sessions["sess-terminal-final"]; got.Status != "stopped" || got.BarsProcessed != 4 {
		t.Fatalf("terminal finalization not persisted: %+v", got)
	}
}

func TestUpdatePortfolioWalletStateAllowsStrategyEndForTerminalSession(t *testing.T) {
	repo := newSessionStubRepo()
	repo.portfolio = domain.Portfolio{
		PortfolioID: 42,
		UserID:      strategyTestUserID,
		Environment: domain.EnvironmentBacktest,
	}
	portfolioID := repo.portfolio.PortfolioID
	repo.venues = []domain.Venue{{
		VenueID:      89,
		UserID:       strategyTestUserID,
		PortfolioID:  &portfolioID,
		Exchange:     domain.ExchangeBinance,
		Environment:  domain.EnvironmentBacktest,
		Market:       domain.MarketPerpetualFutures,
		Status:       domain.VenueStatusActive,
		MarginMode:   domain.MarginModeCross,
		PositionMode: domain.PositionModeOneWay,
	}}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	_, err := svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId:     "sess-wallet-terminal-end",
		PortfolioId:   42,
		StrategyId:    7,
		RuntimeId:     "rt-owning",
		InitialStatus: "running",
	})
	if err != nil {
		t.Fatalf("SaveSession: %v", err)
	}
	_, err = svc.UpdateSession(context.Background(), &portfoliov1.UpdateSessionRequest{
		SessionId:     "sess-wallet-terminal-end",
		Status:        "stopped",
		BarsProcessed: 3,
		RuntimeId:     "rt-owning",
	})
	if err != nil {
		t.Fatalf("terminal UpdateSession: %v", err)
	}

	_, err = svc.UpdatePortfolioWalletState(context.Background(), &portfoliov1.UpdatePortfolioWalletStateRequest{
		PortfolioId:      42,
		UserId:           strategyTestUserID,
		StrategyId:       7,
		SessionId:        "sess-wallet-terminal-end",
		SnapshotReason:   int32(domain.SnapshotReasonStrategyEnd),
		TotalValue:       1000,
		WalletBalance:    1000,
		AvailableBalance: 1000,
		Futures: &portfoliov1.FuturesWallet{
			MarginMode:       "cross",
			PositionMode:     "one_way",
			WalletBalance:    1000,
			AvailableBalance: 1000,
			MarginBalance:    1000,
		},
	})
	if err != nil {
		t.Fatalf("strategy_end wallet update on terminal session: %v", err)
	}

	_, err = svc.UpdatePortfolioWalletState(context.Background(), &portfoliov1.UpdatePortfolioWalletStateRequest{
		PortfolioId:      42,
		UserId:           strategyTestUserID,
		StrategyId:       7,
		SessionId:        "sess-wallet-terminal-end",
		SnapshotReason:   int32(domain.SnapshotReasonPeriodicSample),
		TotalValue:       1000,
		WalletBalance:    1000,
		AvailableBalance: 1000,
		Futures: &portfoliov1.FuturesWallet{
			MarginMode:       "cross",
			PositionMode:     "one_way",
			WalletBalance:    1000,
			AvailableBalance: 1000,
			MarginBalance:    1000,
		},
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("non-strategy_end terminal wallet update code = %v, want FailedPrecondition (err=%v)", status.Code(err), err)
	}
}

func TestMarkRuntimeSessionsRecoverable(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	for _, req := range []*portfoliov1.SaveSessionRequest{
		{SessionId: "sess-r1", PortfolioId: 42, StrategyId: 7, RuntimeId: "rt-1", InitialStatus: "running"},
		{SessionId: "sess-r2", PortfolioId: 43, StrategyId: 8, RuntimeId: "rt-2", InitialStatus: "running"},
	} {
		if _, err := svc.SaveSession(context.Background(), req); err != nil {
			t.Fatalf("SaveSession(%s): %v", req.GetSessionId(), err)
		}
	}

	resp, err := svc.MarkRuntimeSessionsRecoverable(context.Background(), &portfoliov1.MarkRuntimeSessionsRecoverableRequest{
		RuntimeId: "rt-1",
		Error:     "runtime unhealthy",
	})
	if err != nil {
		t.Fatalf("MarkRuntimeSessionsRecoverable: %v", err)
	}
	if resp.GetSessionsMarked() != 1 {
		t.Fatalf("sessions_marked = %d, want 1", resp.GetSessionsMarked())
	}
	if got := repo.sessions["sess-r1"]; got.Status != "recoverable" || got.Error != "runtime unhealthy" {
		t.Fatalf("rt-1 session not recoverable: %+v", got)
	}
	if got := repo.sessions["sess-r2"]; got.Status != "running" {
		t.Fatalf("rt-2 session should be unaffected: %+v", got)
	}
	resp, err = svc.MarkRuntimeSessionsRecoverable(context.Background(), &portfoliov1.MarkRuntimeSessionsRecoverableRequest{
		RuntimeId: "rt-1",
		Error:     "runtime unhealthy again",
	})
	if err != nil {
		t.Fatalf("second MarkRuntimeSessionsRecoverable: %v", err)
	}
	if resp.GetSessionsMarked() != 0 {
		t.Fatalf("second sessions_marked = %d, want 0", resp.GetSessionsMarked())
	}
}

func TestListRunningSessionsRuntimeFilter(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	for _, req := range []*portfoliov1.SaveSessionRequest{
		{SessionId: "sess-r1", PortfolioId: 42, StrategyId: 7, RuntimeId: "rt-1", InitialStatus: "running"},
		{SessionId: "sess-r2", PortfolioId: 43, StrategyId: 8, RuntimeId: "rt-2", InitialStatus: "running"},
	} {
		if _, err := svc.SaveSession(context.Background(), req); err != nil {
			t.Fatalf("SaveSession(%s): %v", req.GetSessionId(), err)
		}
	}

	resp, err := svc.ListRunningSessions(context.Background(), &portfoliov1.ListRunningSessionsRequest{
		RuntimeId: "rt-1",
	})
	if err != nil {
		t.Fatalf("ListRunningSessions: %v", err)
	}
	if len(resp.GetSessions()) != 1 || resp.GetSessions()[0].GetSessionId() != "sess-r1" {
		t.Fatalf("filtered running sessions = %+v, want only sess-r1", resp.GetSessions())
	}
}

func TestListSessionsRejectsUnknownStatusFilter(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.ListSessions(context.Background(), &portfoliov1.ListSessionsRequest{
		UserId: strategyTestUserID,
		Status: "finishd",
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unknown status filter code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
}

func TestListSessionsIncludesRecoverableHistoricalSession(t *testing.T) {
	repo := newSessionStubRepo()
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	_, err := svc.SaveSession(context.Background(), &portfoliov1.SaveSessionRequest{
		SessionId:     "sess-history",
		PortfolioId:   42,
		StrategyId:    7,
		RuntimeId:     "rt-old",
		InitialStatus: "running",
	})
	if err != nil {
		t.Fatalf("SaveSession: %v", err)
	}
	_, err = svc.UpdateSession(context.Background(), &portfoliov1.UpdateSessionRequest{
		SessionId: "sess-history",
		Status:    "recoverable",
		Error:     "runtime failed",
		RuntimeId: "rt-old",
	})
	if err != nil {
		t.Fatalf("UpdateSession recoverable: %v", err)
	}

	list, err := svc.ListSessions(context.Background(), &portfoliov1.ListSessionsRequest{
		PortfolioId: 42,
		UserId:      strategyTestUserID,
	})
	if err != nil {
		t.Fatalf("ListSessions: %v", err)
	}
	if len(list.GetSessions()) != 1 {
		t.Fatalf("sessions = %+v, want one recoverable history row", list.GetSessions())
	}
	got := list.GetSessions()[0]
	if got.GetStatus() != "recoverable" || got.GetRuntimeId() != "rt-old" || got.GetError() != "runtime failed" {
		t.Fatalf("history session = %+v, want recoverable runtime-bound row", got)
	}

	running, err := svc.ListRunningSessions(context.Background(), &portfoliov1.ListRunningSessionsRequest{
		RuntimeId: "rt-old",
	})
	if err != nil {
		t.Fatalf("ListRunningSessions: %v", err)
	}
	if len(running.GetSessions()) != 0 {
		t.Fatalf("running sessions = %+v, want recoverable excluded", running.GetSessions())
	}
}

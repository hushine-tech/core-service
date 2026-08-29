package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/credential"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
	"github.com/hushine-tech/core-service/internal/repository"
	"github.com/hushine-tech/core-service/internal/venuekeys"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const serviceTestUserID int64 = 7

// stubRepo is a minimal Repository stub for unit tests.
type stubRepo struct {
	portfolio              domain.Portfolio
	createdPortfolio       domain.Portfolio
	createPortfolioErr     error
	venues                 []domain.Venue
	createdVenues          []domain.Venue
	routeMeta              domain.VenueRouteMeta
	activeSessionCount     int64
	state                  domain.OnlinePortfolioInfo
	stateErr               error
	venueStates            map[int64]domain.OnlinePortfolioInfo
	reconciliationRuns     []domain.ReconciliationRun
	sessionSnapshots       []domain.SnapshotRow
	indicatorDefinitionsV2 []domain.StrategyIndicatorDefinitionV2
	indicatorChunksV2      []domain.StrategyIndicatorChunkV2
	notificationSettings   domain.NotificationSettings
	notificationChannel    domain.NotificationChannel
	notificationPlan       domain.NotificationPlan
	deliveryStatus         string
	deliveryError          string
	snapshotTimes          []time.Time

	// Captures last paging args seen on the two paginated list methods so
	// tests can assert that the gRPC handlers forwarded limit/offset
	// correctly after the paginate-session-detail-lists change.
	lastReconciliationLimit  int
	lastReconciliationOffset int
	lastSnapshotsLimit       int
	lastSnapshotsOffset      int

	err       error
	users     map[string]domain.User
	spotFacts map[string]orderrisk.StoredSpotRiskFact
}

type preflightSessionRepo struct {
	stubRepo
	sessions  map[string]domain.StrategySession
	spotFacts map[string]orderrisk.StoredSpotRiskFact
}

func newPreflightSessionRepo(portfolio domain.Portfolio) *preflightSessionRepo {
	return &preflightSessionRepo{
		stubRepo:  stubRepo{portfolio: portfolio},
		sessions:  make(map[string]domain.StrategySession),
		spotFacts: make(map[string]orderrisk.StoredSpotRiskFact),
	}
}

func (r *preflightSessionRepo) SaveSpotRiskFact(_ context.Context, record orderrisk.StoredSpotRiskFact) error {
	if _, exists := r.spotFacts[record.SnapshotID]; exists {
		return nil
	}
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	var clone orderrisk.StoredSpotRiskFact
	if err := json.Unmarshal(raw, &clone); err != nil {
		return err
	}
	r.spotFacts[record.SnapshotID] = clone
	return nil
}

func (r *preflightSessionRepo) LoadSpotRiskFact(_ context.Context, snapshotID string) (orderrisk.StoredSpotRiskFact, error) {
	record, ok := r.spotFacts[snapshotID]
	if !ok {
		return orderrisk.StoredSpotRiskFact{}, orderrisk.ErrSpotRiskFactNotFound
	}
	return record, nil
}

func (s *stubRepo) SaveSpotRiskFact(_ context.Context, record orderrisk.StoredSpotRiskFact) error {
	if s.spotFacts == nil {
		s.spotFacts = make(map[string]orderrisk.StoredSpotRiskFact)
	}
	if _, exists := s.spotFacts[record.SnapshotID]; exists {
		return nil
	}
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	var clone orderrisk.StoredSpotRiskFact
	if err := json.Unmarshal(raw, &clone); err != nil {
		return err
	}
	s.spotFacts[record.SnapshotID] = clone
	return nil
}

func (s *stubRepo) LoadSpotRiskFact(_ context.Context, snapshotID string) (orderrisk.StoredSpotRiskFact, error) {
	record, ok := s.spotFacts[snapshotID]
	if !ok {
		return orderrisk.StoredSpotRiskFact{}, orderrisk.ErrSpotRiskFactNotFound
	}
	return record, nil
}

func (r *preflightSessionRepo) SaveSession(_ context.Context, s domain.StrategySession) error {
	if s.CreatedAt.IsZero() {
		s.CreatedAt = time.Now().UTC()
	}
	r.sessions[s.SessionID] = s
	return nil
}

func (r *preflightSessionRepo) GetSession(_ context.Context, sessionID string, userID int64) (domain.StrategySession, error) {
	s, ok := r.sessions[sessionID]
	if !ok {
		return domain.StrategySession{}, repository.ErrNotFound
	}
	if userID > 0 && s.UserID != userID {
		return domain.StrategySession{}, repository.ErrNotFound
	}
	return s, nil
}

func (s *stubRepo) CreateUser(_ context.Context, user domain.User) (domain.User, error) {
	if s.users == nil {
		s.users = map[string]domain.User{}
	}
	if _, ok := s.users[user.Username]; ok {
		return domain.User{}, errors.New("duplicate key")
	}
	user.ID = int64(len(s.users) + 1)
	s.users[user.Username] = user
	return user, nil
}

func (s *stubRepo) GetUserByUsername(_ context.Context, username string) (domain.User, error) {
	if s.users == nil {
		return domain.User{}, repository.ErrNotFound
	}
	user, ok := s.users[username]
	if !ok {
		return domain.User{}, repository.ErrNotFound
	}
	return user, nil
}

func (s *stubRepo) GetUser(_ context.Context, userID int64) (domain.User, error) {
	for _, u := range s.users {
		if u.ID == userID {
			return u, nil
		}
	}
	return domain.User{}, repository.ErrNotFound
}

func (s *stubRepo) CreatePortfolio(_ context.Context, portfolio domain.Portfolio) (int64, error) {
	if s.createPortfolioErr != nil {
		return 0, s.createPortfolioErr
	}
	s.createdPortfolio = portfolio
	return 1, nil
}
func (s *stubRepo) GetPortfolio(_ context.Context, id, userID int64) (domain.Portfolio, error) {
	if s.err != nil {
		return domain.Portfolio{}, s.err
	}
	if s.portfolio.PortfolioID != 0 && s.portfolio.PortfolioID != id {
		return domain.Portfolio{}, repository.ErrNotFound
	}
	if userID > 0 && s.portfolio.UserID != userID {
		return domain.Portfolio{}, repository.ErrNotFound
	}
	return s.portfolio, s.err
}
func (s *stubRepo) ListPortfolios(_ context.Context, userID int64) ([]domain.Portfolio, error) {
	if s.err != nil {
		return nil, s.err
	}
	if s.portfolio.PortfolioID == 0 {
		return nil, nil
	}
	if userID > 0 && s.portfolio.UserID != userID {
		return nil, nil
	}
	return []domain.Portfolio{s.portfolio}, nil
}
func (s *stubRepo) ListPortfoliosPage(ctx context.Context, userID int64, limit, offset int) ([]domain.Portfolio, repository.PageMeta, error) {
	list, err := s.ListPortfolios(ctx, userID)
	if err != nil {
		return nil, repository.PageMeta{}, err
	}
	return list, repository.PageMeta{Total: int64(len(list))}, nil
}
func (s *stubRepo) CreateVenue(_ context.Context, venue domain.Venue) (domain.Venue, error) {
	if s.err != nil {
		return domain.Venue{}, s.err
	}
	if venue.VenueID == 0 {
		venue.VenueID = int64(len(s.createdVenues) + len(s.venues) + 1)
	}
	if venue.CreatedAt.IsZero() {
		venue.CreatedAt = time.Now().UTC()
	}
	if venue.UpdatedAt.IsZero() {
		venue.UpdatedAt = venue.CreatedAt
	}
	s.createdVenues = append(s.createdVenues, venue)
	s.venues = append(s.venues, venue)
	return venue, s.err
}
func (s *stubRepo) GetVenue(_ context.Context, venueID int64, userID int64) (domain.Venue, error) {
	for _, venue := range s.venues {
		if venue.VenueID == venueID && (userID == 0 || venue.UserID == userID) {
			return venue, nil
		}
	}
	return domain.Venue{}, repository.ErrNotFound
}
func (s *stubRepo) ListVenues(_ context.Context, userID int64, portfolioID int64, includeUnbound bool, includeInactive bool, _ int, _ int) ([]domain.Venue, repository.PageMeta, error) {
	var out []domain.Venue
	for _, venue := range s.venues {
		if userID > 0 && venue.UserID != userID {
			continue
		}
		if portfolioID > 0 {
			if venue.PortfolioID == nil || *venue.PortfolioID != portfolioID {
				continue
			}
		} else if !includeUnbound && venue.PortfolioID == nil {
			continue
		}
		if !includeInactive && venue.Status != domain.VenueStatusActive {
			continue
		}
		out = append(out, venue)
	}
	return out, repository.PageMeta{Total: int64(len(out))}, nil
}
func (s *stubRepo) BindVenue(_ context.Context, userID int64, portfolioID int64, venueID int64, _ string) (domain.Venue, error) {
	portfolio, err := s.GetPortfolio(context.Background(), portfolioID, userID)
	if err != nil {
		return domain.Venue{}, err
	}
	for i, venue := range s.venues {
		if venue.VenueID == venueID && venue.UserID == userID {
			if venue.Environment != portfolio.Environment {
				return domain.Venue{}, repository.ErrConflict
			}
			venue.PortfolioID = &portfolioID
			s.venues[i] = venue
			return venue, nil
		}
	}
	return domain.Venue{}, repository.ErrNotFound
}
func (s *stubRepo) ReleaseVenue(_ context.Context, userID int64, venueID int64, _ string) (domain.Venue, error) {
	for i, venue := range s.venues {
		if venue.VenueID == venueID && venue.UserID == userID {
			venue.PortfolioID = nil
			s.venues[i] = venue
			return venue, nil
		}
	}
	return domain.Venue{}, repository.ErrNotFound
}
func (s *stubRepo) ArchiveVenue(_ context.Context, userID int64, venueID int64, _ string) error {
	for i, venue := range s.venues {
		if venue.VenueID == venueID && venue.UserID == userID {
			s.venues[i].Status = domain.VenueStatusArchived
			return nil
		}
	}
	return repository.ErrNotFound
}
func (s *stubRepo) ListActivePortfolioVenues(_ context.Context, userID int64, portfolioID int64) ([]domain.Venue, error) {
	var out []domain.Venue
	for _, venue := range s.venues {
		if venue.UserID == userID && venue.PortfolioID != nil && *venue.PortfolioID == portfolioID && venue.Status == domain.VenueStatusActive {
			out = append(out, venue)
		}
	}
	return out, nil
}
func (s *stubRepo) CountActiveSessionsForPortfolio(_ context.Context, _ int64, _ int64) (int64, error) {
	return s.activeSessionCount, nil
}
func (s *stubRepo) SaveSessionVenues(_ context.Context, _ string, _ []domain.Venue) error {
	return errors.New("not implemented")
}
func (s *stubRepo) ResolveVenueRouteMeta(_ context.Context, portfolioID int64, exchange domain.Exchange, market domain.Market) (domain.VenueRouteMeta, error) {
	if s.routeMeta.PortfolioID != 0 {
		if s.routeMeta.PortfolioID == portfolioID && s.routeMeta.Exchange == exchange && s.routeMeta.Market == market {
			return s.routeMeta, nil
		}
		return domain.VenueRouteMeta{}, repository.ErrNotFound
	}
	for _, venue := range s.venues {
		if venue.PortfolioID != nil && *venue.PortfolioID == portfolioID && venue.Exchange == exchange && venue.Market == market && venue.Status == domain.VenueStatusActive {
			return domain.VenueRouteMeta{
				PortfolioID:    portfolioID,
				VenueID:        venue.VenueID,
				UserID:         venue.UserID,
				Environment:    venue.Environment,
				Exchange:       venue.Exchange,
				Market:         venue.Market,
				MarginMode:     venue.MarginMode,
				PositionMode:   venue.PositionMode,
				APIKey:         venue.APIKey,
				CredentialInfo: venue.CredentialInfo,
			}, nil
		}
	}
	return domain.VenueRouteMeta{}, repository.ErrNotFound
}
func (s *stubRepo) ResolveVenueRouteMetaByVenue(_ context.Context, portfolioID, venueID int64, exchange domain.Exchange, environment domain.Environment, market domain.Market) (domain.VenueRouteMeta, error) {
	meta, err := s.ResolveVenueRouteMeta(context.Background(), portfolioID, exchange, market)
	if err != nil || meta.VenueID != venueID || meta.Environment != environment {
		return domain.VenueRouteMeta{}, repository.ErrNotFound
	}
	return meta, nil
}
func (s *stubRepo) UpdatePortfolioState(_ context.Context, info domain.OnlinePortfolioInfo) error {
	s.state = info
	return nil
}
func (s *stubRepo) GetPortfolioState(_ context.Context, _ int64) (domain.OnlinePortfolioInfo, error) {
	if s.stateErr != nil {
		return domain.OnlinePortfolioInfo{}, s.stateErr
	}
	return s.state, s.err
}
func (s *stubRepo) UpsertVenueWalletState(_ context.Context, venue domain.Venue, info domain.OnlinePortfolioInfo) error {
	if s.venueStates == nil {
		s.venueStates = map[int64]domain.OnlinePortfolioInfo{}
	}
	s.venueStates[venue.VenueID] = info
	return nil
}
func (s *stubRepo) GetVenueWalletState(_ context.Context, venueID int64, _ int64) (domain.OnlinePortfolioInfo, error) {
	if s.venueStates == nil {
		return domain.OnlinePortfolioInfo{}, repository.ErrNotFound
	}
	info, ok := s.venueStates[venueID]
	if !ok {
		return domain.OnlinePortfolioInfo{}, repository.ErrNotFound
	}
	return info, nil
}
func (s *stubRepo) SaveSnapshot(_ context.Context, _ int64, _ domain.SnapshotReason, _ int64, _ string, snapshotTime time.Time) error {
	s.snapshotTimes = append(s.snapshotTimes, snapshotTime)
	return nil
}

type preflightFactory struct {
	symbolRulesReader       adapter.SymbolRulesReader
	spotRulesSnapshotReader adapter.SpotSymbolRulesSnapshotReader
	spotRiskFactsReader     adapter.SpotRiskFactsReader
	portfolioSnapshotReader adapter.PortfolioSnapshotReader
	leverageManager         adapter.FuturesLeverageManager
	futuresModeReader       adapter.FuturesModeReader
	futuresModeErr          error
	credentialValidator     adapter.CredentialValidator
	symbolRulesErr          error
	spotRulesErr            error
	portfolioSnapshotErr    error
}

type preflightSymbolRulesReader struct {
	rules adapter.SymbolRules
	err   error
}

func (r preflightSymbolRulesReader) ReadSymbolRules(_ context.Context, _ adapter.SymbolRulesRequest) (adapter.SymbolRules, error) {
	if r.err != nil {
		return adapter.SymbolRules{}, r.err
	}
	return r.rules, nil
}

func (f preflightFactory) CredentialValidator() (adapter.CredentialValidator, error) {
	if f.credentialValidator != nil {
		return f.credentialValidator, nil
	}
	return nil, errors.New("not implemented")
}
func (f preflightFactory) PortfolioSnapshotReader() (adapter.PortfolioSnapshotReader, error) {
	if f.portfolioSnapshotErr != nil {
		return nil, f.portfolioSnapshotErr
	}
	if f.portfolioSnapshotReader != nil {
		return f.portfolioSnapshotReader, nil
	}
	return nil, errors.New("not implemented")
}
func (f preflightFactory) SymbolRulesReader() (adapter.SymbolRulesReader, error) {
	if f.symbolRulesErr != nil {
		return nil, f.symbolRulesErr
	}
	if f.symbolRulesReader != nil {
		return f.symbolRulesReader, nil
	}
	return nil, errors.New("not implemented")
}

func (f preflightFactory) SpotSymbolRulesSnapshotReader() (adapter.SpotSymbolRulesSnapshotReader, error) {
	if f.spotRulesErr != nil {
		return nil, f.spotRulesErr
	}
	if f.spotRulesSnapshotReader != nil {
		return f.spotRulesSnapshotReader, nil
	}
	return nil, errors.New("not implemented")
}
func (f preflightFactory) SpotRiskFactsReader() (adapter.SpotRiskFactsReader, error) {
	if f.spotRiskFactsReader != nil {
		return f.spotRiskFactsReader, nil
	}
	return nil, errors.New("not implemented")
}
func (f preflightFactory) OrderExecutor() (adapter.OrderExecutor, error) {
	return nil, errors.New("not implemented")
}
func (f preflightFactory) OrderCapabilityProvider() (adapter.OrderCapabilityProvider, error) {
	return nil, errors.New("not implemented")
}
func (f preflightFactory) OrderStateReader() (adapter.OrderStateReader, error) {
	return nil, errors.New("not implemented")
}
func (f preflightFactory) OrderCanceller() (adapter.OrderCanceller, error) {
	return nil, errors.New("not implemented")
}
func (f preflightFactory) FuturesLeverageManager() (adapter.FuturesLeverageManager, error) {
	if f.leverageManager != nil {
		return f.leverageManager, nil
	}
	return nil, errors.New("not implemented")
}

func (f preflightFactory) FuturesModeReader() (adapter.FuturesModeReader, error) {
	if f.futuresModeErr != nil {
		return nil, f.futuresModeErr
	}
	if f.futuresModeReader != nil {
		return f.futuresModeReader, nil
	}
	return preflightFuturesModeReader{}, nil
}

type preflightFuturesModeReader struct{}

func (preflightFuturesModeReader) GetFuturesPositionMode(context.Context, adapter.FuturesModeRequest) (string, error) {
	return "one_way", nil
}

func (preflightFuturesModeReader) GetFuturesSymbolMarginMode(context.Context, adapter.FuturesModeRequest) (string, error) {
	return "cross", nil
}

type preflightCredentialValidator struct{}

func (preflightCredentialValidator) ValidateCredential(_ context.Context, raw json.RawMessage) (adapter.ParsedCredential, error) {
	var payload map[string]string
	if err := json.Unmarshal(raw, &payload); err != nil {
		return adapter.ParsedCredential{}, err
	}
	return adapter.ParsedCredential{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Raw:         raw,
		Metadata:    payload,
	}, nil
}

type preflightLeverageManager struct {
	currentLeverage int32
	getCalls        []adapter.FuturesLeverageRequest
	setCalls        []adapter.FuturesLeverageRequest
	getErr          error
	setErr          error
}

func (m *preflightLeverageManager) GetFuturesLeverage(_ context.Context, req adapter.FuturesLeverageRequest) (adapter.FuturesLeverageState, error) {
	m.getCalls = append(m.getCalls, req)
	if m.getErr != nil {
		return adapter.FuturesLeverageState{}, m.getErr
	}
	return adapter.FuturesLeverageState{Symbol: req.Symbol, Leverage: m.currentLeverage}, nil
}

func (m *preflightLeverageManager) SetFuturesLeverage(_ context.Context, req adapter.FuturesLeverageRequest) (adapter.FuturesLeverageState, error) {
	m.setCalls = append(m.setCalls, req)
	if m.setErr != nil {
		return adapter.FuturesLeverageState{}, m.setErr
	}
	m.currentLeverage = req.Leverage
	return adapter.FuturesLeverageState{Symbol: req.Symbol, Leverage: req.Leverage}, nil
}

// Strategy management stubs (no-op; overridden in strategy-specific tests via strategyStubRepo).
func (s *stubRepo) CreateStrategy(_ context.Context, _ domain.Strategy) (int64, error) {
	return 0, errors.New("not implemented")
}
func (s *stubRepo) GetStrategy(_ context.Context, _, _ int64) (domain.Strategy, error) {
	return domain.Strategy{}, errors.New("not implemented")
}
func (s *stubRepo) ListStrategies(_ context.Context, _ int64, _ string, _ bool) ([]domain.Strategy, error) {
	return nil, errors.New("not implemented")
}
func (s *stubRepo) ListStrategiesPage(_ context.Context, _ int64, _ string, _ bool, _, _ int) ([]domain.Strategy, repository.PageMeta, error) {
	return nil, repository.PageMeta{}, errors.New("not implemented")
}
func (s *stubRepo) ArchiveStrategy(_ context.Context, _ int64) error {
	return errors.New("not implemented")
}
func (s *stubRepo) MountStrategy(_ context.Context, _, _ int64) error {
	return errors.New("not implemented")
}
func (s *stubRepo) UnmountStrategy(_ context.Context, _, _ int64) error {
	return errors.New("not implemented")
}
func (s *stubRepo) ActivateStrategy(_ context.Context, _, _ int64) error {
	return errors.New("not implemented")
}
func (s *stubRepo) DeactivateStrategy(_ context.Context, _, _ int64) error {
	return errors.New("not implemented")
}
func (s *stubRepo) SaveSession(_ context.Context, _ domain.StrategySession) error {
	return errors.New("not implemented")
}
func (s *stubRepo) BeginStrategyLaunch(_ context.Context, _ domain.StrategyLaunchOperation, _ []domain.TargetAdmission) error {
	return errors.New("not implemented")
}
func (s *stubRepo) RecordLeverageAttempt(_ context.Context, _ domain.LeverageApplyAttempt) error {
	return errors.New("not implemented")
}
func (s *stubRepo) CommitStrategyLaunch(_ context.Context, _ string, _ domain.StrategySession, _ []domain.SessionTargetLeverageFact, _ []orderrisk.StoredSpotRiskFact) error {
	return errors.New("not implemented")
}
func (s *stubRepo) FailStrategyLaunch(_ context.Context, _ string, _ domain.StrategyLaunchOperation, _ bool) error {
	return errors.New("not implemented")
}
func (s *stubRepo) FailStrategyLaunchWithNotification(_ context.Context, _ string, _ domain.StrategyLaunchOperation, _ domain.StrategyLeverageNotification) error {
	return errors.New("not implemented")
}
func (s *stubRepo) ListSessionTargetLeverageFacts(_ context.Context, _ string) ([]domain.SessionTargetLeverageFact, error) {
	return nil, errors.New("not implemented")
}
func (s *stubRepo) ReleaseSessionTargetAdmissions(_ context.Context, _ string) error {
	return errors.New("not implemented")
}
func (s *stubRepo) UpdateSession(_ context.Context, _ string, _ string, _ int, _ string, _ string) error {
	return errors.New("not implemented")
}
func (s *stubRepo) UpdateSessionWithIndicatorFinalization(_ context.Context, _ string, _ string, _ int, _ repository.SessionError, _ string, _ *bool, _ string) error {
	return errors.New("not implemented")
}
func (s *stubRepo) GetSession(_ context.Context, _ string, _ int64) (domain.StrategySession, error) {
	return domain.StrategySession{}, errors.New("not implemented")
}
func (s *stubRepo) ListSessions(_ context.Context, _, _ int64, _, _ int) ([]domain.StrategySession, error) {
	return nil, errors.New("not implemented")
}
func (s *stubRepo) ListSessionsPage(_ context.Context, _ repository.SessionListFilter) ([]domain.StrategySession, repository.PageMeta, error) {
	return nil, repository.PageMeta{}, errors.New("not implemented")
}
func (s *stubRepo) ListSessionSnapshots(_ context.Context, _ string, _ int64, limit, offset int) ([]domain.SnapshotRow, int64, bool, error) {
	s.lastSnapshotsLimit = limit
	s.lastSnapshotsOffset = offset
	if s.sessionSnapshots == nil {
		return nil, 0, false, nil
	}
	start := offset
	if start > len(s.sessionSnapshots) {
		start = len(s.sessionSnapshots)
	}
	end := start + limit
	if end > len(s.sessionSnapshots) {
		end = len(s.sessionSnapshots)
	}
	page := s.sessionSnapshots[start:end]
	hasMore := end < len(s.sessionSnapshots)
	return append([]domain.SnapshotRow(nil), page...), int64(len(s.sessionSnapshots)), hasMore, nil
}
func (s *stubRepo) ListReconciliationRuns(_ context.Context, _ string, _ int64, limit, offset int) ([]domain.ReconciliationRun, int64, bool, error) {
	s.lastReconciliationLimit = limit
	s.lastReconciliationOffset = offset
	start := offset
	if start > len(s.reconciliationRuns) {
		start = len(s.reconciliationRuns)
	}
	end := start + limit
	if end > len(s.reconciliationRuns) {
		end = len(s.reconciliationRuns)
	}
	page := s.reconciliationRuns[start:end]
	hasMore := end < len(s.reconciliationRuns)
	return append([]domain.ReconciliationRun(nil), page...), int64(len(s.reconciliationRuns)), hasMore, nil
}
func (s *stubRepo) GetSessionReconciliationSummary(_ context.Context, _ string, _ int64) (int64, int64, int64, error) {
	var hardFails, softFails int64
	for _, r := range s.reconciliationRuns {
		if !r.HardPass {
			hardFails++
		}
		if !r.SoftPass {
			softFails++
		}
	}
	return int64(len(s.reconciliationRuns)), hardFails, softFails, nil
}
func (s *stubRepo) ListRunningSessions(_ context.Context, _ string) ([]domain.StrategySession, error) {
	return nil, errors.New("not implemented")
}
func (s *stubRepo) MarkRuntimeSessionsRecoverable(_ context.Context, _ string, _ string) (int64, error) {
	return 0, errors.New("not implemented")
}
func (s *stubRepo) SaveStrategyIndicatorsV2(_ context.Context, _ string, defs []domain.StrategyIndicatorDefinitionV2, chunks []domain.StrategyIndicatorChunkV2) (int, int, error) {
	s.indicatorDefinitionsV2 = append([]domain.StrategyIndicatorDefinitionV2(nil), defs...)
	s.indicatorChunksV2 = append([]domain.StrategyIndicatorChunkV2(nil), chunks...)
	return len(defs), len(chunks), nil
}

func (s *stubRepo) FinalizeStrategyIndicatorChunksV2(_ context.Context, _ string, chunks []domain.StrategyIndicatorChunkFinalizationV2) (int, error) {
	for _, finalization := range chunks {
		for index := range s.indicatorChunksV2 {
			chunk := &s.indicatorChunksV2[index]
			if chunk.StreamKey == finalization.StreamKey &&
				chunk.IndicatorKey == finalization.IndicatorKey &&
				chunk.ChunkIndex == finalization.ChunkIndex &&
				chunk.Revision == finalization.ExpectedRevision {
				chunk.Finalized = true
			}
		}
	}
	return len(chunks), nil
}

func (s *stubRepo) ListStrategyIndicatorDefinitionsV2(_ context.Context, _, streamKey string) ([]domain.StrategyIndicatorDefinitionV2, error) {
	var out []domain.StrategyIndicatorDefinitionV2
	for _, item := range s.indicatorDefinitionsV2 {
		if streamKey == "" || item.StreamKey == streamKey {
			out = append(out, item)
		}
	}
	return out, nil
}

func (s *stubRepo) ListStrategyIndicatorChunksV2(_ context.Context, filter repository.StrategyIndicatorChunkFilter) ([]domain.StrategyIndicatorChunkV2, error) {
	var out []domain.StrategyIndicatorChunkV2
	for _, item := range s.indicatorChunksV2 {
		if filter.StreamKey != "" && item.StreamKey != filter.StreamKey {
			continue
		}
		if item.EndTimeMS < filter.StartTimeMS ||
			item.StartTimeMS > filter.EndTimeMS {
			continue
		}
		out = append(out, item)
	}
	return out, nil
}
func (s *stubRepo) ListPortfolioStrategies(_ context.Context, _ int64) ([]domain.PortfolioStrategy, error) {
	return nil, errors.New("not implemented")
}
func (s *stubRepo) GetActiveStrategy(_ context.Context, _ int64) (domain.Strategy, error) {
	return domain.Strategy{}, errors.New("not implemented")
}
func (s *stubRepo) SaveReconciliationRun(_ context.Context, _ domain.ReconciliationRun) error {
	return nil
}
func (s *stubRepo) GetNotificationSettings(_ context.Context, userID int64) (domain.NotificationSettings, error) {
	if s.notificationSettings.UserID == 0 {
		return domain.NotificationSettings{UserID: userID, Enabled: true, SystemEnabled: true, StrategyEnabled: true, CustomEnabled: true}, nil
	}
	return s.notificationSettings, nil
}
func (s *stubRepo) UpsertNotificationSettings(_ context.Context, settings domain.NotificationSettings) (domain.NotificationSettings, error) {
	s.notificationSettings = settings
	return settings, nil
}
func (s *stubRepo) GetNotificationChannel(_ context.Context, userID int64, channel string) (domain.NotificationChannel, error) {
	if s.notificationChannel.UserID == 0 {
		return domain.NotificationChannel{UserID: userID, Channel: channel, Status: domain.NotificationChannelStatusUnbound}, nil
	}
	return s.notificationChannel, nil
}
func (s *stubRepo) FindNotificationChannelByBindCodeHash(_ context.Context, codeHash string, _ time.Time) (domain.NotificationChannel, error) {
	if s.notificationChannel.BindCodeHash == codeHash && s.notificationChannel.Status == domain.NotificationChannelStatusPending {
		return s.notificationChannel, nil
	}
	return domain.NotificationChannel{}, repository.ErrNotFound
}
func (s *stubRepo) UpsertNotificationBindCode(_ context.Context, userID int64, channel string, codeHash string, expiresAt time.Time) (domain.NotificationChannel, error) {
	s.notificationChannel = domain.NotificationChannel{UserID: userID, Channel: channel, Status: domain.NotificationChannelStatusPending, BindCodeHash: codeHash, BindCodeExpiresAt: &expiresAt}
	return s.notificationChannel, nil
}
func (s *stubRepo) BindNotificationChannel(_ context.Context, userID int64, channel string, targetID string, targetType string, targetLabel string, now time.Time) (domain.NotificationChannel, error) {
	s.notificationChannel = domain.NotificationChannel{UserID: userID, Channel: channel, Status: domain.NotificationChannelStatusBound, TargetID: targetID, TargetType: targetType, TargetLabel: targetLabel, BoundAt: &now}
	return s.notificationChannel, nil
}
func (s *stubRepo) RevokeNotificationChannel(_ context.Context, userID int64, channel string, now time.Time) error {
	s.notificationChannel = domain.NotificationChannel{UserID: userID, Channel: channel, Status: domain.NotificationChannelStatusRevoked, RevokedAt: &now}
	return nil
}
func (s *stubRepo) UpdateNotificationDeliveryStatus(_ context.Context, _ int64, _ string, status string, errText string, _ time.Time) error {
	s.deliveryStatus = status
	s.deliveryError = errText
	return nil
}
func (s *stubRepo) GetNotificationPlan(_ context.Context, planCode string) (domain.NotificationPlan, error) {
	if s.notificationPlan.PlanCode == "" {
		return domain.NotificationPlan{PlanCode: planCode}, nil
	}
	return s.notificationPlan, nil
}

// Phase D2 (2026-05-06): market-data control-plane stub methods removed
// alongside the proto + repository methods. The control plane now lives
// in control-panel-service.

func TestCreatePortfolioStoresDescription(t *testing.T) {
	repo := &stubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.CreatePortfolio(context.Background(), &portfoliov1.CreatePortfolioRequest{
		UserId:      serviceTestUserID,
		Name:        "  backtest-main  ",
		Environment: int32(domain.EnvironmentBacktest),
		Description: "  ETH backtest workspace  ",
	})
	if err != nil {
		t.Fatalf("CreatePortfolio: %v", err)
	}
	if got := repo.createdPortfolio.Description; got != "ETH backtest workspace" {
		t.Fatalf("stored description = %q", got)
	}
	if got := resp.GetDescription(); got != "ETH backtest workspace" {
		t.Fatalf("response description = %q", got)
	}
}

func TestCreateBacktestPortfolioDoesNotCreateVenue(t *testing.T) {
	repo := &stubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.CreatePortfolio(context.Background(), &portfoliov1.CreatePortfolioRequest{
		UserId:      serviceTestUserID,
		Name:        "backtest-main",
		Environment: int32(domain.EnvironmentBacktest),
		Description: "simulation",
	})
	if err != nil {
		t.Fatalf("CreatePortfolio: %v", err)
	}
	if resp.GetEnvironment() != int32(domain.EnvironmentBacktest) {
		t.Fatalf("response environment = %d", resp.GetEnvironment())
	}
	if got := repo.createdPortfolio.Environment; got != domain.EnvironmentBacktest {
		t.Fatalf("portfolio environment = %v", got)
	}
	if len(repo.createdVenues) != 0 {
		t.Fatalf("created venues len = %d, want 0", len(repo.createdVenues))
	}
	if len(repo.venueStates) != 0 {
		t.Fatalf("venue wallet states len = %d, want 0", len(repo.venueStates))
	}
}

func TestCreateBacktestPortfolioDoesNotRequireSyntheticVenueKey(t *testing.T) {
	original := newBacktestVenueAPIKey
	newBacktestVenueAPIKey = func() (string, error) {
		return "", errors.New("rng unavailable")
	}
	defer func() {
		newBacktestVenueAPIKey = original
	}()

	repo := &stubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.CreatePortfolio(context.Background(), &portfoliov1.CreatePortfolioRequest{
		UserId:      serviceTestUserID,
		Name:        "backtest-main",
		Environment: int32(domain.EnvironmentBacktest),
		Description: "simulation",
	})
	if err != nil {
		t.Fatalf("CreatePortfolio: %v", err)
	}
	if resp.GetPortfolioId() == 0 || repo.createdPortfolio.Name != "backtest-main" {
		t.Fatalf("portfolio was not persisted: resp=%+v portfolio=%+v", resp, repo.createdPortfolio)
	}
	if len(repo.createdVenues) != 0 || repo.state.PortfolioID != 0 || len(repo.venueStates) != 0 {
		t.Fatalf("CreatePortfolio must not write venue state: portfolio=%+v venues=%+v state=%+v venue_states=%+v",
			repo.createdPortfolio, repo.createdVenues, repo.state, repo.venueStates)
	}
}

func TestCreatePortfolioConflictReturnsAlreadyExists(t *testing.T) {
	repo := &stubRepo{createPortfolioErr: repository.ErrConflict}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.CreatePortfolio(context.Background(), &portfoliov1.CreatePortfolioRequest{
		Name:        "duplicate",
		Environment: int32(domain.EnvironmentDemo),
		UserId:      serviceTestUserID,
	})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("CreatePortfolio code = %v, want AlreadyExists (err=%v)", status.Code(err), err)
	}
	if !strings.Contains(status.Convert(err).Message(), "duplicate") {
		t.Fatalf("CreatePortfolio message = %q, want portfolio name", status.Convert(err).Message())
	}
}

func TestCreateDemoVenueEncryptsCredentials(t *testing.T) {
	mgr, err := credential.NewManager("12345678901234567890123456789012", "test-v1")
	if err != nil {
		t.Fatalf("credential manager: %v", err)
	}
	repo := &stubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil, WithCredentialManager(mgr))

	resp, err := svc.CreateVenue(context.Background(), &portfoliov1.CreateVenueRequest{
		UserId:         serviceTestUserID,
		Environment:    int32(domain.EnvironmentDemo),
		Exchange:       int32(domain.ExchangeBinance),
		Market:         int32(domain.MarketPerpetualFutures),
		Status:         int32(domain.VenueStatusActive),
		DisplayName:    "Binance testnet",
		ApiKey:         " api-key-1 ",
		CredentialJson: `{"api_secret":"secret-1"}`,
		MarginMode:     int32(domain.MarginModeCross),
		PositionMode:   int32(domain.PositionModeOneWay),
	})
	if err != nil {
		t.Fatalf("CreateVenue: %v", err)
	}
	expectedFingerprint := credential.Fingerprint("api-key-1")
	if resp.GetVenue().GetCredentialFingerprint() != expectedFingerprint {
		t.Fatalf("response credential_fingerprint = %q, want %q",
			resp.GetVenue().GetCredentialFingerprint(), expectedFingerprint)
	}
	if len(repo.createdVenues) != 1 {
		t.Fatalf("created venues len = %d, want 1", len(repo.createdVenues))
	}
	stored := repo.createdVenues[0]
	if stored.CredentialFingerprint != expectedFingerprint {
		t.Fatalf("stored credential_fingerprint = %q, want %q",
			stored.CredentialFingerprint, expectedFingerprint)
	}
	if stored.CredentialInfo == "" || stored.CredentialInfo == `{"api_secret":"secret-1"}` {
		t.Fatalf("credential_info was not encrypted: %q", stored.CredentialInfo)
	}
	plain, err := mgr.Decrypt(stored.CredentialInfo)
	if err != nil {
		t.Fatalf("decrypt stored credential: %v", err)
	}
	if plain != `{"api_secret":"secret-1"}` {
		t.Fatalf("decrypted credential = %q", plain)
	}
	if stored.APIKey != "api-key-1" {
		t.Fatalf("api_key = %q", stored.APIKey)
	}
}

func TestCreateBacktestVenueRejectsCallerAPIKey(t *testing.T) {
	repo := &stubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.CreateVenue(context.Background(), &portfoliov1.CreateVenueRequest{
		UserId:       serviceTestUserID,
		Environment:  int32(domain.EnvironmentBacktest),
		Exchange:     int32(domain.ExchangeBinance),
		Market:       int32(domain.MarketPerpetualFutures),
		ApiKey:       "user-supplied-key",
		MarginMode:   int32(domain.MarginModeCross),
		PositionMode: int32(domain.PositionModeOneWay),
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CreateVenue error = %v, want InvalidArgument", err)
	}
	if len(repo.createdVenues) != 0 {
		t.Fatalf("created venues len = %d, want 0", len(repo.createdVenues))
	}
}

func TestCreateBacktestVenueRejectsCallerCredentialJSON(t *testing.T) {
	repo := &stubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.CreateVenue(context.Background(), &portfoliov1.CreateVenueRequest{
		UserId:         serviceTestUserID,
		Environment:    int32(domain.EnvironmentBacktest),
		Exchange:       int32(domain.ExchangeBinance),
		Market:         int32(domain.MarketPerpetualFutures),
		CredentialJson: `{}`,
		MarginMode:     int32(domain.MarginModeCross),
		PositionMode:   int32(domain.PositionModeOneWay),
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CreateVenue error = %v, want InvalidArgument", err)
	}
	if len(repo.createdVenues) != 0 {
		t.Fatalf("created venues len = %d, want 0", len(repo.createdVenues))
	}
}

func TestCreateBacktestVenueGeneratesSyntheticAPIKey(t *testing.T) {
	portfolioID := int64(42)
	repo := &stubRepo{portfolio: domain.Portfolio{
		PortfolioID: portfolioID,
		UserID:      serviceTestUserID,
		Environment: domain.EnvironmentBacktest,
		Status:      domain.PortfolioStatusActive,
	}}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.CreateVenue(context.Background(), &portfoliov1.CreateVenueRequest{
		UserId:       serviceTestUserID,
		PortfolioId:  portfolioID,
		Environment:  int32(domain.EnvironmentBacktest),
		Exchange:     int32(domain.ExchangeBinance),
		Market:       int32(domain.MarketPerpetualFutures),
		MarginMode:   int32(domain.MarginModeCross),
		PositionMode: int32(domain.PositionModeOneWay),
	})
	if err != nil {
		t.Fatalf("CreateVenue: %v", err)
	}
	if len(repo.createdVenues) != 1 {
		t.Fatalf("created venues len = %d, want 1", len(repo.createdVenues))
	}
	stored := repo.createdVenues[0]
	if !venuekeys.IsBacktestAPIKey(stored.APIKey) {
		t.Fatalf("stored api_key = %q, want synthetic", stored.APIKey)
	}
	if resp.GetVenue().GetApiKey() != stored.APIKey {
		t.Fatalf("response api_key = %q, want stored %q", resp.GetVenue().GetApiKey(), stored.APIKey)
	}
	if stored.CredentialInfo != "" || stored.CredentialKeyVersion != "synthetic" || stored.CredentialFingerprint != "" {
		t.Fatalf("stored credential fields = info:%q version:%q fingerprint:%q",
			stored.CredentialInfo, stored.CredentialKeyVersion, stored.CredentialFingerprint)
	}
}

func TestCreateUnboundBacktestVenueInitializesWalletState(t *testing.T) {
	repo := &stubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.CreateVenue(context.Background(), &portfoliov1.CreateVenueRequest{
		UserId:       serviceTestUserID,
		Environment:  int32(domain.EnvironmentBacktest),
		Exchange:     int32(domain.ExchangeBinance),
		Market:       int32(domain.MarketPerpetualFutures),
		MarginMode:   int32(domain.MarginModeCross),
		PositionMode: int32(domain.PositionModeOneWay),
	})
	if err != nil {
		t.Fatalf("CreateVenue: %v", err)
	}
	if resp.GetVenue().GetPortfolioId() != 0 {
		t.Fatalf("response portfolio_id = %d, want unbound", resp.GetVenue().GetPortfolioId())
	}
	if len(repo.createdVenues) != 1 {
		t.Fatalf("created venues len = %d, want 1", len(repo.createdVenues))
	}
	if repo.createdVenues[0].PortfolioID != nil {
		t.Fatalf("created venue portfolio_id = %v, want nil", *repo.createdVenues[0].PortfolioID)
	}
	if len(repo.venueStates) != 1 {
		t.Fatalf("venue wallet states len = %d, want 1", len(repo.venueStates))
	}
	state := repo.venueStates[repo.createdVenues[0].VenueID]
	if state.PortfolioID != 0 {
		t.Fatalf("wallet state portfolio_id = %d, want 0 for unbound venue", state.PortfolioID)
	}
	if state.Futures.MarginMode != "cross" || state.Futures.PositionMode != "one_way" {
		t.Fatalf("state futures modes = %q/%q, want cross/one_way", state.Futures.MarginMode, state.Futures.PositionMode)
	}
}

func TestCreateBoundBacktestVenueInitializesWalletState(t *testing.T) {
	portfolioID := int64(42)
	repo := &stubRepo{
		portfolio: domain.Portfolio{
			PortfolioID: portfolioID,
			UserID:      serviceTestUserID,
			Environment: domain.EnvironmentBacktest,
			Status:      domain.PortfolioStatusActive,
		},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.CreateVenue(context.Background(), &portfoliov1.CreateVenueRequest{
		UserId:       serviceTestUserID,
		PortfolioId:  portfolioID,
		Environment:  int32(domain.EnvironmentBacktest),
		Exchange:     int32(domain.ExchangeBinance),
		Market:       int32(domain.MarketPerpetualFutures),
		MarginMode:   int32(domain.MarginModeCross),
		PositionMode: int32(domain.PositionModeOneWay),
	})
	if err != nil {
		t.Fatalf("CreateVenue: %v", err)
	}
	if len(repo.venueStates) != 1 {
		t.Fatalf("venue wallet states len = %d, want 1", len(repo.venueStates))
	}
	venueID := repo.createdVenues[0].VenueID
	state := repo.venueStates[venueID]
	if state.PortfolioID != portfolioID || state.Environment != domain.EnvironmentBacktest {
		t.Fatalf("state = %+v, want backtest portfolio %d", state, portfolioID)
	}
	if state.Futures.MarginMode != "cross" || state.Futures.PositionMode != "one_way" {
		t.Fatalf("state futures modes = %q/%q, want cross/one_way", state.Futures.MarginMode, state.Futures.PositionMode)
	}
}

func TestCreateBacktestFuturesVenueUsesOnlyFuturesBootstrapWalletState(t *testing.T) {
	repo := &stubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.CreateVenue(context.Background(), &portfoliov1.CreateVenueRequest{
		UserId:           serviceTestUserID,
		Environment:      int32(domain.EnvironmentBacktest),
		Exchange:         int32(domain.ExchangeBinance),
		Market:           int32(domain.MarketPerpetualFutures),
		MarginMode:       int32(domain.MarginModeCross),
		PositionMode:     int32(domain.PositionModeOneWay),
		TotalValue:       1500,
		WalletBalance:    1500,
		AvailableBalance: 1400,
		Futures: &portfoliov1.FuturesWallet{
			MarginMode:       "cross",
			PositionMode:     "one_way",
			InitialBalance:   1500,
			WalletBalance:    1500,
			AvailableBalance: 1400,
			MarginBalance:    1500,
			Positions: []*portfoliov1.FuturesPosition{{
				Symbol:         "ETHUSDT",
				PositionSide:   portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_BOTH,
				InitialBalance: 500,
				Leverage:       10,
				FeeRate:        0.0004,
			}},
		},
	})
	if err != nil {
		t.Fatalf("CreateVenue: %v", err)
	}
	state := repo.venueStates[resp.GetVenue().GetVenueId()]
	if state.TotalValue != 1500 || state.WalletBalance != 1500 || state.AvailableBalance != 1400 {
		t.Fatalf("state totals = %+v, want bootstrap totals", state)
	}
	if state.Futures.InitialBalance != 1500 || len(state.Futures.Positions) != 1 || state.Futures.Positions[0].Symbol != "ETHUSDT" {
		t.Fatalf("futures state = %+v, want bootstrap futures", state.Futures)
	}
	if len(state.Spot.Assets) != 0 {
		t.Fatalf("Spot wallet leaked into Futures venue state: %+v", state.Spot)
	}
}

func TestCreateBacktestSpotVenueUsesOnlyCanonicalSpotBootstrapWalletState(t *testing.T) {
	repo := &stubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.CreateVenue(context.Background(), &portfoliov1.CreateVenueRequest{
		UserId:           serviceTestUserID,
		Environment:      int32(domain.EnvironmentBacktest),
		Exchange:         int32(domain.ExchangeBinance),
		Market:           int32(domain.MarketSpot),
		TotalValue:       600,
		WalletBalance:    600,
		AvailableBalance: 100,
		Spot: &portfoliov1.SpotWallet{Assets: []*portfoliov1.SpotAsset{
			{Asset: "USDT", FreeDecimal: "100.00000000", LockedDecimal: "0.00000000"},
			{Asset: "BTC", FreeDecimal: "0.01000000", LockedDecimal: "0.00000000", AvgEntryPriceDecimal: "50000"},
		}},
	})
	if err != nil {
		t.Fatalf("CreateVenue: %v", err)
	}
	state := repo.venueStates[resp.GetVenue().GetVenueId()]
	if state.TotalValue != 600 || state.AvailableBalance != 100 || len(state.Spot.Assets) != 2 || state.Spot.Assets[0].Asset != "USDT" || state.Spot.Assets[1].Asset != "BTC" {
		t.Fatalf("Spot bootstrap state = %+v", state)
	}
	if state.Futures.InitialBalance != 0 || len(state.Futures.Positions) != 0 {
		t.Fatalf("Futures wallet leaked into Spot venue state: %+v", state.Futures)
	}
}

func TestCreateBacktestVenueRejectsCrossMarketWalletPayload(t *testing.T) {
	tests := []struct {
		name    string
		market  domain.Market
		futures *portfoliov1.FuturesWallet
		spot    *portfoliov1.SpotWallet
	}{
		{
			name:    "Futures venue rejects Spot wallet",
			market:  domain.MarketPerpetualFutures,
			futures: &portfoliov1.FuturesWallet{InitialBalance: 1000},
			spot:    &portfoliov1.SpotWallet{Assets: []*portfoliov1.SpotAsset{{Asset: "USDT", FreeDecimal: "100.00000000", LockedDecimal: "0"}}},
		},
		{
			name:    "Spot venue rejects Futures wallet",
			market:  domain.MarketSpot,
			futures: &portfoliov1.FuturesWallet{InitialBalance: 1000},
			spot:    &portfoliov1.SpotWallet{Assets: []*portfoliov1.SpotAsset{{Asset: "USDT", FreeDecimal: "100.00000000", LockedDecimal: "0"}}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubRepo{}
			svc := NewPortfolioGRPCService(repo, nil, nil, nil)
			marginMode := int32(0)
			positionMode := int32(0)
			if tc.market != domain.MarketSpot {
				marginMode = int32(domain.MarginModeCross)
				positionMode = int32(domain.PositionModeOneWay)
			}

			_, err := svc.CreateVenue(context.Background(), &portfoliov1.CreateVenueRequest{
				UserId:       serviceTestUserID,
				Environment:  int32(domain.EnvironmentBacktest),
				Exchange:     int32(domain.ExchangeBinance),
				Market:       int32(tc.market),
				MarginMode:   marginMode,
				PositionMode: positionMode,
				Futures:      tc.futures,
				Spot:         tc.spot,
			})

			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("CreateVenue error=%v, want InvalidArgument", err)
			}
			if len(repo.createdVenues) != 0 || len(repo.venueStates) != 0 {
				t.Fatalf("cross-market wallet mutated state: venues=%+v wallet_states=%+v", repo.createdVenues, repo.venueStates)
			}
		})
	}
}

func TestGetVenueOnlineInfoBacktestUnboundReturnsVenueWalletState(t *testing.T) {
	repo := &stubRepo{
		venues: []domain.Venue{{
			VenueID:      53,
			UserID:       serviceTestUserID,
			Exchange:     domain.ExchangeBinance,
			Market:       domain.MarketPerpetualFutures,
			Environment:  domain.EnvironmentBacktest,
			Status:       domain.VenueStatusActive,
			MarginMode:   domain.MarginModeCross,
			PositionMode: domain.PositionModeOneWay,
		}},
		venueStates: map[int64]domain.OnlinePortfolioInfo{
			53: {
				Environment:      domain.EnvironmentBacktest,
				TotalValue:       1000,
				WalletBalance:    1000,
				AvailableBalance: 900,
				Futures:          domain.FuturesWallet{MarginMode: "cross", PositionMode: "one_way", WalletBalance: 1000, AvailableBalance: 900},
				UpdatedAt:        time.Now().UTC(),
			},
		},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.GetVenueOnlineInfo(context.Background(), &portfoliov1.GetVenueOnlineInfoRequest{
		UserId:  serviceTestUserID,
		VenueId: 53,
	})
	if err != nil {
		t.Fatalf("GetVenueOnlineInfo: %v", err)
	}
	if resp.GetVenue().GetPortfolioId() != 0 {
		t.Fatalf("venue portfolio_id = %d, want unbound", resp.GetVenue().GetPortfolioId())
	}
	if resp.GetWallet().GetTotalValue() != 1000 || resp.GetWallet().GetFutures().GetAvailableBalance() != 900 {
		t.Fatalf("wallet = %+v, want persisted unbound venue state", resp.GetWallet())
	}
}

func TestBindBacktestVenuePreservesExistingWalletState(t *testing.T) {
	portfolioID := int64(42)
	repo := &stubRepo{
		portfolio: domain.Portfolio{
			PortfolioID: portfolioID,
			UserID:      serviceTestUserID,
			Environment: domain.EnvironmentBacktest,
			Status:      domain.PortfolioStatusActive,
		},
		venues: []domain.Venue{{
			VenueID:      53,
			UserID:       serviceTestUserID,
			Exchange:     domain.ExchangeBinance,
			Market:       domain.MarketPerpetualFutures,
			Environment:  domain.EnvironmentBacktest,
			Status:       domain.VenueStatusActive,
			MarginMode:   domain.MarginModeCross,
			PositionMode: domain.PositionModeOneWay,
		}},
		venueStates: map[int64]domain.OnlinePortfolioInfo{
			53: {
				Environment:      domain.EnvironmentBacktest,
				TotalValue:       1234,
				WalletBalance:    1234,
				AvailableBalance: 1200,
				Futures:          domain.FuturesWallet{MarginMode: "cross", PositionMode: "one_way", WalletBalance: 1234, AvailableBalance: 1200},
				UpdatedAt:        time.Now().UTC(),
			},
		},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.BindVenue(context.Background(), &portfoliov1.BindVenueRequest{
		UserId:      serviceTestUserID,
		PortfolioId: portfolioID,
		VenueId:     53,
	})
	if err != nil {
		t.Fatalf("BindVenue: %v", err)
	}
	state := repo.venueStates[53]
	if state.PortfolioID != portfolioID {
		t.Fatalf("wallet state portfolio_id = %d, want %d", state.PortfolioID, portfolioID)
	}
	if state.TotalValue != 1234 || state.AvailableBalance != 1200 {
		t.Fatalf("wallet state was reset: %+v", state)
	}
}

func TestCreateDemoVenueRequiresAPIKey(t *testing.T) {
	mgr, err := credential.NewManager("12345678901234567890123456789012", "test-v1")
	if err != nil {
		t.Fatalf("credential manager: %v", err)
	}
	svc := NewPortfolioGRPCService(&stubRepo{}, nil, nil, nil, WithCredentialManager(mgr))

	_, err = svc.CreateVenue(context.Background(), &portfoliov1.CreateVenueRequest{
		UserId:         serviceTestUserID,
		Environment:    int32(domain.EnvironmentDemo),
		Exchange:       int32(domain.ExchangeBinance),
		Market:         int32(domain.MarketPerpetualFutures),
		CredentialJson: `{"api_secret":"secret-1"}`,
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
}

func TestCreateBoundVenueRejectsEnvironmentMismatch(t *testing.T) {
	repo := &stubRepo{portfolio: domain.Portfolio{
		PortfolioID: 11,
		UserID:      serviceTestUserID,
		Environment: domain.EnvironmentBacktest,
		Status:      domain.PortfolioStatusActive,
	}}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.CreateVenue(context.Background(), &portfoliov1.CreateVenueRequest{
		UserId:      serviceTestUserID,
		PortfolioId: 11,
		Environment: int32(domain.EnvironmentDemo),
		Exchange:    int32(domain.ExchangeBinance),
		Market:      int32(domain.MarketPerpetualFutures),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("code = %v, want FailedPrecondition (err=%v)", status.Code(err), err)
	}
	if len(repo.createdVenues) != 0 {
		t.Fatalf("created venues len = %d, want 0", len(repo.createdVenues))
	}
}

func TestCreateBoundVenueRejectsActiveSessions(t *testing.T) {
	repo := &stubRepo{
		portfolio: domain.Portfolio{
			PortfolioID: 11,
			UserID:      serviceTestUserID,
			Environment: domain.EnvironmentDemo,
			Status:      domain.PortfolioStatusActive,
		},
		activeSessionCount: 1,
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.CreateVenue(context.Background(), &portfoliov1.CreateVenueRequest{
		UserId:      serviceTestUserID,
		PortfolioId: 11,
		Environment: int32(domain.EnvironmentDemo),
		Exchange:    int32(domain.ExchangeBinance),
		Market:      int32(domain.MarketPerpetualFutures),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("code = %v, want FailedPrecondition (err=%v)", status.Code(err), err)
	}
	if len(repo.createdVenues) != 0 {
		t.Fatalf("created venues len = %d, want 0", len(repo.createdVenues))
	}
}

func TestBindVenueRejectsEnvironmentMismatch(t *testing.T) {
	repo := &stubRepo{
		portfolio: domain.Portfolio{
			PortfolioID: 11,
			UserID:      serviceTestUserID,
			Environment: domain.EnvironmentBacktest,
			Status:      domain.PortfolioStatusActive,
		},
		venues: []domain.Venue{{
			VenueID:      22,
			UserID:       serviceTestUserID,
			Environment:  domain.EnvironmentDemo,
			Exchange:     domain.ExchangeBinance,
			Market:       domain.MarketPerpetualFutures,
			Status:       domain.VenueStatusActive,
			MarginMode:   domain.MarginModeCross,
			PositionMode: domain.PositionModeOneWay,
		}},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.BindVenue(context.Background(), &portfoliov1.BindVenueRequest{
		UserId:      serviceTestUserID,
		PortfolioId: 11,
		VenueId:     22,
		Reason:      "test mismatch",
	})
	if err == nil {
		t.Fatal("expected mismatch error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.FailedPrecondition {
		t.Fatalf("code = %v, want FailedPrecondition", st.Code())
	}
}

func TestBindBacktestVenueInitializesWalletState(t *testing.T) {
	portfolioID := int64(11)
	repo := &stubRepo{
		portfolio: domain.Portfolio{
			PortfolioID: portfolioID,
			UserID:      serviceTestUserID,
			Environment: domain.EnvironmentBacktest,
			Status:      domain.PortfolioStatusActive,
		},
		venues: []domain.Venue{{
			VenueID:      22,
			UserID:       serviceTestUserID,
			Environment:  domain.EnvironmentBacktest,
			Exchange:     domain.ExchangeBinance,
			Market:       domain.MarketPerpetualFutures,
			Status:       domain.VenueStatusActive,
			MarginMode:   domain.MarginModeCross,
			PositionMode: domain.PositionModeOneWay,
		}},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.BindVenue(context.Background(), &portfoliov1.BindVenueRequest{
		UserId:      serviceTestUserID,
		PortfolioId: portfolioID,
		VenueId:     22,
		Reason:      "test bind",
	})
	if err != nil {
		t.Fatalf("BindVenue: %v", err)
	}
	if len(repo.venueStates) != 1 {
		t.Fatalf("venue wallet states len = %d, want 1", len(repo.venueStates))
	}
	state := repo.venueStates[22]
	if state.PortfolioID != portfolioID || state.Environment != domain.EnvironmentBacktest {
		t.Fatalf("state = %+v, want backtest portfolio %d", state, portfolioID)
	}
	if state.Futures.MarginMode != "cross" || state.Futures.PositionMode != "one_way" {
		t.Fatalf("state futures modes = %q/%q, want cross/one_way", state.Futures.MarginMode, state.Futures.PositionMode)
	}
}

func TestPreflightStrategySessionReportsMissingVenue(t *testing.T) {
	repo := &stubRepo{portfolio: domain.Portfolio{
		PortfolioID: 11,
		UserID:      serviceTestUserID,
		Environment: domain.EnvironmentDemo,
		Status:      domain.PortfolioStatusActive,
	}}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.PreflightStrategySession(context.Background(), &portfoliov1.PreflightStrategySessionRequest{
		UserId:      serviceTestUserID,
		PortfolioId: 11,
		RequiredRoutes: []*portfoliov1.RequiredRoute{{
			Exchange:             int32(domain.ExchangeBinance),
			Market:               int32(domain.MarketPerpetualFutures),
			RequiredPositionMode: "one_way",
		}},
	})
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	if resp.GetOk() {
		t.Fatal("preflight ok = true, want false")
	}
	if len(resp.GetIssues()) != 1 || resp.GetIssues()[0].GetCode() != "VENUE_MISSING" {
		t.Fatalf("issues = %+v", resp.GetIssues())
	}
	issue := resp.GetIssues()[0]
	if issue.GetExchange() != int32(domain.ExchangeBinance) || issue.GetMarket() != int32(domain.MarketPerpetualFutures) ||
		issue.GetEnvironment() != int32(domain.EnvironmentDemo) || issue.GetRetryable() || issue.GetSource() != "preflight" {
		t.Fatalf("structured issue facts = %+v", issue)
	}
}

func TestRequiredSymbolDescriptorFieldNumbers(t *testing.T) {
	fields := (&portfoliov1.RequiredSymbol{}).ProtoReflect().Descriptor().Fields()
	want := map[string]protoreflect.FieldNumber{
		"exchange":             1,
		"market":               2,
		"symbol":               3,
		"order_target":         4,
		"required_order_types": 5,
	}
	for name, number := range want {
		field := fields.ByName(protoreflect.Name(name))
		if field == nil || field.Number() != number {
			t.Fatalf("RequiredSymbol.%s = %v, want field %d", name, field, number)
		}
	}
}

func TestDecoratePreflightIssuesAddsEnvironmentAndPreservesCreationPointClassification(t *testing.T) {
	issues := []*portfoliov1.PreflightIssue{
		{Code: "SPOT_METADATA_UNAVAILABLE", Message: "metadata refresh failed", Source: "adapter", Retryable: true},
		{Code: "SPOT_MIN_NOTIONAL", Message: "below minimum"},
	}

	decoratePreflightIssues(issues, domain.EnvironmentDemo)

	if issues[0].GetEnvironment() != int32(domain.EnvironmentDemo) || issues[0].GetSource() != "adapter" || !issues[0].GetRetryable() {
		t.Fatalf("transient issue=%#v", issues[0])
	}
	if issues[1].GetEnvironment() != int32(domain.EnvironmentDemo) || issues[1].GetSource() != "preflight" || issues[1].GetRetryable() {
		t.Fatalf("deterministic issue=%#v", issues[1])
	}
}

func TestPreflightIssueDescriptorFieldNumbers(t *testing.T) {
	fields := (&portfoliov1.PreflightIssue{}).ProtoReflect().Descriptor().Fields()
	want := map[string]protoreflect.FieldNumber{
		"code": 1, "message": 2, "exchange": 3, "market": 4, "symbol": 5,
		"venue_id": 6, "filter_type": 7, "environment": 8, "retryable": 9, "source": 10,
	}
	for name, number := range want {
		field := fields.ByName(protoreflect.Name(name))
		if field == nil || field.Number() != number {
			t.Fatalf("PreflightIssue.%s = %v, want field %d", name, field, number)
		}
	}
}

func TestPreflightStrategySessionFailureDoesNotPersistSession(t *testing.T) {
	repo := newPreflightSessionRepo(domain.Portfolio{
		PortfolioID: 11,
		UserID:      serviceTestUserID,
		Environment: domain.EnvironmentDemo,
		Status:      domain.PortfolioStatusActive,
	})
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.PreflightStrategySession(context.Background(), &portfoliov1.PreflightStrategySessionRequest{
		UserId:      serviceTestUserID,
		PortfolioId: 11,
		SessionId:   "preflight-failed-service-1",
		StrategyId:  29,
		RequiredRoutes: []*portfoliov1.RequiredRoute{{
			Exchange:             int32(domain.ExchangeBinance),
			Market:               int32(domain.MarketPerpetualFutures),
			RequiredPositionMode: "one_way",
		}},
	})
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	if resp.GetOk() {
		t.Fatal("preflight ok = true, want false")
	}

	if len(repo.sessions) != 0 {
		t.Fatalf("read-only preflight persisted Sessions = %+v", repo.sessions)
	}
}

func TestPreflightStrategySessionSymbolPreflightSucceedsWhenRulesContainSymbol(t *testing.T) {
	portfolioID := int64(11)
	repo := &stubRepo{
		portfolio: domain.Portfolio{
			PortfolioID: portfolioID,
			UserID:      serviceTestUserID,
			Environment: domain.EnvironmentDemo,
			Status:      domain.PortfolioStatusActive,
		},
		venues: []domain.Venue{{
			VenueID:        22,
			UserID:         serviceTestUserID,
			PortfolioID:    &portfolioID,
			Environment:    domain.EnvironmentDemo,
			Exchange:       domain.ExchangeBinance,
			Market:         domain.MarketPerpetualFutures,
			Status:         domain.VenueStatusActive,
			MarginMode:     domain.MarginModeCross,
			PositionMode:   domain.PositionModeOneWay,
			CredentialInfo: `{"api_secret":"secret"}`,
		}},
	}
	registry := adapter.NewRegistry()
	registry.Register(adapter.ImplementationRoute{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}, preflightFactory{symbolRulesReader: preflightSymbolRulesReader{rules: adapter.SymbolRules{
		Symbols: []adapter.SymbolRule{{Symbol: "ETHUSDT"}},
	}}})
	svc := NewPortfolioGRPCService(repo, nil, nil, nil, WithExchangeRegistry(registry))

	resp, err := svc.PreflightStrategySession(context.Background(), &portfoliov1.PreflightStrategySessionRequest{
		UserId:      serviceTestUserID,
		PortfolioId: portfolioID,
		RequiredRoutes: []*portfoliov1.RequiredRoute{{
			Exchange:             int32(domain.ExchangeBinance),
			Market:               int32(domain.MarketPerpetualFutures),
			RequiredPositionMode: "one_way",
		}},
		RequiredSymbols: []*portfoliov1.RequiredSymbol{{
			Exchange: int32(domain.ExchangeBinance),
			Market:   int32(domain.MarketPerpetualFutures),
			Symbol:   "ethusdt",
		}},
	})
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	if !resp.GetOk() {
		t.Fatalf("preflight ok = false, issues = %+v", resp.GetIssues())
	}
	for _, issue := range resp.GetIssues() {
		if issue.GetCode() == "symbol_rules_missing" {
			t.Fatalf("unexpected symbol_rules_missing issue: %+v", issue)
		}
	}
}

func TestPreflightStrategySessionReportsRequestedFuturesLeverageWithoutSetting(t *testing.T) {
	portfolioID := int64(11)
	creds, err := credential.NewManager("12345678901234567890123456789012", "test-v1")
	if err != nil {
		t.Fatalf("credential manager: %v", err)
	}
	encrypted, err := creds.Encrypt(`{"api_secret":"secret-1"}`)
	if err != nil {
		t.Fatalf("encrypt credential: %v", err)
	}
	repo := &stubRepo{
		portfolio: domain.Portfolio{
			PortfolioID: portfolioID,
			UserID:      serviceTestUserID,
			Environment: domain.EnvironmentDemo,
			Status:      domain.PortfolioStatusActive,
		},
		venues: []domain.Venue{{
			VenueID:        22,
			UserID:         serviceTestUserID,
			PortfolioID:    &portfolioID,
			Environment:    domain.EnvironmentDemo,
			Exchange:       domain.ExchangeBinance,
			Market:         domain.MarketPerpetualFutures,
			Status:         domain.VenueStatusActive,
			APIKey:         "api-key-1",
			MarginMode:     domain.MarginModeCross,
			PositionMode:   domain.PositionModeOneWay,
			CredentialInfo: encrypted,
		}},
	}
	leverage := &preflightLeverageManager{currentLeverage: 5}
	registry := adapter.NewRegistry()
	registry.Register(adapter.ImplementationRoute{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}, preflightFactory{
		credentialValidator: preflightCredentialValidator{},
		symbolRulesReader: preflightSymbolRulesReader{rules: adapter.SymbolRules{
			Symbols: []adapter.SymbolRule{{Symbol: "ETHUSDT"}},
		}},
		leverageManager: leverage,
	})
	svc := NewPortfolioGRPCService(repo, nil, nil, nil, WithCredentialManager(creds), WithExchangeRegistry(registry))

	resp, err := svc.PreflightStrategySession(context.Background(), &portfoliov1.PreflightStrategySessionRequest{
		UserId:      serviceTestUserID,
		PortfolioId: portfolioID,
		RequiredRoutes: []*portfoliov1.RequiredRoute{{
			Exchange:             int32(domain.ExchangeBinance),
			Market:               int32(domain.MarketPerpetualFutures),
			RequiredPositionMode: "one_way",
		}},
		RequiredSymbols: []*portfoliov1.RequiredSymbol{{
			Exchange:           int32(domain.ExchangeBinance),
			Market:             int32(domain.MarketPerpetualFutures),
			Symbol:             "ethusdt",
			OrderTarget:        true,
			EffectiveLeverage:  1,
			LeverageSource:     "platform_default",
			RequiredMarginMode: "cross",
		}},
	})
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	if !resp.GetOk() {
		t.Fatalf("preflight ok = false, issues = %+v", resp.GetIssues())
	}
	if len(leverage.getCalls) != 1 {
		t.Fatalf("GetFuturesLeverage calls = %d, want 1", len(leverage.getCalls))
	}
	if len(leverage.setCalls) != 0 {
		t.Fatalf("SetFuturesLeverage calls = %d, want 0", len(leverage.setCalls))
	}
	if len(resp.GetFuturesLeveragePreviews()) != 1 {
		t.Fatalf("Futures leverage previews = %+v", resp.GetFuturesLeveragePreviews())
	}
	preview := resp.GetFuturesLeveragePreviews()[0]
	if preview.GetSymbol() != "ETHUSDT" || preview.GetCurrentLeverage() != 5 || preview.GetEffectiveLeverage() != 1 || !preview.GetChangeRequired() {
		t.Fatalf("Futures leverage preview = %+v", preview)
	}
}

func TestPreflightStrategySessionReportsLeverageReadFailure(t *testing.T) {
	portfolioID := int64(11)
	creds, err := credential.NewManager("12345678901234567890123456789012", "test-v1")
	if err != nil {
		t.Fatalf("credential manager: %v", err)
	}
	encrypted, err := creds.Encrypt(`{"api_secret":"secret-1"}`)
	if err != nil {
		t.Fatalf("encrypt credential: %v", err)
	}
	repo := &stubRepo{
		portfolio: domain.Portfolio{
			PortfolioID: portfolioID,
			UserID:      serviceTestUserID,
			Environment: domain.EnvironmentDemo,
			Status:      domain.PortfolioStatusActive,
		},
		venues: []domain.Venue{{
			VenueID:        22,
			UserID:         serviceTestUserID,
			PortfolioID:    &portfolioID,
			Environment:    domain.EnvironmentDemo,
			Exchange:       domain.ExchangeBinance,
			Market:         domain.MarketPerpetualFutures,
			Status:         domain.VenueStatusActive,
			APIKey:         "api-key-1",
			MarginMode:     domain.MarginModeCross,
			PositionMode:   domain.PositionModeOneWay,
			CredentialInfo: encrypted,
		}},
	}
	leverage := &preflightLeverageManager{currentLeverage: 5, getErr: adapter.Error{
		Code: "BINANCE_HTTP", HTTPStatus: http.StatusBadRequest, BinanceCode: -4003,
		Message: "binance rejected leverage", Retryable: false,
	}}
	registry := adapter.NewRegistry()
	registry.Register(adapter.ImplementationRoute{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}, preflightFactory{
		credentialValidator: preflightCredentialValidator{},
		symbolRulesReader: preflightSymbolRulesReader{rules: adapter.SymbolRules{
			Symbols: []adapter.SymbolRule{{Symbol: "ETHUSDT"}},
		}},
		leverageManager: leverage,
	})
	svc := NewPortfolioGRPCService(repo, nil, nil, nil, WithCredentialManager(creds), WithExchangeRegistry(registry))

	resp, err := svc.PreflightStrategySession(context.Background(), &portfoliov1.PreflightStrategySessionRequest{
		UserId:      serviceTestUserID,
		PortfolioId: portfolioID,
		RequiredRoutes: []*portfoliov1.RequiredRoute{{
			Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketPerpetualFutures),
			RequiredPositionMode: "one_way",
		}},
		RequiredSymbols: []*portfoliov1.RequiredSymbol{{
			Exchange:           int32(domain.ExchangeBinance),
			Market:             int32(domain.MarketPerpetualFutures),
			Symbol:             "ethusdt",
			OrderTarget:        true,
			EffectiveLeverage:  1,
			LeverageSource:     "platform_default",
			RequiredMarginMode: "cross",
		}},
	})
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	if resp.GetOk() {
		t.Fatal("preflight ok = true, want false")
	}
	issue := findPreflightIssue(resp.GetIssues(), "LEVERAGE_QUERY_FAILED")
	if issue == nil {
		t.Fatalf("LEVERAGE_QUERY_FAILED issue not found: %+v", resp.GetIssues())
	}
	if !strings.Contains(issue.GetMessage(), "failed to read Futures leverage") {
		t.Fatalf("leverage issue message = %q", issue.GetMessage())
	}
	if issue.GetSource() != "launch_coordinator" || issue.GetRetryable() {
		t.Fatalf("leverage issue classification = source:%q retryable:%t, want launch_coordinator/false", issue.GetSource(), issue.GetRetryable())
	}
	if len(leverage.setCalls) != 0 {
		t.Fatalf("read failure made SET calls = %d", len(leverage.setCalls))
	}
}

func TestLeverageIssueForErrorPreservesTypedAdapterRetryability(t *testing.T) {
	for _, tc := range []struct {
		name          string
		err           error
		wantRetryable bool
	}{
		{name: "Binance 4xx", err: adapter.Error{Code: "BINANCE_HTTP", HTTPStatus: http.StatusBadRequest, Retryable: false}},
		{name: "network", err: adapter.Error{Code: "BINANCE_NETWORK", Retryable: true}, wantRetryable: true},
		{name: "deterministic generic", err: errors.New("invalid leverage")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			issue := leverageIssueForError(
				"LEVERAGE_SET_FAILED", domain.ExchangeBinance, domain.MarketPerpetualFutures,
				"BTCUSDT", tc.err, "set leverage: %v", tc.err,
			)
			if issue.GetSource() != "adapter" || issue.GetRetryable() != tc.wantRetryable {
				t.Fatalf("classification = source:%q retryable:%t, want adapter/%t", issue.GetSource(), issue.GetRetryable(), tc.wantRetryable)
			}
		})
	}
}

func TestPreflightStrategySessionReportsMissingSymbolRulesWithNilRegistry(t *testing.T) {
	portfolioID := int64(11)
	repo := &stubRepo{portfolio: domain.Portfolio{
		PortfolioID: portfolioID,
		UserID:      serviceTestUserID,
		Environment: domain.EnvironmentDemo,
		Status:      domain.PortfolioStatusActive,
	}}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.PreflightStrategySession(context.Background(), &portfoliov1.PreflightStrategySessionRequest{
		UserId:      serviceTestUserID,
		PortfolioId: portfolioID,
		RequiredSymbols: []*portfoliov1.RequiredSymbol{{
			Exchange: int32(domain.ExchangeBinance),
			Market:   int32(domain.MarketPerpetualFutures),
			Symbol:   "ethusdt",
		}},
	})
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	issue := findPreflightIssue(resp.GetIssues(), "symbol_rules_missing")
	if issue == nil {
		t.Fatalf("symbol_rules_missing issue not found: %+v", resp.GetIssues())
	}
	if issue.GetSymbol() != "ETHUSDT" {
		t.Fatalf("symbol issue symbol = %q, want ETHUSDT", issue.GetSymbol())
	}
	if issue.GetSource() != "adapter" || !issue.GetRetryable() {
		t.Fatalf("registry-unavailable issue source/retryable = %q/%v, want adapter/true", issue.GetSource(), issue.GetRetryable())
	}
}

func TestPreflightStrategySessionReportsMissingSymbolRulesForEmptySymbol(t *testing.T) {
	portfolioID := int64(11)
	repo := &stubRepo{portfolio: domain.Portfolio{
		PortfolioID: portfolioID,
		UserID:      serviceTestUserID,
		Environment: domain.EnvironmentDemo,
		Status:      domain.PortfolioStatusActive,
	}}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.PreflightStrategySession(context.Background(), &portfoliov1.PreflightStrategySessionRequest{
		UserId:      serviceTestUserID,
		PortfolioId: portfolioID,
		RequiredSymbols: []*portfoliov1.RequiredSymbol{{
			Exchange: int32(domain.ExchangeBinance),
			Market:   int32(domain.MarketPerpetualFutures),
			Symbol:   "  ",
		}},
	})
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	issue := findPreflightIssue(resp.GetIssues(), "symbol_rules_missing")
	if issue == nil {
		t.Fatalf("symbol_rules_missing issue not found: %+v", resp.GetIssues())
	}
	if issue.GetMessage() == "" {
		t.Fatalf("symbol_rules_missing message is empty: %+v", issue)
	}
	if issue.GetSource() != "preflight" || issue.GetRetryable() {
		t.Fatalf("invalid-request issue source/retryable = %q/%v, want preflight/false", issue.GetSource(), issue.GetRetryable())
	}
}

func TestPreflightStrategySessionReportsMissingSymbolRulesForUnsupportedRoute(t *testing.T) {
	portfolioID := int64(11)
	repo := &stubRepo{portfolio: domain.Portfolio{
		PortfolioID: portfolioID,
		UserID:      serviceTestUserID,
		Environment: domain.EnvironmentDemo,
		Status:      domain.PortfolioStatusActive,
	}}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil, WithExchangeRegistry(adapter.NewRegistry()))

	resp, err := svc.PreflightStrategySession(context.Background(), &portfoliov1.PreflightStrategySessionRequest{
		UserId:      serviceTestUserID,
		PortfolioId: portfolioID,
		RequiredSymbols: []*portfoliov1.RequiredSymbol{{
			Exchange: int32(domain.ExchangeBinance),
			Market:   int32(domain.MarketPerpetualFutures),
			Symbol:   "ETHUSDT",
		}},
	})
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	if findPreflightIssue(resp.GetIssues(), "symbol_rules_missing") == nil {
		t.Fatalf("symbol_rules_missing issue not found: %+v", resp.GetIssues())
	}
}

func TestPreflightStrategySessionReportsMissingSymbolRulesWhenReaderOmitsSymbol(t *testing.T) {
	portfolioID := int64(11)
	repo := &stubRepo{portfolio: domain.Portfolio{
		PortfolioID: portfolioID,
		UserID:      serviceTestUserID,
		Environment: domain.EnvironmentDemo,
		Status:      domain.PortfolioStatusActive,
	}}
	registry := adapter.NewRegistry()
	registry.Register(adapter.ImplementationRoute{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}, preflightFactory{symbolRulesReader: preflightSymbolRulesReader{rules: adapter.SymbolRules{
		Symbols: []adapter.SymbolRule{{Symbol: "BTCUSDT"}},
	}}})
	svc := NewPortfolioGRPCService(repo, nil, nil, nil, WithExchangeRegistry(registry))

	resp, err := svc.PreflightStrategySession(context.Background(), &portfoliov1.PreflightStrategySessionRequest{
		UserId:      serviceTestUserID,
		PortfolioId: portfolioID,
		RequiredSymbols: []*portfoliov1.RequiredSymbol{{
			Exchange: int32(domain.ExchangeBinance),
			Market:   int32(domain.MarketPerpetualFutures),
			Symbol:   "ETHUSDT",
		}},
	})
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	issue := findPreflightIssue(resp.GetIssues(), "symbol_rules_missing")
	if issue == nil {
		t.Fatalf("symbol_rules_missing issue not found: %+v", resp.GetIssues())
	}
	if issue.GetSymbol() != "ETHUSDT" {
		t.Fatalf("symbol issue symbol = %q, want ETHUSDT", issue.GetSymbol())
	}
}

func TestPreflightStrategySessionReportsMissingSymbolRules(t *testing.T) {
	portfolioID := int64(11)
	repo := &stubRepo{
		portfolio: domain.Portfolio{
			PortfolioID: portfolioID,
			UserID:      serviceTestUserID,
			Environment: domain.EnvironmentDemo,
			Status:      domain.PortfolioStatusActive,
		},
		venues: []domain.Venue{{
			VenueID:        22,
			UserID:         serviceTestUserID,
			PortfolioID:    &portfolioID,
			Environment:    domain.EnvironmentDemo,
			Exchange:       domain.ExchangeBinance,
			Market:         domain.MarketPerpetualFutures,
			Status:         domain.VenueStatusActive,
			MarginMode:     domain.MarginModeCross,
			PositionMode:   domain.PositionModeOneWay,
			CredentialInfo: `{"api_secret":"secret"}`,
		}},
	}
	registry := adapter.NewRegistry()
	registry.Register(adapter.ImplementationRoute{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}, preflightFactory{symbolRulesErr: errors.New("symbol rules unavailable")})
	svc := NewPortfolioGRPCService(repo, nil, nil, nil, WithExchangeRegistry(registry))

	resp, err := svc.PreflightStrategySession(context.Background(), &portfoliov1.PreflightStrategySessionRequest{
		UserId:      serviceTestUserID,
		PortfolioId: portfolioID,
		RequiredRoutes: []*portfoliov1.RequiredRoute{{
			Exchange:             int32(domain.ExchangeBinance),
			Market:               int32(domain.MarketPerpetualFutures),
			RequiredPositionMode: "one_way",
		}},
		RequiredSymbols: []*portfoliov1.RequiredSymbol{{
			Exchange: int32(domain.ExchangeBinance),
			Market:   int32(domain.MarketPerpetualFutures),
			Symbol:   "ethusdt",
		}},
	})
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	if resp.GetOk() {
		t.Fatal("preflight ok = true, want false")
	}
	var got *portfoliov1.PreflightIssue
	for _, issue := range resp.GetIssues() {
		if issue.GetCode() == "symbol_rules_missing" {
			got = issue
			break
		}
	}
	if got == nil {
		t.Fatalf("symbol_rules_missing issue not found: %+v", resp.GetIssues())
	}
	if got.GetSymbol() != "ETHUSDT" {
		t.Fatalf("symbol issue symbol = %q, want ETHUSDT", got.GetSymbol())
	}
	if got.GetExchange() != int32(domain.ExchangeBinance) || got.GetMarket() != int32(domain.MarketPerpetualFutures) {
		t.Fatalf("symbol issue route = (%d, %d), want (%d, %d)", got.GetExchange(), got.GetMarket(), domain.ExchangeBinance, domain.MarketPerpetualFutures)
	}
}

func findPreflightIssue(issues []*portfoliov1.PreflightIssue, code string) *portfoliov1.PreflightIssue {
	for _, issue := range issues {
		if issue.GetCode() == code {
			return issue
		}
	}
	return nil
}

func TestListAndGetPortfoliosReturnDescription(t *testing.T) {
	repo := &stubRepo{portfolio: domain.Portfolio{
		PortfolioID: 1,
		UserID:      serviceTestUserID,
		Name:        "testnet",
		Description: "Binance testnet portfolio",
		Environment: domain.EnvironmentDemo,
		CreatedAt:   time.Now().UTC(),
	}}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	listResp, err := svc.ListPortfolios(context.Background(), &portfoliov1.ListPortfoliosRequest{UserId: serviceTestUserID})
	if err != nil {
		t.Fatalf("ListPortfolios: %v", err)
	}
	if len(listResp.GetPortfolios()) != 1 {
		t.Fatalf("portfolios len = %d", len(listResp.GetPortfolios()))
	}
	if got := listResp.GetPortfolios()[0].GetDescription(); got != "Binance testnet portfolio" {
		t.Fatalf("list description = %q", got)
	}

	getResp, err := svc.GetPortfolio(context.Background(), &portfoliov1.GetPortfolioRequest{PortfolioId: 1, UserId: serviceTestUserID})
	if err != nil {
		t.Fatalf("GetPortfolio: %v", err)
	}
	if got := getResp.GetPortfolio().GetDescription(); got != "Binance testnet portfolio" {
		t.Fatalf("get description = %q", got)
	}
}

func TestListReconciliationRuns_success(t *testing.T) {
	repo := &stubRepo{
		reconciliationRuns: []domain.ReconciliationRun{
			{
				Time:           time.Unix(1713441600, 0).UTC(),
				RunID:          "run-1",
				PortfolioID:    101,
				UserID:         serviceTestUserID,
				SessionID:      "sess-1",
				StrategyID:     202,
				Environment:    domain.EnvironmentDemo,
				SnapshotReason: domain.SnapshotReasonPeriodicSample,
				RunType:        domain.ReconciliationRunSampled,
				LocalSnapshot: domain.OnlinePortfolioInfo{
					PortfolioID: 101,
					Environment: domain.EnvironmentDemo,
					TotalValue:  1000,
				},
				ExchangeSnapshot: domain.OnlinePortfolioInfo{
					PortfolioID: 101,
					Environment: domain.EnvironmentDemo,
					TotalValue:  1000.5,
				},
				FieldDiffs: []domain.FieldDiff{{
					Field:     "futures.wallet_balance",
					Severity:  domain.FieldDiffSoft,
					Exchange:  1000.5,
					Local:     1000,
					DiffAbs:   0.5,
					DiffRatio: 0.0005,
					Threshold: map[string]any{"abs": 0.01, "ratio": 0.0002},
					Passed:    false,
				}},
				AdvisoryDiffs: []domain.FieldDiff{{
					Field:     "futures.positions[BTCUSDT:BOTH].mark_price",
					Severity:  domain.FieldDiffAdvisory,
					Exchange:  65000,
					Local:     64999.5,
					DiffAbs:   0.5,
					DiffRatio: 0.0000077,
					Threshold: map[string]any{"rule": "drift_only"},
					Passed:    true,
				}},
				HardPass: true,
				SoftPass: false,
			},
		},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.ListReconciliationRuns(context.Background(), &portfoliov1.ListReconciliationRunsRequest{
		SessionId: "sess-1",
		UserId:    serviceTestUserID,
		Limit:     50,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := len(resp.GetItems()); got != 1 {
		t.Fatalf("runs len: got %d, want 1", got)
	}
	run := resp.GetItems()[0]
	if run.GetRunId() != "run-1" {
		t.Errorf("run_id: got %q", run.GetRunId())
	}
	if run.GetRunType() != "sampled" {
		t.Errorf("run_type: got %q", run.GetRunType())
	}
	if run.GetSnapshotReason() != int32(domain.SnapshotReasonPeriodicSample) {
		t.Errorf("snapshot_reason: got %d", run.GetSnapshotReason())
	}
	if run.GetSoftPass() {
		t.Error("soft_pass: got true, want false")
	}
	if got := len(run.GetFieldDiffs()); got != 1 {
		t.Fatalf("field_diffs len: got %d, want 1", got)
	}
	if got := run.GetFieldDiffs()[0].GetThresholdJson(); got == "" {
		t.Error("threshold_json: expected non-empty JSON")
	}
	if got := len(run.GetAdvisoryDiffs()); got != 1 {
		t.Fatalf("advisory_diffs len: got %d, want 1", got)
	}
	if run.GetLocalSnapshotJson() == "" || run.GetExchangeSnapshotJson() == "" {
		t.Error("expected snapshot json payloads")
	}
}

func TestListReconciliationRuns_invalidRequest(t *testing.T) {
	svc := NewPortfolioGRPCService(&stubRepo{}, nil, nil, nil)

	_, err := svc.ListReconciliationRuns(context.Background(), &portfoliov1.ListReconciliationRunsRequest{
		SessionId: "",
		UserId:    serviceTestUserID,
	})
	if err == nil {
		t.Fatal("expected error for empty session_id")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.InvalidArgument {
		t.Errorf("code: got %v, want InvalidArgument", st.Code())
	}
}

// ── paginate-session-detail-lists pagination coverage ─────────────────────

func makeReconciliationRuns(n int) []domain.ReconciliationRun {
	out := make([]domain.ReconciliationRun, n)
	for i := range out {
		out[i] = domain.ReconciliationRun{
			Time:           time.Unix(int64(1_700_000_000+i*60), 0).UTC(),
			RunID:          fmt.Sprintf("run-%d", i),
			PortfolioID:    101,
			UserID:         serviceTestUserID,
			SessionID:      "sess-pagination",
			StrategyID:     202,
			Environment:    domain.EnvironmentDemo,
			SnapshotReason: domain.SnapshotReasonPeriodicSample,
			RunType:        domain.ReconciliationRunSampled,
			HardPass:       true,
			SoftPass:       true,
		}
	}
	return out
}

func makeSnapshots(n int) []domain.SnapshotRow {
	out := make([]domain.SnapshotRow, n)
	for i := range out {
		out[i] = domain.SnapshotRow{
			Time:           time.Unix(int64(1_700_000_000+i*60), 0).UTC(),
			PortfolioID:    101,
			SnapshotReason: domain.SnapshotReasonPeriodicSample,
			TotalValue:     10000 + float64(i),
			WalletBalance:  10000,
			SessionID:      "sess-pagination",
			StrategyID:     202,
			FuturesJSON:    "{}",
			SpotJSON:       "{}",
		}
	}
	return out
}

func TestListReconciliationRuns_defaultPagingReturns20Newest(t *testing.T) {
	repo := &stubRepo{reconciliationRuns: makeReconciliationRuns(55)}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.ListReconciliationRuns(context.Background(), &portfoliov1.ListReconciliationRunsRequest{
		SessionId: "sess-pagination",
		UserId:    serviceTestUserID,
		// No limit / offset → default 20 / 0.
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if repo.lastReconciliationLimit != 20 {
		t.Errorf("repo limit = %d, want 20 (default)", repo.lastReconciliationLimit)
	}
	if repo.lastReconciliationOffset != 0 {
		t.Errorf("repo offset = %d, want 0 (default)", repo.lastReconciliationOffset)
	}
	if got := len(resp.GetItems()); got != 20 {
		t.Errorf("items len = %d, want 20", got)
	}
	if resp.GetNextOffset() != 20 {
		t.Errorf("next_offset = %d, want 20", resp.GetNextOffset())
	}
	if !resp.GetHasMore() {
		t.Errorf("has_more = false, want true (55 total vs 20 returned)")
	}
	if resp.GetTotal() != 55 {
		t.Errorf("total = %d, want 55 (session-wide count regardless of page)", resp.GetTotal())
	}
}

func TestListReconciliationRuns_lastPageReportsHasMoreFalse(t *testing.T) {
	repo := &stubRepo{reconciliationRuns: makeReconciliationRuns(35)}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	// Offset 20 + limit 20 → second page returns 15 items and no more.
	resp, err := svc.ListReconciliationRuns(context.Background(), &portfoliov1.ListReconciliationRunsRequest{
		SessionId: "sess-pagination",
		UserId:    serviceTestUserID,
		Limit:     20,
		Offset:    20,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := len(resp.GetItems()); got != 15 {
		t.Errorf("items len = %d, want 15 (remainder of 35 after offset 20)", got)
	}
	if resp.GetNextOffset() != 35 {
		t.Errorf("next_offset = %d, want 35", resp.GetNextOffset())
	}
	if resp.GetHasMore() {
		t.Errorf("has_more = true, want false")
	}
	if resp.GetTotal() != 35 {
		t.Errorf("total = %d, want 35 (session-wide count is stable across pages)", resp.GetTotal())
	}
}

func TestListReconciliationRuns_oversizedLimitClamped(t *testing.T) {
	repo := &stubRepo{reconciliationRuns: makeReconciliationRuns(300)}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.ListReconciliationRuns(context.Background(), &portfoliov1.ListReconciliationRunsRequest{
		SessionId: "sess-pagination",
		UserId:    serviceTestUserID,
		Limit:     99999,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if repo.lastReconciliationLimit != 200 {
		t.Errorf("repo limit = %d, want 200 (clamp)", repo.lastReconciliationLimit)
	}
	if got := len(resp.GetItems()); got != 200 {
		t.Errorf("items len = %d, want 200 (clamp)", got)
	}
}

func TestListSessionSnapshots_defaultPagingReturns20(t *testing.T) {
	repo := &stubRepo{sessionSnapshots: makeSnapshots(42)}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.ListSessionSnapshots(context.Background(), &portfoliov1.ListSessionSnapshotsRequest{
		SessionId: "sess-pagination",
		UserId:    serviceTestUserID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if repo.lastSnapshotsLimit != 20 || repo.lastSnapshotsOffset != 0 {
		t.Errorf("repo paging = (limit=%d, offset=%d), want (20, 0)",
			repo.lastSnapshotsLimit, repo.lastSnapshotsOffset)
	}
	if got := len(resp.GetItems()); got != 20 {
		t.Errorf("items len = %d, want 20", got)
	}
	if resp.GetNextOffset() != 20 {
		t.Errorf("next_offset = %d, want 20", resp.GetNextOffset())
	}
	if !resp.GetHasMore() {
		t.Errorf("has_more = false, want true (42 total > 20 returned)")
	}
	if resp.GetTotal() != 42 {
		t.Errorf("total = %d, want 42", resp.GetTotal())
	}
}

func TestListSessionSnapshots_secondPageNextOffsetAdvances(t *testing.T) {
	repo := &stubRepo{sessionSnapshots: makeSnapshots(42)}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.ListSessionSnapshots(context.Background(), &portfoliov1.ListSessionSnapshotsRequest{
		SessionId: "sess-pagination",
		UserId:    serviceTestUserID,
		Limit:     20,
		Offset:    20,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := len(resp.GetItems()); got != 20 {
		t.Errorf("items len = %d, want 20", got)
	}
	if resp.GetNextOffset() != 40 {
		t.Errorf("next_offset = %d, want 40", resp.GetNextOffset())
	}
	if !resp.GetHasMore() {
		t.Errorf("has_more = false, want true (42 total > 40 returned so far)")
	}
	if resp.GetTotal() != 42 {
		t.Errorf("total = %d, want 42 (session-wide count is stable across pages)", resp.GetTotal())
	}
}

// ── GetSessionReconciliationSummary ───────────────────────────────────────

func TestGetSessionReconciliationSummary_mixedPassFail(t *testing.T) {
	// 5 runs total: 2 hard fails, 3 soft fails.
	runs := makeReconciliationRuns(5)
	runs[0].HardPass = false
	runs[1].HardPass = false
	runs[1].SoftPass = false
	runs[2].SoftPass = false
	runs[3].SoftPass = false

	repo := &stubRepo{reconciliationRuns: runs}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.GetSessionReconciliationSummary(context.Background(), &portfoliov1.GetSessionReconciliationSummaryRequest{
		SessionId: "sess-pagination",
		UserId:    serviceTestUserID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetTotalRuns() != 5 {
		t.Errorf("total_runs = %d, want 5", resp.GetTotalRuns())
	}
	if resp.GetHardFailRuns() != 2 {
		t.Errorf("hard_fail_runs = %d, want 2", resp.GetHardFailRuns())
	}
	if resp.GetSoftFailRuns() != 3 {
		t.Errorf("soft_fail_runs = %d, want 3", resp.GetSoftFailRuns())
	}
}

func TestGetSessionReconciliationSummary_emptySessionAllZeros(t *testing.T) {
	repo := &stubRepo{}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.GetSessionReconciliationSummary(context.Background(), &portfoliov1.GetSessionReconciliationSummaryRequest{
		SessionId: "sess-empty",
		UserId:    serviceTestUserID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetTotalRuns() != 0 || resp.GetHardFailRuns() != 0 || resp.GetSoftFailRuns() != 0 {
		t.Errorf("expected all zeros for empty session, got total=%d hard=%d soft=%d",
			resp.GetTotalRuns(), resp.GetHardFailRuns(), resp.GetSoftFailRuns())
	}
}

func TestGetSessionReconciliationSummary_missingUserID(t *testing.T) {
	svc := NewPortfolioGRPCService(&stubRepo{}, nil, nil, nil)

	_, err := svc.GetSessionReconciliationSummary(context.Background(), &portfoliov1.GetSessionReconciliationSummaryRequest{
		SessionId: "sess-1",
		// UserId omitted → should be rejected like every other user-scoped RPC.
	})
	if err == nil {
		t.Fatal("expected error for missing user_id")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.Unauthenticated && st.Code() != codes.InvalidArgument {
		t.Errorf("code = %v, want Unauthenticated or InvalidArgument", st.Code())
	}
}

func TestGetSessionReconciliationSummary_emptySessionID(t *testing.T) {
	svc := NewPortfolioGRPCService(&stubRepo{}, nil, nil, nil)

	_, err := svc.GetSessionReconciliationSummary(context.Background(), &portfoliov1.GetSessionReconciliationSummaryRequest{
		SessionId: "",
		UserId:    serviceTestUserID,
	})
	if err == nil {
		t.Fatal("expected error for empty session_id")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.InvalidArgument {
		t.Errorf("code = %v, want InvalidArgument", st.Code())
	}
}

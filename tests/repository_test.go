package tests

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/repository"
)

// mockRepo is an in-memory Repository implementing the new interface.
type mockRepo struct {
	nextID               int64
	nextUserID           int64
	nextStrategyID       int64
	portfolios           map[int64]domain.Portfolio
	venues               map[int64]domain.Venue
	states               map[int64]domain.OnlinePortfolioInfo
	venueStates          map[int64]domain.OnlinePortfolioInfo
	snapshots            []domain.SnapshotReason // log of reasons written
	strategies           map[int64]domain.Strategy
	portfolioStrategies  map[int64]map[int64]domain.PortfolioStrategy
	sessions             map[string]domain.StrategySession
	users                map[string]domain.User
	reconMu              sync.Mutex                 // guards reconRuns (written from async compare goroutine)
	reconRuns            []domain.ReconciliationRun // Phase C audit log
	notificationSettings map[int64]domain.NotificationSettings
	notificationChannels map[int64]domain.NotificationChannel
	notificationPlans    map[string]domain.NotificationPlan
}

// reconRunsLen returns a race-safe count of persisted reconciliation runs.
func (m *mockRepo) reconRunsLen() int {
	m.reconMu.Lock()
	defer m.reconMu.Unlock()
	return len(m.reconRuns)
}

// reconRunsSnapshot returns a copy of the reconciliation runs for assertion.
func (m *mockRepo) reconRunsSnapshot() []domain.ReconciliationRun {
	m.reconMu.Lock()
	defer m.reconMu.Unlock()
	out := make([]domain.ReconciliationRun, len(m.reconRuns))
	copy(out, m.reconRuns)
	return out
}

func newMockRepo() *mockRepo {
	return &mockRepo{
		nextID:               1,
		nextUserID:           1,
		nextStrategyID:       1,
		portfolios:           make(map[int64]domain.Portfolio),
		venues:               make(map[int64]domain.Venue),
		states:               make(map[int64]domain.OnlinePortfolioInfo),
		venueStates:          make(map[int64]domain.OnlinePortfolioInfo),
		strategies:           make(map[int64]domain.Strategy),
		portfolioStrategies:  make(map[int64]map[int64]domain.PortfolioStrategy),
		sessions:             make(map[string]domain.StrategySession),
		users:                make(map[string]domain.User),
		notificationSettings: make(map[int64]domain.NotificationSettings),
		notificationChannels: make(map[int64]domain.NotificationChannel),
		notificationPlans: map[string]domain.NotificationPlan{
			"free": {PlanCode: "free"},
			"pro":  {PlanCode: "pro", NotificationEnabled: true, AllowSystem: true, AllowStrategy: true, AllowCustom: true, CustomRateLimitPerMinute: 30, CustomRateLimitBurst: 10},
		},
	}
}

func (m *mockRepo) CreateUser(_ context.Context, user domain.User) (domain.User, error) {
	if _, ok := m.users[user.Username]; ok {
		return domain.User{}, errors.New("duplicate key")
	}
	user.ID = m.nextUserID
	m.nextUserID++
	m.users[user.Username] = user
	return user, nil
}

func (m *mockRepo) GetUserByUsername(_ context.Context, username string) (domain.User, error) {
	user, ok := m.users[username]
	if !ok {
		return domain.User{}, errNotFound
	}
	return user, nil
}

func (m *mockRepo) GetUser(_ context.Context, userID int64) (domain.User, error) {
	for _, u := range m.users {
		if u.ID == userID {
			return u, nil
		}
	}
	return domain.User{}, errNotFound
}

func (m *mockRepo) CreatePortfolio(_ context.Context, a domain.Portfolio) (int64, error) {
	id := m.nextID
	m.nextID++
	a.PortfolioID = id
	m.portfolios[id] = a
	return id, nil
}

func (m *mockRepo) GetPortfolio(_ context.Context, id, userID int64) (domain.Portfolio, error) {
	a, ok := m.portfolios[id]
	if !ok {
		return domain.Portfolio{}, errNotFound
	}
	if userID > 0 && a.UserID != userID {
		return domain.Portfolio{}, errNotFound
	}
	return a, nil
}

func (m *mockRepo) ListPortfolios(_ context.Context, userID int64) ([]domain.Portfolio, error) {
	out := make([]domain.Portfolio, 0, len(m.portfolios))
	for _, a := range m.portfolios {
		if userID > 0 && a.UserID != userID {
			continue
		}
		out = append(out, a)
	}
	return out, nil
}

func (m *mockRepo) ListPortfoliosPage(ctx context.Context, userID int64, limit, offset int) ([]domain.Portfolio, repository.PageMeta, error) {
	out, err := m.ListPortfolios(ctx, userID)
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

func (m *mockRepo) CreateVenue(_ context.Context, venue domain.Venue) (domain.Venue, error) {
	venue.VenueID = m.nextID
	m.nextID++
	if venue.Status == 0 {
		venue.Status = domain.VenueStatusActive
	}
	if venue.CredentialKeyVersion == "" {
		venue.CredentialKeyVersion = "v1"
	}
	m.venues[venue.VenueID] = venue
	return venue, nil
}

func (m *mockRepo) GetVenue(_ context.Context, venueID, userID int64) (domain.Venue, error) {
	venue, ok := m.venues[venueID]
	if !ok {
		return domain.Venue{}, errNotFound
	}
	if userID > 0 && venue.UserID != userID {
		return domain.Venue{}, errNotFound
	}
	return venue, nil
}

func (m *mockRepo) ListVenues(_ context.Context, userID, portfolioID int64, includeUnbound bool, includeInactive bool, limit, offset int) ([]domain.Venue, repository.PageMeta, error) {
	out := make([]domain.Venue, 0, len(m.venues))
	for _, venue := range m.venues {
		if userID > 0 && venue.UserID != userID {
			continue
		}
		if portfolioID > 0 {
			bound := venue.PortfolioID != nil && *venue.PortfolioID == portfolioID
			if !bound && !(includeUnbound && venue.PortfolioID == nil) {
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

func (m *mockRepo) BindVenue(_ context.Context, userID, portfolioID, venueID int64, _ string) (domain.Venue, error) {
	portfolio, ok := m.portfolios[portfolioID]
	if !ok || portfolio.UserID != userID {
		return domain.Venue{}, errNotFound
	}
	for _, session := range m.sessions {
		if session.UserID == userID && session.PortfolioID == portfolioID && (session.Status == "running" || session.Status == "stopping") {
			return domain.Venue{}, repository.ErrConflict
		}
	}
	venue, ok := m.venues[venueID]
	if !ok || venue.UserID != userID {
		return domain.Venue{}, errNotFound
	}
	if venue.Environment != portfolio.Environment {
		return domain.Venue{}, repository.ErrConflict
	}
	if venue.PortfolioID != nil && *venue.PortfolioID != portfolioID {
		return domain.Venue{}, repository.ErrConflict
	}
	venue.PortfolioID = &portfolioID
	m.venues[venueID] = venue
	return venue, nil
}

func (m *mockRepo) ReleaseVenue(_ context.Context, userID, venueID int64, _ string) (domain.Venue, error) {
	venue, ok := m.venues[venueID]
	if !ok || venue.UserID != userID {
		return domain.Venue{}, errNotFound
	}
	if venue.PortfolioID != nil {
		for _, session := range m.sessions {
			if session.UserID == userID && session.PortfolioID == *venue.PortfolioID && (session.Status == "running" || session.Status == "stopping") {
				return domain.Venue{}, repository.ErrConflict
			}
		}
	}
	venue.PortfolioID = nil
	m.venues[venueID] = venue
	delete(m.venueStates, venueID)
	return venue, nil
}

func (m *mockRepo) ArchiveVenue(_ context.Context, userID, venueID int64, reason string) error {
	venue, ok := m.venues[venueID]
	if !ok || venue.UserID != userID {
		return errNotFound
	}
	if venue.PortfolioID != nil {
		for _, session := range m.sessions {
			if session.UserID == userID && session.PortfolioID == *venue.PortfolioID && (session.Status == "running" || session.Status == "stopping") {
				return repository.ErrConflict
			}
		}
	}
	venue.PortfolioID = nil
	venue.Status = domain.VenueStatusArchived
	venue.ArchivedReason = reason
	m.venues[venueID] = venue
	delete(m.venueStates, venueID)
	return nil
}

func (m *mockRepo) ListActivePortfolioVenues(_ context.Context, userID, portfolioID int64) ([]domain.Venue, error) {
	out := make([]domain.Venue, 0)
	for _, venue := range m.venues {
		if venue.UserID == userID && venue.PortfolioID != nil && *venue.PortfolioID == portfolioID && venue.Status == domain.VenueStatusActive {
			out = append(out, venue)
		}
	}
	return out, nil
}

func (m *mockRepo) CountActiveSessionsForPortfolio(_ context.Context, userID, portfolioID int64) (int64, error) {
	var count int64
	for _, session := range m.sessions {
		if session.UserID == userID && session.PortfolioID == portfolioID && (session.Status == "running" || session.Status == "stopping") {
			count++
		}
	}
	return count, nil
}

func (m *mockRepo) SaveSessionVenues(_ context.Context, _ string, _ []domain.Venue) error {
	return nil
}

func (m *mockRepo) ResolveVenueRouteMeta(_ context.Context, portfolioID int64, exchange domain.Exchange, market domain.Market) (domain.VenueRouteMeta, error) {
	for _, venue := range m.venues {
		if venue.PortfolioID == nil || *venue.PortfolioID != portfolioID || venue.Exchange != exchange || venue.Market != market || venue.Status != domain.VenueStatusActive {
			continue
		}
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
	return domain.VenueRouteMeta{}, errNotFound
}

func (m *mockRepo) UpdatePortfolioState(_ context.Context, info domain.OnlinePortfolioInfo) error {
	m.states[info.PortfolioID] = info
	return nil
}

func (m *mockRepo) GetPortfolioState(_ context.Context, id int64) (domain.OnlinePortfolioInfo, error) {
	s, ok := m.states[id]
	if !ok {
		return domain.OnlinePortfolioInfo{}, errNotFound
	}
	return s, nil
}

func (m *mockRepo) UpsertVenueWalletState(_ context.Context, venue domain.Venue, info domain.OnlinePortfolioInfo) error {
	m.venueStates[venue.VenueID] = info
	return nil
}

func (m *mockRepo) GetVenueWalletState(_ context.Context, venueID, userID int64) (domain.OnlinePortfolioInfo, error) {
	venue, ok := m.venues[venueID]
	if !ok || (userID > 0 && venue.UserID != userID) {
		return domain.OnlinePortfolioInfo{}, errNotFound
	}
	info, ok := m.venueStates[venueID]
	if !ok {
		return domain.OnlinePortfolioInfo{}, errNotFound
	}
	return info, nil
}

func (m *mockRepo) SaveSnapshot(_ context.Context, portfolioID int64, reason domain.SnapshotReason, _ int64, _ string, _ time.Time) error {
	if _, ok := m.states[portfolioID]; !ok {
		return errNotFound
	}
	m.snapshots = append(m.snapshots, reason)
	return nil
}

func (m *mockRepo) CreateStrategy(_ context.Context, s domain.Strategy) (int64, error) {
	id := m.nextStrategyID
	m.nextStrategyID++
	s.StrategyID = id
	m.strategies[id] = s
	return id, nil
}

func (m *mockRepo) GetStrategy(_ context.Context, strategyID, userID int64) (domain.Strategy, error) {
	s, ok := m.strategies[strategyID]
	if !ok {
		return domain.Strategy{}, errNotFound
	}
	if userID > 0 && s.UserID != userID {
		return domain.Strategy{}, errNotFound
	}
	return s, nil
}

func (m *mockRepo) ListStrategies(_ context.Context, userID int64, namePrefix string, activeOnly bool) ([]domain.Strategy, error) {
	out := make([]domain.Strategy, 0, len(m.strategies))
	for _, s := range m.strategies {
		if userID > 0 && s.UserID != userID {
			continue
		}
		if namePrefix != "" && !strings.HasPrefix(s.Name, namePrefix) {
			continue
		}
		if activeOnly && s.Archived {
			continue
		}
		out = append(out, s)
	}
	return out, nil
}

func (m *mockRepo) ListStrategiesPage(ctx context.Context, userID int64, namePrefix string, activeOnly bool, limit, offset int) ([]domain.Strategy, repository.PageMeta, error) {
	out, err := m.ListStrategies(ctx, userID, namePrefix, activeOnly)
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

func (m *mockRepo) ArchiveStrategy(_ context.Context, strategyID int64) error {
	s, ok := m.strategies[strategyID]
	if !ok {
		return errNotFound
	}
	s.Archived = true
	m.strategies[strategyID] = s
	return nil
}

func (m *mockRepo) BeginStrategyLaunch(_ context.Context, _ domain.StrategyLaunchOperation, _ []domain.TargetAdmission) error {
	return errors.New("not implemented")
}

func (m *mockRepo) RecordLeverageAttempt(_ context.Context, _ domain.LeverageApplyAttempt) error {
	return errors.New("not implemented")
}

func (m *mockRepo) CommitStrategyLaunch(_ context.Context, _ string, _ domain.StrategySession, _ []domain.SessionTargetLeverageFact) error {
	return errors.New("not implemented")
}

func (m *mockRepo) FailStrategyLaunch(_ context.Context, _ string, _ domain.StrategyLaunchOperation, _ bool) error {
	return errors.New("not implemented")
}

func (m *mockRepo) FailStrategyLaunchWithNotification(_ context.Context, _ string, _ domain.StrategyLaunchOperation, _ domain.StrategyLeverageNotification) error {
	return errors.New("not implemented")
}

func (m *mockRepo) ListSessionTargetLeverageFacts(_ context.Context, _ string) ([]domain.SessionTargetLeverageFact, error) {
	return nil, errors.New("not implemented")
}

func (m *mockRepo) ReleaseSessionTargetAdmissions(_ context.Context, _ string) error {
	return errors.New("not implemented")
}

func (m *mockRepo) SaveSession(_ context.Context, s domain.StrategySession) error {
	portfolio, ok := m.portfolios[s.PortfolioID]
	if !ok {
		return errNotFound
	}
	for _, existing := range m.sessions {
		if existing.PortfolioID == s.PortfolioID && (existing.Status == "running" || existing.Status == "stopping") {
			return repository.ErrConflict
		}
	}
	s.UserID = portfolio.UserID
	m.sessions[s.SessionID] = s
	return nil
}

func (m *mockRepo) UpdateSession(_ context.Context, sessionID string, status string, barsProcessed int, errMsg string, runtimeID string) error {
	s, ok := m.sessions[sessionID]
	if !ok {
		return errNotFound
	}
	if runtimeID != "" && s.RuntimeID != runtimeID {
		return errNotFound
	}
	s.Status = status
	s.BarsProcessed = barsProcessed
	s.Error = errMsg
	m.sessions[sessionID] = s
	return nil
}

func (m *mockRepo) UpdateSessionWithIndicatorFinalization(
	ctx context.Context,
	sessionID string,
	status string,
	barsProcessed int,
	errMsg string,
	runtimeID string,
	indicatorFinalizationPending *bool,
	expectedStatus string,
) error {
	if expectedStatus != "" {
		s, ok := m.sessions[sessionID]
		if !ok || !strings.EqualFold(strings.TrimSpace(s.Status), strings.TrimSpace(expectedStatus)) {
			return errNotFound
		}
	}
	if err := m.UpdateSession(
		ctx,
		sessionID,
		status,
		barsProcessed,
		errMsg,
		runtimeID,
	); err != nil {
		return err
	}
	if indicatorFinalizationPending != nil {
		session := m.sessions[sessionID]
		session.IndicatorFinalizationPending = *indicatorFinalizationPending
		m.sessions[sessionID] = session
	}
	return nil
}

func (m *mockRepo) GetSession(_ context.Context, sessionID string, userID int64) (domain.StrategySession, error) {
	s, ok := m.sessions[sessionID]
	if !ok {
		return domain.StrategySession{}, errNotFound
	}
	if userID > 0 && s.UserID != userID {
		return domain.StrategySession{}, errNotFound
	}
	return s, nil
}

func (m *mockRepo) ListSessions(_ context.Context, portfolioID, userID int64, limit, offset int) ([]domain.StrategySession, error) {
	_ = offset
	out := make([]domain.StrategySession, 0, len(m.sessions))
	for _, s := range m.sessions {
		if portfolioID != 0 && s.PortfolioID != portfolioID {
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

func (m *mockRepo) ListSessionsPage(ctx context.Context, filter repository.SessionListFilter) ([]domain.StrategySession, repository.PageMeta, error) {
	out, err := m.ListSessions(ctx, filter.PortfolioID, filter.UserID, 0, 0)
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

func (m *mockRepo) ListRunningSessions(_ context.Context, runtimeID string) ([]domain.StrategySession, error) {
	out := make([]domain.StrategySession, 0, len(m.sessions))
	for _, s := range m.sessions {
		if runtimeID != "" && s.RuntimeID != runtimeID {
			continue
		}
		if s.Status == "running" || s.Status == "stopping" {
			out = append(out, s)
		}
	}
	return out, nil
}

func (m *mockRepo) MarkRuntimeSessionsRecoverable(_ context.Context, runtimeID string, errMsg string) (int64, error) {
	var count int64
	for id, s := range m.sessions {
		if s.RuntimeID != runtimeID {
			continue
		}
		if s.Status != "running" && s.Status != "stopping" {
			continue
		}
		s.Status = "recoverable"
		s.Error = errMsg
		m.sessions[id] = s
		count++
	}
	return count, nil
}

func (m *mockRepo) SaveStrategyIndicators(_ context.Context, _ string, defs []domain.StrategyIndicatorDefinition, chunks []domain.StrategyIndicatorChunk) (int, int, error) {
	return len(defs), len(chunks), nil
}

func (m *mockRepo) ListStrategyIndicatorDefinitions(_ context.Context, _, _ string) ([]domain.StrategyIndicatorDefinition, error) {
	return []domain.StrategyIndicatorDefinition{}, nil
}

func (m *mockRepo) ListStrategyIndicatorChunks(_ context.Context, _ repository.StrategyIndicatorChunkFilter) ([]domain.StrategyIndicatorChunk, error) {
	return []domain.StrategyIndicatorChunk{}, nil
}

func (m *mockRepo) SaveStrategyIndicatorsV2(_ context.Context, _ string, defs []domain.StrategyIndicatorDefinitionV2, chunks []domain.StrategyIndicatorChunkV2) (int, int, error) {
	return len(defs), len(chunks), nil
}

func (m *mockRepo) FinalizeStrategyIndicatorChunksV2(_ context.Context, _ string, chunks []domain.StrategyIndicatorChunkFinalizationV2) (int, error) {
	return len(chunks), nil
}

func (m *mockRepo) ListStrategyIndicatorDefinitionsV2(_ context.Context, _, _ string) ([]domain.StrategyIndicatorDefinitionV2, error) {
	return nil, nil
}

func (m *mockRepo) ListStrategyIndicatorChunksV2(_ context.Context, _ repository.StrategyIndicatorChunkFilter) ([]domain.StrategyIndicatorChunkV2, error) {
	return nil, nil
}

func (m *mockRepo) ListSessionSnapshots(_ context.Context, _ string, _ int64, _, _ int) ([]domain.SnapshotRow, int64, bool, error) {
	return []domain.SnapshotRow{}, 0, false, nil
}

func (m *mockRepo) ListReconciliationRuns(_ context.Context, _ string, _ int64, _, _ int) ([]domain.ReconciliationRun, int64, bool, error) {
	return []domain.ReconciliationRun{}, 0, false, nil
}

func (m *mockRepo) GetSessionReconciliationSummary(_ context.Context, _ string, _ int64) (int64, int64, int64, error) {
	return 0, 0, 0, nil
}

func (m *mockRepo) MountStrategy(_ context.Context, portfolioID, strategyID int64) error {
	s, ok := m.strategies[strategyID]
	if !ok {
		return errNotFound
	}
	if _, ok := m.portfolios[portfolioID]; !ok {
		return errNotFound
	}
	if m.portfolios[portfolioID].UserID != s.UserID {
		return errNotFound
	}
	mm := m.portfolioStrategies[portfolioID]
	if mm == nil {
		mm = make(map[int64]domain.PortfolioStrategy)
		m.portfolioStrategies[portfolioID] = mm
	}
	mm[strategyID] = domain.PortfolioStrategy{
		PortfolioID: portfolioID,
		StrategyID:  strategyID,
		Active:      false,
		MountedAt:   time.Now(),
		Strategy:    s,
	}
	return nil
}

func (m *mockRepo) UnmountStrategy(_ context.Context, portfolioID, strategyID int64) error {
	mm, ok := m.portfolioStrategies[portfolioID]
	if !ok {
		return errNotFound
	}
	if _, ok := mm[strategyID]; !ok {
		return errNotFound
	}
	delete(mm, strategyID)
	return nil
}

func (m *mockRepo) ActivateStrategy(_ context.Context, portfolioID, strategyID int64) error {
	mm, ok := m.portfolioStrategies[portfolioID]
	if !ok {
		return errNotFound
	}
	target, ok := mm[strategyID]
	if !ok {
		return errNotFound
	}
	for id, as := range mm {
		as.Active = (id == strategyID)
		mm[id] = as
	}
	target.Active = true
	mm[strategyID] = target
	return nil
}

func (m *mockRepo) DeactivateStrategy(_ context.Context, portfolioID, strategyID int64) error {
	mm, ok := m.portfolioStrategies[portfolioID]
	if !ok {
		return errNotFound
	}
	as, ok := mm[strategyID]
	if !ok {
		return errNotFound
	}
	as.Active = false
	mm[strategyID] = as
	return nil
}

func (m *mockRepo) ListPortfolioStrategies(_ context.Context, portfolioID int64) ([]domain.PortfolioStrategy, error) {
	mm := m.portfolioStrategies[portfolioID]
	out := make([]domain.PortfolioStrategy, 0, len(mm))
	for _, as := range mm {
		out = append(out, as)
	}
	return out, nil
}

func (m *mockRepo) GetActiveStrategy(_ context.Context, portfolioID int64) (domain.Strategy, error) {
	for _, as := range m.portfolioStrategies[portfolioID] {
		if as.Active {
			return as.Strategy, nil
		}
	}
	return domain.Strategy{}, errNotFound
}

var errNotFound = repository.ErrNotFound

// --- Tests ---

func TestMockRepoCreateAndGet(t *testing.T) {
	repo := newMockRepo()
	ctx := context.Background()

	id, err := repo.CreatePortfolio(ctx, domain.Portfolio{Name: "test", UserID: 1, Environment: domain.EnvironmentBacktest, CreatedAt: time.Now()})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if id == 0 {
		t.Fatal("expected non-zero ID")
	}

	got, err := repo.GetPortfolio(ctx, id, 0)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Name != "test" {
		t.Fatalf("unexpected name: %s", got.Name)
	}
}

func TestMockRepoUpdateAndGetState(t *testing.T) {
	repo := newMockRepo()
	ctx := context.Background()

	id, err := repo.CreatePortfolio(ctx, domain.Portfolio{Name: "bt", UserID: 1, Environment: domain.EnvironmentBacktest, CreatedAt: time.Now()})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	info := domain.OnlinePortfolioInfo{
		PortfolioID:   id,
		Environment:   domain.EnvironmentBacktest,
		WalletBalance: 10000,
		UpdatedAt:     time.Now(),
	}
	if err := repo.UpdatePortfolioState(ctx, info); err != nil {
		t.Fatalf("update: %v", err)
	}

	got, err := repo.GetPortfolioState(ctx, id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.WalletBalance != 10000 {
		t.Fatalf("unexpected balance: %f", got.WalletBalance)
	}
}

func TestMockRepoSaveSnapshot(t *testing.T) {
	repo := newMockRepo()
	ctx := context.Background()

	id, _ := repo.CreatePortfolio(ctx, domain.Portfolio{Name: "bt", UserID: 1, Environment: domain.EnvironmentBacktest, CreatedAt: time.Now()})
	_ = repo.UpdatePortfolioState(ctx, domain.OnlinePortfolioInfo{PortfolioID: id, WalletBalance: 5000, UpdatedAt: time.Now()})

	if err := repo.SaveSnapshot(ctx, id, domain.SnapshotReasonOrderFill, 0, "", time.Time{}); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if len(repo.snapshots) != 1 || repo.snapshots[0] != domain.SnapshotReasonOrderFill {
		t.Fatalf("unexpected snapshot reasons: %v", repo.snapshots)
	}
}

func TestMockRepoSaveSnapshot_notFound(t *testing.T) {
	repo := newMockRepo()
	ctx := context.Background()
	err := repo.SaveSnapshot(ctx, 999, domain.SnapshotReasonOrderFill, 0, "", time.Time{})
	if err == nil {
		t.Fatal("expected error for non-existent portfolio")
	}
}

func (m *mockRepo) SaveReconciliationRun(_ context.Context, run domain.ReconciliationRun) error {
	m.reconMu.Lock()
	defer m.reconMu.Unlock()
	m.reconRuns = append(m.reconRuns, run)
	return nil
}

func (m *mockRepo) GetNotificationSettings(_ context.Context, userID int64) (domain.NotificationSettings, error) {
	if s, ok := m.notificationSettings[userID]; ok {
		return s, nil
	}
	return domain.NotificationSettings{UserID: userID, Enabled: true, SystemEnabled: true, StrategyEnabled: true, CustomEnabled: true}, nil
}

func (m *mockRepo) UpsertNotificationSettings(_ context.Context, settings domain.NotificationSettings) (domain.NotificationSettings, error) {
	m.notificationSettings[settings.UserID] = settings
	return settings, nil
}

func (m *mockRepo) GetNotificationChannel(_ context.Context, userID int64, channel string) (domain.NotificationChannel, error) {
	if ch, ok := m.notificationChannels[userID]; ok && ch.Channel == channel {
		return ch, nil
	}
	return domain.NotificationChannel{UserID: userID, Channel: channel, Status: domain.NotificationChannelStatusUnbound}, nil
}

func (m *mockRepo) FindNotificationChannelByBindCodeHash(_ context.Context, codeHash string, _ time.Time) (domain.NotificationChannel, error) {
	for _, ch := range m.notificationChannels {
		if ch.BindCodeHash == codeHash && ch.Status == domain.NotificationChannelStatusPending {
			return ch, nil
		}
	}
	return domain.NotificationChannel{}, repository.ErrNotFound
}

func (m *mockRepo) UpsertNotificationBindCode(_ context.Context, userID int64, channel string, codeHash string, expiresAt time.Time) (domain.NotificationChannel, error) {
	ch := domain.NotificationChannel{UserID: userID, Channel: channel, Status: domain.NotificationChannelStatusPending, BindCodeHash: codeHash, BindCodeExpiresAt: &expiresAt}
	m.notificationChannels[userID] = ch
	return ch, nil
}

func (m *mockRepo) BindNotificationChannel(_ context.Context, userID int64, channel string, targetID string, targetType string, targetLabel string, now time.Time) (domain.NotificationChannel, error) {
	ch := domain.NotificationChannel{UserID: userID, Channel: channel, Status: domain.NotificationChannelStatusBound, TargetID: targetID, TargetType: targetType, TargetLabel: targetLabel, BoundAt: &now}
	m.notificationChannels[userID] = ch
	return ch, nil
}

func (m *mockRepo) RevokeNotificationChannel(_ context.Context, userID int64, channel string, now time.Time) error {
	m.notificationChannels[userID] = domain.NotificationChannel{UserID: userID, Channel: channel, Status: domain.NotificationChannelStatusRevoked, RevokedAt: &now}
	return nil
}

func (m *mockRepo) UpdateNotificationDeliveryStatus(_ context.Context, userID int64, channel string, status string, errText string, at time.Time) error {
	s, _ := m.GetNotificationSettings(context.Background(), userID)
	s.LastDeliveryStatus = status
	s.LastDeliveryError = errText
	s.LastDeliveryAt = &at
	m.notificationSettings[userID] = s
	ch, _ := m.GetNotificationChannel(context.Background(), userID, channel)
	ch.LastDeliveryStatus = status
	ch.LastDeliveryError = errText
	ch.LastDeliveryAt = &at
	m.notificationChannels[userID] = ch
	return nil
}

func (m *mockRepo) GetNotificationPlan(_ context.Context, planCode string) (domain.NotificationPlan, error) {
	if p, ok := m.notificationPlans[planCode]; ok {
		return p, nil
	}
	return m.notificationPlans["free"], nil
}

// Phase D2 (2026-05-06): market-data control-plane mockRepo stubs removed
// alongside the proto + repository methods. The control plane lives in
// control-panel-service now.

package tests

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/config"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/repository"
)

func venueTestRepo(t *testing.T) (*repository.TimescaleRepository, context.Context) {
	t.Helper()
	if os.Getenv("DATABASE_HOST") == "" {
		t.Skip("skip: canonical DATABASE_* fields are required for destructive venue repository migration tests")
	}
	dsn := venueTestDSN()
	repo, err := repository.NewTimescaleRepository(dsn, nil)
	if err != nil {
		t.Skipf("skip: cannot connect to TimescaleDB (%v). Set canonical DATABASE_* fields or ensure DB is up.", err)
	}
	return repo, context.Background()
}

func venueTestDSN() string {
	cfg := config.Default()
	_ = cfg.ApplyEnvOverrides()
	return cfg.Database.DSN()
}

func createVenueTestUser(t *testing.T, ctx context.Context, repo *repository.TimescaleRepository) domain.User {
	t.Helper()
	user, err := repo.CreateUser(ctx, domain.User{
		Username:     fmt.Sprintf("venue-test-%d", time.Now().UnixNano()),
		PasswordHash: "test-hash",
		CreatedAt:    time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	return user
}

func createVenueTestPortfolio(t *testing.T, ctx context.Context, repo *repository.TimescaleRepository, userID int64, env domain.Environment) int64 {
	t.Helper()
	id, err := repo.CreatePortfolio(ctx, domain.Portfolio{
		UserID:      userID,
		Name:        fmt.Sprintf("venue-portfolio-%d", time.Now().UnixNano()),
		Environment: env,
		Status:      domain.PortfolioStatusActive,
		CreatedAt:   time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create portfolio: %v", err)
	}
	return id
}

func createVenueFixture(t *testing.T, ctx context.Context, repo *repository.TimescaleRepository, userID int64, env domain.Environment) domain.Venue {
	t.Helper()
	venue, err := repo.CreateVenue(ctx, domain.Venue{
		UserID:                userID,
		Exchange:              domain.ExchangeBinance,
		Market:                domain.MarketPerpetualFutures,
		Environment:           env,
		Status:                domain.VenueStatusActive,
		DisplayName:           fmt.Sprintf("binance-testnet-%d", time.Now().UnixNano()),
		Description:           "repository venue fixture",
		APIKey:                fmt.Sprintf("encrypted-key-%d", time.Now().UnixNano()),
		CredentialInfo:        "encrypted-secret",
		CredentialKeyVersion:  "v1",
		CredentialFingerprint: fmt.Sprintf("fp-%d", time.Now().UnixNano()),
		MarginMode:            domain.MarginModeCross,
		PositionMode:          domain.PositionModeOneWay,
	})
	if err != nil {
		t.Fatalf("create venue: %v", err)
	}
	return venue
}

func TestVenueRepositoryCreateGetList(t *testing.T) {
	repo, ctx := venueTestRepo(t)
	user := createVenueTestUser(t, ctx, repo)
	portfolioID := createVenueTestPortfolio(t, ctx, repo, user.ID, domain.EnvironmentDemo)
	venue := createVenueFixture(t, ctx, repo, user.ID, domain.EnvironmentDemo)

	got, err := repo.GetVenue(ctx, venue.VenueID, user.ID)
	if err != nil {
		t.Fatalf("get venue: %v", err)
	}
	if got.VenueID != venue.VenueID || got.UserID != user.ID || got.Environment != domain.EnvironmentDemo {
		t.Fatalf("venue = %+v, want created venue for user/env", got)
	}

	bound, err := repo.BindVenue(ctx, user.ID, portfolioID, venue.VenueID, "test bind")
	if err != nil {
		t.Fatalf("bind venue: %v", err)
	}
	if bound.PortfolioID == nil || *bound.PortfolioID != portfolioID {
		t.Fatalf("bound venue portfolio_id = %v, want %d", bound.PortfolioID, portfolioID)
	}

	items, meta, err := repo.ListVenues(ctx, user.ID, portfolioID, false, false, 20, 0)
	if err != nil {
		t.Fatalf("list venues: %v", err)
	}
	if meta.Total == 0 || len(items) == 0 {
		t.Fatalf("list venues returned items=%d meta=%+v, want bound venue", len(items), meta)
	}
}

func TestVenueRepositoryBindRejectsEnvironmentMismatch(t *testing.T) {
	repo, ctx := venueTestRepo(t)
	user := createVenueTestUser(t, ctx, repo)
	portfolioID := createVenueTestPortfolio(t, ctx, repo, user.ID, domain.EnvironmentDemo)
	venue := createVenueFixture(t, ctx, repo, user.ID, domain.EnvironmentLive)

	if _, err := repo.BindVenue(ctx, user.ID, portfolioID, venue.VenueID, "wrong env"); err == nil {
		t.Fatal("BindVenue environment mismatch = nil, want error")
	}
}

func TestVenueRepositoryBindRejectsActiveSessionPortfolio(t *testing.T) {
	repo, ctx := venueTestRepo(t)
	user := createVenueTestUser(t, ctx, repo)
	portfolioID := createVenueTestPortfolio(t, ctx, repo, user.ID, domain.EnvironmentDemo)
	venue := createVenueFixture(t, ctx, repo, user.ID, domain.EnvironmentDemo)

	if err := repo.SaveSession(ctx, domain.StrategySession{
		SessionID:   fmt.Sprintf("venue-active-%d", time.Now().UnixNano()),
		PortfolioID: portfolioID,
		UserID:      user.ID,
		Environment: domain.EnvironmentDemo,
		Status:      "running",
		StartedAt:   time.Now().UTC(),
	}); err != nil {
		t.Fatalf("save active session: %v", err)
	}

	if _, err := repo.BindVenue(ctx, user.ID, portfolioID, venue.VenueID, "active session"); err != repository.ErrConflict {
		t.Fatalf("BindVenue active session err = %v, want ErrConflict", err)
	}
}

func TestVenueRepositoryReleaseClearsPortfolioID(t *testing.T) {
	repo, ctx := venueTestRepo(t)
	user := createVenueTestUser(t, ctx, repo)
	portfolioID := createVenueTestPortfolio(t, ctx, repo, user.ID, domain.EnvironmentDemo)
	venue := createVenueFixture(t, ctx, repo, user.ID, domain.EnvironmentDemo)
	if _, err := repo.BindVenue(ctx, user.ID, portfolioID, venue.VenueID, "bind before release"); err != nil {
		t.Fatalf("bind venue: %v", err)
	}

	released, err := repo.ReleaseVenue(ctx, user.ID, venue.VenueID, "release")
	if err != nil {
		t.Fatalf("release venue: %v", err)
	}
	if released.PortfolioID != nil {
		t.Fatalf("released portfolio_id = %v, want nil", *released.PortfolioID)
	}
}

func TestVenueRepositoryResolveRouteMeta(t *testing.T) {
	repo, ctx := venueTestRepo(t)
	user := createVenueTestUser(t, ctx, repo)
	portfolioID := createVenueTestPortfolio(t, ctx, repo, user.ID, domain.EnvironmentDemo)
	venue := createVenueFixture(t, ctx, repo, user.ID, domain.EnvironmentDemo)
	if _, err := repo.BindVenue(ctx, user.ID, portfolioID, venue.VenueID, "route bind"); err != nil {
		t.Fatalf("bind venue: %v", err)
	}

	meta, err := repo.ResolveVenueRouteMeta(ctx, portfolioID, domain.ExchangeBinance, domain.MarketPerpetualFutures)
	if err != nil {
		t.Fatalf("resolve route meta: %v", err)
	}
	if meta.VenueID != venue.VenueID || meta.PortfolioID != portfolioID || meta.APIKey != venue.APIKey {
		t.Fatalf("route meta = %+v, want bound venue/portfolio/API key", meta)
	}
	if meta.MarginMode != domain.MarginModeCross || meta.PositionMode != domain.PositionModeOneWay {
		t.Fatalf("route modes = %d/%d, want cross/one_way", meta.MarginMode, meta.PositionMode)
	}
}

func TestVenueRepositorySaveSessionSnapshotsActiveVenues(t *testing.T) {
	repo, ctx := venueTestRepo(t)
	user := createVenueTestUser(t, ctx, repo)
	portfolioID := createVenueTestPortfolio(t, ctx, repo, user.ID, domain.EnvironmentDemo)
	venue := createVenueFixture(t, ctx, repo, user.ID, domain.EnvironmentDemo)
	if _, err := repo.BindVenue(ctx, user.ID, portfolioID, venue.VenueID, "snapshot bind"); err != nil {
		t.Fatalf("bind venue: %v", err)
	}

	sessionID := fmt.Sprintf("venue-session-%d", time.Now().UnixNano())
	if err := repo.SaveSession(ctx, domain.StrategySession{
		SessionID:      sessionID,
		PortfolioID:    portfolioID,
		UserID:         user.ID,
		Environment:    domain.EnvironmentDemo,
		Status:         "running",
		RuntimeID:      "rt-snapshot",
		RuntimeVersion: "1.0.0",
		StartedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatalf("save session: %v", err)
	}

	db, err := sql.Open("postgres", venueTestDSN())
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close() //nolint:errcheck
	var gotVenueID int64
	var gotPortfolioID int64
	var gotExchange int16
	var gotMarket int16
	if err := db.QueryRowContext(ctx, `
		SELECT venue_id, portfolio_id, exchange, market
		FROM session_venues
		WHERE session_id = $1`, sessionID).Scan(&gotVenueID, &gotPortfolioID, &gotExchange, &gotMarket); err != nil {
		t.Fatalf("query session_venues: %v", err)
	}
	if gotVenueID != venue.VenueID || gotPortfolioID != portfolioID || domain.Exchange(gotExchange) != domain.ExchangeBinance || domain.Market(gotMarket) != domain.MarketPerpetualFutures {
		t.Fatalf("session venue = venue:%d portfolio:%d exchange:%d market:%d", gotVenueID, gotPortfolioID, gotExchange, gotMarket)
	}
}

func TestVenueRepositoryFailedSessionSaveDoesNotSnapshotVenues(t *testing.T) {
	repo, ctx := venueTestRepo(t)
	user := createVenueTestUser(t, ctx, repo)
	portfolioID := createVenueTestPortfolio(t, ctx, repo, user.ID, domain.EnvironmentDemo)
	venue := createVenueFixture(t, ctx, repo, user.ID, domain.EnvironmentDemo)
	if _, err := repo.BindVenue(ctx, user.ID, portfolioID, venue.VenueID, "snapshot rollback bind"); err != nil {
		t.Fatalf("bind venue: %v", err)
	}

	sessionID := fmt.Sprintf("venue-session-fail-%d", time.Now().UnixNano())
	err := repo.SaveSession(ctx, domain.StrategySession{
		SessionID:      sessionID,
		PortfolioID:    portfolioID,
		UserID:         user.ID,
		Environment:    domain.EnvironmentLive,
		Status:         "running",
		RuntimeID:      "rt-snapshot-fail",
		RuntimeVersion: "1.0.0",
		StartedAt:      time.Now().UTC(),
	})
	if err != repository.ErrNotFound {
		t.Fatalf("save session err = %v, want ErrNotFound", err)
	}

	db, err := sql.Open("postgres", venueTestDSN())
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close() //nolint:errcheck
	var sessionCount int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM strategy_sessions WHERE session_id = $1`, sessionID).Scan(&sessionCount); err != nil {
		t.Fatalf("query strategy_sessions: %v", err)
	}
	var venueCount int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM session_venues WHERE session_id = $1`, sessionID).Scan(&venueCount); err != nil {
		t.Fatalf("query session_venues: %v", err)
	}
	if sessionCount != 0 || venueCount != 0 {
		t.Fatalf("partial rows after failed save: sessions=%d venues=%d", sessionCount, venueCount)
	}
}

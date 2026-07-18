package portfoliometa

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/hushine-tech/core-service/internal/credential"
	portfoliodomain "github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/repository"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type PortfolioRepository interface {
	ResolveVenueRouteMeta(ctx context.Context, portfolioID int64, exchange portfoliodomain.Exchange, market portfoliodomain.Market) (portfoliodomain.VenueRouteMeta, error)
	GetSession(ctx context.Context, sessionID string, userID int64) (portfoliodomain.StrategySession, error)
}

type venueScopedPortfolioRepository interface {
	ResolveVenueRouteMetaByVenue(ctx context.Context, portfolioID, venueID int64, exchange portfoliodomain.Exchange, environment portfoliodomain.Environment, market portfoliodomain.Market) (portfoliodomain.VenueRouteMeta, error)
}

type Adapter struct {
	repo  PortfolioRepository
	creds *credential.Manager
}

func NewAdapter(repo PortfolioRepository, creds *credential.Manager) *Adapter {
	return &Adapter{repo: repo, creds: creds}
}

func (a *Adapter) Get(ctx context.Context, portfolioID int64, exchange int32, market int32) (Meta, error) {
	meta, err := a.repo.ResolveVenueRouteMeta(ctx, portfolioID, portfoliodomain.Exchange(exchange), portfoliodomain.Market(market))
	if err != nil {
		return Meta{}, mapRouteMetaError(err, "no active venue route for portfolio/exchange/market")
	}
	return a.fromRouteMeta(meta)
}

// GetForVenue resolves credentials and route facts for the exact Venue that
// owns a persisted order. Recovery must not silently switch to a newer active
// Venue on the same Portfolio/exchange/market route.
func (a *Adapter) GetForVenue(ctx context.Context, portfolioID, venueID int64, exchange, environment, market int32) (Meta, error) {
	if portfolioID <= 0 || venueID <= 0 {
		return Meta{}, status.Error(codes.InvalidArgument, "portfolio_id and venue_id are required")
	}
	var (
		meta portfoliodomain.VenueRouteMeta
		err  error
	)
	if scoped, ok := a.repo.(venueScopedPortfolioRepository); ok {
		meta, err = scoped.ResolveVenueRouteMetaByVenue(
			ctx,
			portfolioID,
			venueID,
			portfoliodomain.Exchange(exchange),
			portfoliodomain.Environment(environment),
			portfoliodomain.Market(market),
		)
	} else {
		meta, err = a.repo.ResolveVenueRouteMeta(ctx, portfolioID, portfoliodomain.Exchange(exchange), portfoliodomain.Market(market))
	}
	if err != nil {
		return Meta{}, mapRouteMetaError(err, "no matching venue route for persisted order")
	}
	if meta.PortfolioID != portfolioID || meta.VenueID != venueID ||
		int32(meta.Exchange) != exchange || int32(meta.Environment) != environment || int32(meta.Market) != market {
		return Meta{}, status.Error(codes.FailedPrecondition, "persisted order venue route no longer matches resolved credentials")
	}
	return a.fromRouteMeta(meta)
}

func (a *Adapter) fromRouteMeta(meta portfoliodomain.VenueRouteMeta) (Meta, error) {
	var err error
	credentialJSON := ""
	apiSecret := ""
	guardedLiveSpot := meta.Environment == portfoliodomain.EnvironmentLive && meta.Market == portfoliodomain.MarketSpot
	if meta.Environment != portfoliodomain.EnvironmentBacktest && !guardedLiveSpot {
		if a.creds == nil {
			return Meta{}, status.Error(codes.FailedPrecondition, "credential manager is not configured")
		}
		if strings.TrimSpace(meta.CredentialInfo) == "" {
			return Meta{}, status.Error(codes.FailedPrecondition, "venue credential is missing")
		}
		credentialJSON, err = a.creds.Decrypt(meta.CredentialInfo)
		if err != nil {
			return Meta{}, status.Errorf(codes.FailedPrecondition, "decrypt venue credential: %v", err)
		}
		apiSecret, err = apiSecretFromCredentialJSON(credentialJSON)
		if err != nil {
			return Meta{}, err
		}
	}

	return Meta{
		PortfolioID:    meta.PortfolioID,
		VenueID:        meta.VenueID,
		UserID:         meta.UserID,
		Environment:    int32(meta.Environment),
		Exchange:       int32(meta.Exchange),
		Market:         int32(meta.Market),
		MarginMode:     marginModeText(meta.MarginMode),
		PositionMode:   positionModeText(meta.PositionMode),
		APIKey:         meta.APIKey,
		APISecret:      apiSecret,
		CredentialJSON: credentialJSON,
		DefaultFeeRate: meta.DefaultFeeRate,
		SlippageBps:    meta.SlippageBps,
	}, nil
}

func mapRouteMetaError(err error, notFoundMessage string) error {
	if errors.Is(err, repository.ErrNotFound) {
		return status.Error(codes.FailedPrecondition, notFoundMessage)
	}
	return mapRepositoryError(err)
}

func (a *Adapter) ValidateActiveSession(ctx context.Context, meta Meta, strategyID int64, sessionID string) error {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil
	}

	session, err := a.repo.GetSession(ctx, sessionID, meta.UserID)
	if err != nil {
		return mapRepositoryError(err)
	}
	if session.PortfolioID != meta.PortfolioID {
		return status.Errorf(codes.PermissionDenied, "session %s does not belong to portfolio %d", sessionID, meta.PortfolioID)
	}
	if strategyID != 0 && session.StrategyID != strategyID {
		return status.Errorf(codes.PermissionDenied, "session %s does not belong to strategy %d", sessionID, strategyID)
	}

	sessionStatus := strings.TrimSpace(session.Status)
	switch strings.ToLower(sessionStatus) {
	case "running", "stopping":
		return nil
	default:
		return status.Errorf(codes.FailedPrecondition, "session %s status %s is not active", sessionID, sessionStatus)
	}
}

func apiSecretFromCredentialJSON(raw string) (string, error) {
	var payload map[string]any
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		return "", status.Errorf(codes.FailedPrecondition, "invalid venue credential json: %v", err)
	}
	for _, key := range []string{"api_secret", "secret", "secret_key"} {
		if v, ok := payload[key].(string); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v), nil
		}
	}
	return "", status.Error(codes.FailedPrecondition, "venue credential missing api_secret")
}

func marginModeText(mode portfoliodomain.MarginMode) string {
	switch mode {
	case portfoliodomain.MarginModeCross:
		return "cross"
	case portfoliodomain.MarginModeIsolated:
		return "isolated"
	default:
		return ""
	}
}

func positionModeText(mode portfoliodomain.PositionMode) string {
	switch mode {
	case portfoliodomain.PositionModeOneWay:
		return "one_way"
	case portfoliodomain.PositionModeHedge:
		return "hedge"
	default:
		return ""
	}
}

func mapRepositoryError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, repository.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, repository.ErrPermissionDenied):
		return status.Error(codes.PermissionDenied, err.Error())
	default:
		return status.Error(codes.Internal, fmt.Sprintf("repository error: %v", err))
	}
}

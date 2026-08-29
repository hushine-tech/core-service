package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/capability"
	"github.com/hushine-tech/core-service/internal/catalog"
	"github.com/hushine-tech/core-service/internal/credential"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/income"
	"github.com/hushine-tech/core-service/internal/notification"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
	"github.com/hushine-tech/core-service/internal/reconciliation"
	"github.com/hushine-tech/core-service/internal/repository"
	"github.com/hushine-tech/core-service/internal/venuekeys"
	"github.com/hushine-tech/core-service/internal/walletmetrics"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	reMyStrategyClass = regexp.MustCompile(`class\s+MyStrategy`)
	reOnMarketData    = regexp.MustCompile(`def\s+on_market_data\s*\(\s*self(?:\s*:\s*[^,\)\n]+)?\s*,\s*data(?:\s*:\s*[^,\)\n]+)?\s*,\s*wallet(?:\s*:\s*[^,\)\n]+)?\s*,?\s*\)\s*(?:->\s*[^:\n]+)?\s*:`)
	reValidVersion    = regexp.MustCompile(`^\d+\.\d+\.\d+$`)
	reValidUsername   = regexp.MustCompile(`^[a-z0-9_-]{3,32}$`)
)

var newBacktestVenueAPIKey = venuekeys.NewBacktestAPIKey

const (
	defaultRuntimeVersion = "1.0.0"
	defaultRuntimeProfile = "platform-python-3.13"
	sessionTypeBacktest   = "backtest"
	sessionTypeDebugging  = "debugging"
	sessionTypeDemo       = "demo"

	maxIndicatorChunkIndexV2    = uint32(1<<31 - 1)
	maxIndicatorChunkRevisionV2 = uint64(1024)
)

type PortfolioGRPCService struct {
	portfoliov1.UnimplementedPortfolioServiceServer
	repo           repository.Repository
	router         *exchange.AdapterRouter
	symbols        *catalog.Catalog
	reconciler     *reconciliation.Service // Phase C; may be nil or disabled
	notifier       *notification.Service
	creds          *credential.Manager
	registry       *adapter.Registry
	spotPolicy     *capability.Policy
	spotRepair     spotRepairCoordinator
	leverageOutbox *notification.StrategyLeverageOutboxDrainer
	income         backtestFundingCoordinator
}

type spotRepairCoordinator interface {
	Reconcile(ctx context.Context, req reconciliation.SpotRepairRequest) (reconciliation.SpotRepairResult, error)
}

type backtestFundingCoordinator interface {
	SettleBacktestFunding(context.Context, income.BacktestFundingRequest) (income.Entry, income.ApplyOutcome, error)
}

type PortfolioServiceOption func(*PortfolioGRPCService)

func WithCredentialManager(manager *credential.Manager) PortfolioServiceOption {
	return func(s *PortfolioGRPCService) {
		s.creds = manager
	}
}

func WithExchangeRegistry(registry *adapter.Registry) PortfolioServiceOption {
	return func(s *PortfolioGRPCService) {
		s.registry = registry
	}
}

func WithProductCapabilityPolicy(policy *capability.Policy) PortfolioServiceOption {
	return func(s *PortfolioGRPCService) {
		if policy != nil {
			s.spotPolicy = policy
		}
	}
}

func WithSpotRepairCoordinator(coordinator spotRepairCoordinator) PortfolioServiceOption {
	return func(s *PortfolioGRPCService) {
		s.spotRepair = coordinator
	}
}

func WithStrategyLeverageOutboxDrainer(drainer *notification.StrategyLeverageOutboxDrainer) PortfolioServiceOption {
	return func(s *PortfolioGRPCService) {
		s.leverageOutbox = drainer
	}
}

func WithIncomeCoordinator(coordinator backtestFundingCoordinator) PortfolioServiceOption {
	return func(s *PortfolioGRPCService) {
		s.income = coordinator
	}
}

func NewPortfolioGRPCService(
	repo repository.Repository,
	router *exchange.AdapterRouter,
	symbols *catalog.Catalog,
	reconciler *reconciliation.Service,
	opts ...any,
) *PortfolioGRPCService {
	svc := &PortfolioGRPCService{
		repo:       repo,
		router:     router,
		symbols:    symbols,
		reconciler: reconciler,
		spotPolicy: capability.NewDisabledPolicy(),
	}
	for _, opt := range opts {
		switch v := opt.(type) {
		case *notification.Service:
			svc.notifier = v
		case PortfolioServiceOption:
			v(svc)
		}
	}
	return svc
}

func requireUserID(userID int64) error {
	if userID <= 0 {
		return status.Error(codes.InvalidArgument, "user_id is required")
	}
	return nil
}

func requestTimestampOrZero(value *timestamppb.Timestamp) time.Time {
	if value == nil || value.CheckValid() != nil {
		return time.Time{}
	}
	out := value.AsTime().UTC()
	if out.IsZero() {
		return time.Time{}
	}
	return out
}

func validateEnvironment(raw int32) (domain.Environment, error) {
	env := domain.Environment(raw)
	switch env {
	case domain.EnvironmentBacktest, domain.EnvironmentDemo, domain.EnvironmentLive:
		return env, nil
	default:
		return 0, status.Error(codes.InvalidArgument, "environment is invalid")
	}
}

func validateExchange(raw int32) (domain.Exchange, error) {
	exchange := domain.Exchange(raw)
	switch exchange {
	case domain.ExchangeBinance, domain.ExchangeOKX:
		return exchange, nil
	default:
		return 0, status.Error(codes.InvalidArgument, "exchange is invalid")
	}
}

func validateMarket(raw int32) (domain.Market, error) {
	market := domain.Market(raw)
	switch market {
	case domain.MarketSpot, domain.MarketPerpetualFutures, domain.MarketDeliveryFutures:
		return market, nil
	default:
		return 0, status.Error(codes.InvalidArgument, "market is invalid")
	}
}

func normalizeVenueModes(market domain.Market, rawMargin, rawPosition int32) (domain.MarginMode, domain.PositionMode, error) {
	margin := domain.MarginMode(rawMargin)
	position := domain.PositionMode(rawPosition)
	switch market {
	case domain.MarketSpot:
		if rawMargin == 0 {
			margin = domain.MarginModeNone
		}
		if rawPosition == 0 {
			position = domain.PositionModeNone
		}
	case domain.MarketPerpetualFutures:
		if rawMargin == 0 {
			margin = domain.MarginModeCross
		}
		if rawPosition == 0 {
			position = domain.PositionModeOneWay
		}
	}
	venue := domain.Venue{Market: market, MarginMode: margin, PositionMode: position}
	if err := venue.ValidateMarketModes(); err != nil {
		return 0, 0, status.Error(codes.InvalidArgument, err.Error())
	}
	return margin, position, nil
}

func marginModeText(mode domain.MarginMode) string {
	switch mode {
	case domain.MarginModeCross:
		return "cross"
	case domain.MarginModeIsolated:
		return "isolated"
	default:
		return ""
	}
}

func positionModeText(mode domain.PositionMode) string {
	switch mode {
	case domain.PositionModeOneWay:
		return "one_way"
	case domain.PositionModeHedge:
		return "hedge"
	default:
		return ""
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

func isVenueExchangeCredentialError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, `"code":-2015`) ||
		strings.Contains(msg, `"code":-1022`) ||
		strings.Contains(msg, "invalid api-key") ||
		strings.Contains(msg, "invalid api key") ||
		strings.Contains(msg, "api-key format invalid") ||
		strings.Contains(msg, "ip, or permissions") ||
		strings.Contains(msg, "signature for this request is not valid")
}

func (s *PortfolioGRPCService) portfolioForExchangeFetch(ctx context.Context, portfolio domain.Portfolio) (domain.Portfolio, error) {
	if environmentFromPortfolio(portfolio) == domain.EnvironmentBacktest {
		return portfolio, nil
	}
	meta, err := s.repo.ResolveVenueRouteMeta(ctx, portfolio.PortfolioID, domain.ExchangeBinance, domain.MarketPerpetualFutures)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return domain.Portfolio{}, status.Error(codes.FailedPrecondition, "no active binance perpetual_futures venue for portfolio")
		}
		return domain.Portfolio{}, mapRepoErr(err)
	}
	if s.creds == nil {
		return domain.Portfolio{}, status.Error(codes.FailedPrecondition, "credential manager is not configured")
	}
	if strings.TrimSpace(meta.CredentialInfo) == "" {
		return domain.Portfolio{}, status.Error(codes.FailedPrecondition, "venue credential is missing")
	}
	credentialJSON, err := s.creds.Decrypt(meta.CredentialInfo)
	if err != nil {
		return domain.Portfolio{}, status.Errorf(codes.FailedPrecondition, "decrypt venue credential: %v", err)
	}
	apiSecret, err := apiSecretFromCredentialJSON(credentialJSON)
	if err != nil {
		return domain.Portfolio{}, err
	}
	portfolio.UserID = meta.UserID
	portfolio.Environment = meta.Environment
	portfolio.APIKey = meta.APIKey
	portfolio.APISecret = apiSecret
	portfolio.MarginMode = marginModeText(meta.MarginMode)
	portfolio.PositionMode = positionModeText(meta.PositionMode)
	portfolio.DefaultFeeRate = meta.DefaultFeeRate
	portfolio.SlippageBps = meta.SlippageBps
	return portfolio, nil
}

func (s *PortfolioGRPCService) ensureVenueCanAttachPortfolio(ctx context.Context, userID int64, portfolioID int64, env domain.Environment) error {
	if portfolioID == 0 {
		return nil
	}
	portfolio, err := s.repo.GetPortfolio(ctx, portfolioID, userID)
	if err != nil {
		return mapRepoErr(err)
	}
	if portfolio.Status != 0 && portfolio.Status != domain.PortfolioStatusActive {
		return status.Error(codes.FailedPrecondition, "portfolio is not active")
	}
	if environmentFromPortfolio(portfolio) != env {
		return status.Error(codes.FailedPrecondition, "venue environment does not match portfolio environment")
	}
	if n, err := s.repo.CountActiveSessionsForPortfolio(ctx, userID, portfolioID); err != nil {
		return mapRepoErr(err)
	} else if n > 0 {
		return status.Error(codes.FailedPrecondition, "portfolio has active sessions")
	}
	return nil
}

func environmentFromPortfolio(portfolio domain.Portfolio) domain.Environment {
	switch portfolio.Environment {
	case domain.EnvironmentDemo, domain.EnvironmentLive:
		return portfolio.Environment
	default:
		return domain.EnvironmentBacktest
	}
}

func isActiveSessionStatus(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "running", "stopping":
		return true
	default:
		return false
	}
}

func isTerminalSessionStatus(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "finished", "stopped", "failed", "stop_failed", "recoverable", domain.SessionStatusPreflightFailed:
		return true
	default:
		return false
	}
}

func isKnownSessionStatus(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "queued", "created", "pending",
		"preflight", "running", "stopping", "recoverable",
		"finished", "stopped", "failed",
		domain.SessionStatusPreflightFailed, domain.SessionStatusStopFailed:
		return true
	default:
		return false
	}
}

func isPendingSessionTransition(current string, target string) bool {
	if !strings.EqualFold(strings.TrimSpace(current), "pending") {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(target)) {
	case "running", "failed":
		return true
	default:
		return false
	}
}

func sameSessionStatus(a, b string) bool {
	return strings.EqualFold(strings.TrimSpace(a), strings.TrimSpace(b))
}

func (s *PortfolioGRPCService) requireActiveSessionForPortfolio(
	ctx context.Context,
	sessionID string,
	portfolioID int64,
	strategyID int64,
	userID int64,
	allowTerminal bool,
	allowPending bool,
) error {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil
	}
	sess, err := s.repo.GetSession(ctx, sessionID, userID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return status.Error(codes.NotFound, "session not found")
		}
		return status.Errorf(codes.Unavailable, "get session: %v", err)
	}
	if sess.PortfolioID != portfolioID {
		return status.Error(codes.PermissionDenied, "session portfolio_id does not match wallet update portfolio_id")
	}
	if strategyID != 0 && sess.StrategyID != strategyID {
		return status.Error(codes.PermissionDenied, "session strategy_id does not match wallet update strategy_id")
	}
	if isActiveSessionStatus(sess.Status) {
		return nil
	}
	if allowPending && strings.EqualFold(strings.TrimSpace(sess.Status), "pending") {
		return nil
	}
	if allowTerminal && isTerminalSessionStatus(sess.Status) {
		return nil
	}
	return status.Errorf(codes.FailedPrecondition, "session %s is not active: %s", sessionID, sess.Status)
}

func normalizeUsername(username string) string {
	return strings.ToLower(strings.TrimSpace(username))
}

func validateUsername(username string) error {
	if !reValidUsername.MatchString(username) {
		return status.Error(codes.InvalidArgument, "username must match [a-z0-9_-]{3,32}")
	}
	return nil
}

func toProtoUser(user domain.User) *portfoliov1.User {
	return &portfoliov1.User{
		Id:        user.ID,
		Username:  user.Username,
		CreatedAt: timestamppb.New(user.CreatedAt),
		PlanCode:  user.PlanCode,
	}
}

func isDuplicateErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "duplicate") || strings.Contains(msg, "unique")
}

func (s *PortfolioGRPCService) CreateUser(ctx context.Context, req *portfoliov1.CreateUserRequest) (*portfoliov1.CreateUserResponse, error) {
	username := normalizeUsername(req.GetUsername())
	if err := validateUsername(username); err != nil {
		return nil, err
	}
	if req.GetPassword() == "" {
		return nil, status.Error(codes.InvalidArgument, "password is required")
	}

	passwordHash, err := bcrypt.GenerateFromPassword([]byte(req.GetPassword()), bcrypt.DefaultCost)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "hash password: %v", err)
	}

	user, err := s.repo.CreateUser(ctx, domain.User{
		Username:     username,
		PasswordHash: string(passwordHash),
		CreatedAt:    time.Now().UTC(),
	})
	if err != nil {
		if isDuplicateErr(err) {
			return nil, status.Errorf(codes.AlreadyExists, "username %q already exists", username)
		}
		return nil, status.Errorf(codes.Internal, "create user: %v", err)
	}
	return &portfoliov1.CreateUserResponse{User: toProtoUser(user)}, nil
}

func (s *PortfolioGRPCService) VerifyUserPassword(ctx context.Context, req *portfoliov1.VerifyUserPasswordRequest) (*portfoliov1.VerifyUserPasswordResponse, error) {
	username := normalizeUsername(req.GetUsername())
	if err := validateUsername(username); err != nil {
		return nil, err
	}
	if req.GetPassword() == "" {
		return nil, status.Error(codes.InvalidArgument, "password is required")
	}

	user, err := s.repo.GetUserByUsername(ctx, username)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return &portfoliov1.VerifyUserPasswordResponse{Valid: false}, nil
		}
		return nil, status.Errorf(codes.Unavailable, "lookup user: %v", err)
	}

	if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(req.GetPassword())); err != nil {
		if errors.Is(err, bcrypt.ErrMismatchedHashAndPassword) {
			return &portfoliov1.VerifyUserPasswordResponse{Valid: false}, nil
		}
		return nil, status.Errorf(codes.Internal, "verify password: %v", err)
	}

	return &portfoliov1.VerifyUserPasswordResponse{
		User:  toProtoUser(user),
		Valid: true,
	}, nil
}

// GetUser fetches a user by id. Used by control-panel-service to read
// users.plan_code during runtime quota / route resolution.
func (s *PortfolioGRPCService) GetUser(ctx context.Context, req *portfoliov1.GetUserRequest) (*portfoliov1.GetUserResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	user, err := s.repo.GetUser(ctx, req.GetUserId())
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "user not found")
		}
		return nil, status.Errorf(codes.Unavailable, "get user: %v", err)
	}
	return &portfoliov1.GetUserResponse{User: toProtoUser(user)}, nil
}

func (s *PortfolioGRPCService) requireNotifier() (*notification.Service, error) {
	if s.notifier == nil {
		return nil, status.Error(codes.FailedPrecondition, "notification service is not configured")
	}
	return s.notifier, nil
}

func (s *PortfolioGRPCService) GetNotificationSettings(ctx context.Context, req *portfoliov1.GetNotificationSettingsRequest) (*portfoliov1.GetNotificationSettingsResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	notifier, err := s.requireNotifier()
	if err != nil {
		return nil, err
	}
	settings, plan, channel, err := notifier.GetSettings(ctx, req.GetUserId())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	return toProtoNotificationSettings(notifier, settings, plan, channel), nil
}

func (s *PortfolioGRPCService) UpdateNotificationPreferences(ctx context.Context, req *portfoliov1.UpdateNotificationPreferencesRequest) (*portfoliov1.UpdateNotificationPreferencesResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetPreferences() == nil {
		return nil, status.Error(codes.InvalidArgument, "preferences are required")
	}
	notifier, err := s.requireNotifier()
	if err != nil {
		return nil, err
	}
	enabled := true
	if req.GetPreferences().Enabled != nil {
		enabled = req.GetPreferences().GetEnabled()
	} else {
		settings, _, _, err := notifier.GetSettings(ctx, req.GetUserId())
		if err != nil {
			return nil, mapRepoErr(err)
		}
		enabled = settings.Enabled
	}
	if _, err := notifier.UpdatePreferences(ctx, domain.NotificationSettings{
		UserID:          req.GetUserId(),
		Enabled:         enabled,
		SystemEnabled:   req.GetPreferences().GetSystemEnabled(),
		StrategyEnabled: req.GetPreferences().GetStrategyEnabled(),
		CustomEnabled:   req.GetPreferences().GetCustomEnabled(),
	}); err != nil {
		return nil, mapRepoErr(err)
	}
	settings, plan, channel, err := notifier.GetSettings(ctx, req.GetUserId())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	return &portfoliov1.UpdateNotificationPreferencesResponse{Settings: toProtoNotificationSettings(notifier, settings, plan, channel)}, nil
}

func (s *PortfolioGRPCService) CreateNotificationBindCode(ctx context.Context, req *portfoliov1.CreateNotificationBindCodeRequest) (*portfoliov1.CreateNotificationBindCodeResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if ch := strings.TrimSpace(req.GetChannel()); ch != "" && ch != domain.NotificationChannelTelegram {
		return nil, status.Error(codes.InvalidArgument, "only telegram notification channel is supported")
	}
	notifier, err := s.requireNotifier()
	if err != nil {
		return nil, err
	}
	code, expiresAt, err := notifier.CreateBindCode(ctx, req.GetUserId())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	return &portfoliov1.CreateNotificationBindCodeResponse{
		BindCode:    code,
		ExpiresAt:   timestamppb.New(expiresAt),
		BotUsername: notifier.BotUsername(),
	}, nil
}

func (s *PortfolioGRPCService) ConfirmNotificationBinding(ctx context.Context, req *portfoliov1.ConfirmNotificationBindingRequest) (*portfoliov1.ConfirmNotificationBindingResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if ch := strings.TrimSpace(req.GetChannel()); ch != "" && ch != domain.NotificationChannelTelegram {
		return nil, status.Error(codes.InvalidArgument, "only telegram notification channel is supported")
	}
	notifier, err := s.requireNotifier()
	if err != nil {
		return nil, err
	}
	channel, err := notifier.ConfirmBinding(ctx, req.GetUserId())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	if channel.Status != domain.NotificationChannelStatusBound {
		return nil, status.Error(codes.FailedPrecondition, "telegram binding is still pending; send the latest bind code to the bot and retry")
	}
	settings, plan, channel, err := notifier.GetSettings(ctx, req.GetUserId())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	return &portfoliov1.ConfirmNotificationBindingResponse{Settings: toProtoNotificationSettings(notifier, settings, plan, channel)}, nil
}

func (s *PortfolioGRPCService) UnbindNotificationChannel(ctx context.Context, req *portfoliov1.UnbindNotificationChannelRequest) (*portfoliov1.UnbindNotificationChannelResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if ch := strings.TrimSpace(req.GetChannel()); ch != "" && ch != domain.NotificationChannelTelegram {
		return nil, status.Error(codes.InvalidArgument, "only telegram notification channel is supported")
	}
	notifier, err := s.requireNotifier()
	if err != nil {
		return nil, err
	}
	if err := notifier.Unbind(ctx, req.GetUserId()); err != nil {
		return nil, mapRepoErr(err)
	}
	settings, plan, channel, err := notifier.GetSettings(ctx, req.GetUserId())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	return &portfoliov1.UnbindNotificationChannelResponse{Settings: toProtoNotificationSettings(notifier, settings, plan, channel)}, nil
}

func (s *PortfolioGRPCService) SendTestNotification(ctx context.Context, req *portfoliov1.SendTestNotificationRequest) (*portfoliov1.SendTestNotificationResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	notifier, err := s.requireNotifier()
	if err != nil {
		return nil, err
	}
	if err := notifier.SendTest(ctx, req.GetUserId()); err != nil {
		return nil, mapRepoErr(err)
	}
	settings, plan, channel, err := notifier.GetSettings(ctx, req.GetUserId())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	return &portfoliov1.SendTestNotificationResponse{
		Accepted: true,
		Settings: toProtoNotificationSettings(notifier, settings, plan, channel),
	}, nil
}

func toProtoNotificationSettings(notifier *notification.Service, settings domain.NotificationSettings, plan domain.NotificationPlan, channel domain.NotificationChannel) *portfoliov1.GetNotificationSettingsResponse {
	return &portfoliov1.GetNotificationSettingsResponse{
		Preferences: &portfoliov1.NotificationPreferences{
			Enabled:         &settings.Enabled,
			SystemEnabled:   settings.SystemEnabled,
			StrategyEnabled: settings.StrategyEnabled,
			CustomEnabled:   settings.CustomEnabled,
		},
		Plan:        toProtoNotificationPlan(plan),
		Telegram:    toProtoNotificationChannel(channel),
		BotUsername: notifier.BotUsername(),
	}
}

func toProtoNotificationPlan(plan domain.NotificationPlan) *portfoliov1.NotificationPlan {
	return &portfoliov1.NotificationPlan{
		PlanCode:                 plan.PlanCode,
		NotificationEnabled:      plan.NotificationEnabled,
		AllowSystem:              plan.AllowSystem,
		AllowStrategy:            plan.AllowStrategy,
		AllowCustom:              plan.AllowCustom,
		CustomRateLimitPerMinute: int32(plan.CustomRateLimitPerMinute),
		CustomRateLimitBurst:     int32(plan.CustomRateLimitBurst),
	}
}

func toProtoNotificationChannel(channel domain.NotificationChannel) *portfoliov1.NotificationChannel {
	out := &portfoliov1.NotificationChannel{
		Channel:             channel.Channel,
		Status:              channel.Status,
		ProviderUsername:    channel.TargetLabel,
		ProviderDisplayName: channel.TargetLabel,
		LastDeliveryStatus:  channel.LastDeliveryStatus,
		LastDeliveryError:   channel.LastDeliveryError,
	}
	if channel.BoundAt != nil {
		out.BoundAt = timestamppb.New(*channel.BoundAt)
	}
	if channel.LastDeliveryAt != nil {
		out.LastDeliveryAt = timestamppb.New(*channel.LastDeliveryAt)
	}
	return out
}

// ListSymbols returns cached Binance symbol lists for portal pickers.
func (s *PortfolioGRPCService) ListSymbols(ctx context.Context, req *portfoliov1.ListSymbolsRequest) (*portfoliov1.ListSymbolsResponse, error) {
	if s.symbols == nil {
		return nil, status.Error(codes.Unavailable, "symbol catalog not configured")
	}
	market, err := catalog.ParseMarket(req.GetMarket())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	entries, stale, err := s.symbols.ListEntries(ctx, market, req.GetQuery(), int(req.GetLimit()))
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "symbol list: %v", err)
	}
	syms := make([]string, 0, len(entries))
	protoEntries := make([]*portfoliov1.SymbolCatalogEntry, 0, len(entries))
	for _, entry := range entries {
		syms = append(syms, entry.Symbol)
		protoEntries = append(protoEntries, &portfoliov1.SymbolCatalogEntry{
			Symbol:             entry.Symbol,
			BaseAsset:          entry.BaseAsset,
			QuoteAsset:         entry.QuoteAsset,
			Status:             entry.Status,
			SpotTradingAllowed: entry.SpotTradingAllowed,
		})
	}
	return &portfoliov1.ListSymbolsResponse{Symbols: syms, Stale: stale, Entries: protoEntries}, nil
}

// GetProductCapabilities returns core-owned configured/effective feature
// truth. It intentionally exposes no exchange endpoint or credential detail.
func (s *PortfolioGRPCService) GetProductCapabilities(context.Context, *portfoliov1.GetProductCapabilitiesRequest) (*portfoliov1.GetProductCapabilitiesResponse, error) {
	policy := s.spotPolicy
	if policy == nil {
		policy = capability.NewDisabledPolicy()
	}
	snapshot := policy.Snapshot()
	names := make([]string, 0, len(snapshot))
	for name := range snapshot {
		names = append(names, name)
	}
	sort.Strings(names)
	states := make([]*portfoliov1.ProductCapabilityState, 0, len(names))
	for _, name := range names {
		decision := snapshot[name]
		states = append(states, &portfoliov1.ProductCapabilityState{
			Name:       name,
			Configured: decision.Configured,
			Effective:  decision.Effective,
			Reason:     decision.Code,
		})
	}
	return &portfoliov1.GetProductCapabilitiesResponse{Capabilities: states}, nil
}

// CreatePortfolio persists a new portfolio and returns the auto-assigned BIGINT ID.
func (s *PortfolioGRPCService) CreatePortfolio(ctx context.Context, req *portfoliov1.CreatePortfolioRequest) (*portfoliov1.CreatePortfolioResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	name := strings.TrimSpace(req.GetName())
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "name is required")
	}
	env, err := validateEnvironment(req.GetEnvironment())
	if err != nil {
		return nil, err
	}
	feeRate := req.GetDefaultFeeRate()
	if feeRate == 0 {
		feeRate = 0.0004
	}
	portfolio := domain.Portfolio{
		UserID:         req.GetUserId(),
		Name:           name,
		Description:    strings.TrimSpace(req.GetDescription()),
		Environment:    env,
		Status:         domain.PortfolioStatusActive,
		MarginMode:     "cross",
		PositionMode:   "one_way",
		SlippageBps:    req.GetSlippageBps(),
		DefaultFeeRate: feeRate,
		CreatedAt:      time.Now().UTC(),
	}

	newID, err := s.repo.CreatePortfolio(ctx, portfolio)
	if err != nil {
		if errors.Is(err, repository.ErrConflict) {
			return nil, status.Errorf(codes.AlreadyExists, "portfolio %q already exists", name)
		}
		return nil, status.Errorf(codes.Internal, "create portfolio: %v", err)
	}
	portfolio.PortfolioID = newID

	return &portfoliov1.CreatePortfolioResponse{
		PortfolioId: newID,
		Name:        portfolio.Name,
		Environment: int32(portfolio.Environment),
		CreatedAt:   timestamppb.New(portfolio.CreatedAt),
		Description: portfolio.Description,
		Status:      int32(portfolio.Status),
	}, nil
}

// ListPortfolios returns all portfolios without credentials.
func (s *PortfolioGRPCService) ListPortfolios(ctx context.Context, req *portfoliov1.ListPortfoliosRequest) (*portfoliov1.ListPortfoliosResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetLimit() > 0 || req.GetOffset() > 0 {
		portfolios, meta, err := s.repo.ListPortfoliosPage(ctx, req.GetUserId(), int(req.GetLimit()), int(req.GetOffset()))
		if err != nil {
			return nil, status.Errorf(codes.Unavailable, "list portfolios: %v", err)
		}
		out := make([]*portfoliov1.PortfolioRegistryEntry, 0, len(portfolios))
		for _, a := range portfolios {
			out = append(out, toProtoRegistryEntry(a))
		}
		return &portfoliov1.ListPortfoliosResponse{Portfolios: out, HasMore: meta.HasMore, Total: meta.Total}, nil
	}
	portfolios, err := s.repo.ListPortfolios(ctx, req.GetUserId())
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "list portfolios: %v", err)
	}
	out := make([]*portfoliov1.PortfolioRegistryEntry, 0, len(portfolios))
	for _, a := range portfolios {
		out = append(out, toProtoRegistryEntry(a))
	}
	return &portfoliov1.ListPortfoliosResponse{Portfolios: out, Total: int64(len(out))}, nil
}

// GetPortfolio returns one portfolio without credentials.
func (s *PortfolioGRPCService) GetPortfolio(ctx context.Context, req *portfoliov1.GetPortfolioRequest) (*portfoliov1.GetPortfolioResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	portfolioID := req.GetPortfolioId()
	if portfolioID == 0 {
		return nil, status.Error(codes.InvalidArgument, "portfolio_id is required")
	}
	portfolio, err := s.repo.GetPortfolio(ctx, portfolioID, req.GetUserId())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	return &portfoliov1.GetPortfolioResponse{Portfolio: toProtoRegistryEntry(portfolio)}, nil
}

func (s *PortfolioGRPCService) CreateVenue(ctx context.Context, req *portfoliov1.CreateVenueRequest) (*portfoliov1.CreateVenueResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	env, err := validateEnvironment(req.GetEnvironment())
	if err != nil {
		return nil, err
	}
	exchangeValue, err := validateExchange(req.GetExchange())
	if err != nil {
		return nil, err
	}
	market, err := validateMarket(req.GetMarket())
	if err != nil {
		return nil, err
	}
	if err := validateVenueWalletMarketBoundary(market, req); err != nil {
		return nil, err
	}
	marginMode, positionMode, err := normalizeVenueModes(market, req.GetMarginMode(), req.GetPositionMode())
	if err != nil {
		return nil, err
	}
	statusValue := domain.VenueStatus(req.GetStatus())
	if statusValue == 0 {
		statusValue = domain.VenueStatusActive
	}
	if statusValue != domain.VenueStatusActive && statusValue != domain.VenueStatusDisabled && statusValue != domain.VenueStatusRevoked {
		return nil, status.Error(codes.InvalidArgument, "venue status is invalid")
	}
	if err := s.ensureVenueCanAttachPortfolio(ctx, req.GetUserId(), req.GetPortfolioId(), env); err != nil {
		return nil, err
	}

	credentialJSON := strings.TrimSpace(req.GetCredentialJson())
	encryptedCredential := ""
	credentialKeyVersion := ""
	apiKey := strings.TrimSpace(req.GetApiKey())
	credentialFingerprint := ""
	if env == domain.EnvironmentBacktest {
		if apiKey != "" || credentialJSON != "" {
			return nil, status.Error(codes.InvalidArgument, "backtest venue credentials are generated by core-service")
		}
		apiKey, err = newBacktestVenueAPIKey()
		if err != nil {
			return nil, status.Errorf(codes.Internal, "generate backtest venue key: %v", err)
		}
		credentialKeyVersion = "synthetic"
	} else {
		if s.creds == nil {
			return nil, status.Error(codes.FailedPrecondition, "credential manager is not configured")
		}
		if apiKey == "" {
			return nil, status.Error(codes.InvalidArgument, "api_key is required")
		}
		if credentialJSON == "" {
			return nil, status.Error(codes.InvalidArgument, "credential_json is required")
		}
		encryptedCredential, err = s.creds.Encrypt(credentialJSON)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "encrypt credential: %v", err)
		}
		credentialKeyVersion = s.creds.KeyVersion()
		credentialFingerprint = credential.Fingerprint(apiKey)
	}
	var portfolioID *int64
	if req.GetPortfolioId() > 0 {
		id := req.GetPortfolioId()
		portfolioID = &id
	}
	now := time.Now().UTC()
	venue, err := s.repo.CreateVenue(ctx, domain.Venue{
		UserID:                req.GetUserId(),
		PortfolioID:           portfolioID,
		Exchange:              exchangeValue,
		Market:                market,
		Environment:           env,
		Status:                statusValue,
		DisplayName:           strings.TrimSpace(req.GetDisplayName()),
		Description:           strings.TrimSpace(req.GetDescription()),
		APIKey:                apiKey,
		CredentialInfo:        encryptedCredential,
		CredentialKeyVersion:  credentialKeyVersion,
		CredentialFingerprint: credentialFingerprint,
		MarginMode:            marginMode,
		PositionMode:          positionMode,
		CreatedAt:             now,
		UpdatedAt:             now,
	})
	if err != nil {
		if errors.Is(err, repository.ErrConflict) {
			return nil, status.Error(codes.AlreadyExists, "venue already exists for portfolio route or api key scope")
		}
		return nil, mapRepoErr(err)
	}
	if env == domain.EnvironmentBacktest {
		portfolio := domain.Portfolio{UserID: req.GetUserId(), Environment: domain.EnvironmentBacktest}
		if portfolioID != nil {
			portfolio, err = s.repo.GetPortfolio(ctx, *portfolioID, req.GetUserId())
			if err != nil {
				return nil, mapRepoErr(err)
			}
		}
		info, err := backtestVenueOnlineInfoFromCreateRequest(req, portfolio, venue)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "invalid backtest venue wallet: %v", err)
		}
		if err := s.upsertBacktestVenueWalletState(ctx, portfolio, venue, info); err != nil {
			return nil, status.Errorf(codes.Internal, "initialize backtest venue wallet state: %v", err)
		}
	}
	return &portfoliov1.CreateVenueResponse{Venue: toProtoVenue(venue)}, nil
}

func validateVenueWalletMarketBoundary(market domain.Market, req *portfoliov1.CreateVenueRequest) error {
	switch market {
	case domain.MarketSpot:
		if req.GetFutures() != nil {
			return status.Error(codes.InvalidArgument, "Spot venue cannot include a Futures wallet")
		}
	case domain.MarketPerpetualFutures, domain.MarketDeliveryFutures:
		if req.GetSpot() != nil {
			return status.Error(codes.InvalidArgument, "Futures venue cannot include a Spot wallet")
		}
	}
	return nil
}

func (s *PortfolioGRPCService) ListVenues(ctx context.Context, req *portfoliov1.ListVenuesRequest) (*portfoliov1.ListVenuesResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	venues, meta, err := s.repo.ListVenues(ctx, req.GetUserId(), req.GetPortfolioId(), req.GetIncludeUnbound(), req.GetIncludeInactive(), int(req.GetLimit()), int(req.GetOffset()))
	if err != nil {
		return nil, mapRepoErr(err)
	}
	out := make([]*portfoliov1.VenueEntry, 0, len(venues))
	for _, venue := range venues {
		out = append(out, toProtoVenue(venue))
	}
	return &portfoliov1.ListVenuesResponse{Venues: out, HasMore: meta.HasMore, Total: meta.Total}, nil
}

func (s *PortfolioGRPCService) GetVenue(ctx context.Context, req *portfoliov1.GetVenueRequest) (*portfoliov1.GetVenueResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetVenueId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "venue_id is required")
	}
	venue, err := s.repo.GetVenue(ctx, req.GetVenueId(), req.GetUserId())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	return &portfoliov1.GetVenueResponse{Venue: toProtoVenue(venue)}, nil
}

func (s *PortfolioGRPCService) GetVenueOnlineInfo(ctx context.Context, req *portfoliov1.GetVenueOnlineInfoRequest) (*portfoliov1.GetVenueOnlineInfoResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetVenueId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "venue_id is required")
	}
	venue, err := s.repo.GetVenue(ctx, req.GetVenueId(), req.GetUserId())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	if venue.Status != domain.VenueStatusActive {
		return nil, status.Error(codes.FailedPrecondition, "venue is not active")
	}
	if venue.Environment == domain.EnvironmentBacktest {
		portfolio := domain.Portfolio{UserID: req.GetUserId(), Environment: domain.EnvironmentBacktest}
		if venue.PortfolioID != nil {
			portfolio, err = s.repo.GetPortfolio(ctx, *venue.PortfolioID, req.GetUserId())
			if err != nil {
				return nil, mapRepoErr(err)
			}
		}
		info, err := s.repo.GetVenueWalletState(ctx, venue.VenueID, req.GetUserId())
		if err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				if err := s.ensureBacktestVenueWalletState(ctx, portfolio, venue); err != nil {
					return nil, status.Errorf(codes.Internal, "initialize backtest venue wallet state: %v", err)
				}
				info, err = s.repo.GetVenueWalletState(ctx, venue.VenueID, req.GetUserId())
				if err != nil {
					return nil, status.Errorf(codes.Unavailable, "read backtest venue wallet state: %v", err)
				}
			} else {
				return nil, status.Errorf(codes.Unavailable, "read backtest venue wallet state: %v", err)
			}
		}
		info, err = ensureBacktestVenueOnlineInfoDefaults(info, portfolio, venue)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "invalid backtest venue wallet: %v", err)
		}
		wallet, err := toProtoPortfolioWalletState(info)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "map backtest venue wallet: %v", err)
		}
		return &portfoliov1.GetVenueOnlineInfoResponse{
			Venue:  toProtoVenue(venue),
			Wallet: wallet,
		}, nil
	}
	if venue.Exchange == domain.ExchangeBinance && venue.Market == domain.MarketSpot {
		if venue.Environment != domain.EnvironmentDemo {
			return nil, status.Errorf(codes.FailedPrecondition, "Binance Spot online wallet is not enabled for environment=%d", venue.Environment)
		}
		return s.getBinanceSpotVenueOnlineInfo(ctx, venue)
	}
	if venue.Exchange != domain.ExchangeBinance || venue.Market != domain.MarketPerpetualFutures {
		return nil, status.Errorf(codes.FailedPrecondition, "venue wallet fetch unsupported for exchange=%d market=%d", venue.Exchange, venue.Market)
	}
	if s.creds == nil {
		return nil, status.Error(codes.FailedPrecondition, "credential manager is not configured")
	}
	if strings.TrimSpace(venue.CredentialInfo) == "" {
		return nil, status.Error(codes.FailedPrecondition, "venue credential is missing")
	}
	credentialJSON, err := s.creds.Decrypt(venue.CredentialInfo)
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "decrypt venue credential: %v", err)
	}
	apiSecret, err := apiSecretFromCredentialJSON(credentialJSON)
	if err != nil {
		return nil, err
	}
	portfolioID := int64(0)
	if venue.PortfolioID != nil {
		portfolioID = *venue.PortfolioID
	}
	info, err := s.router.GetOnlineInfo(ctx, domain.Portfolio{
		PortfolioID:    portfolioID,
		UserID:         venue.UserID,
		Environment:    venue.Environment,
		APIKey:         venue.APIKey,
		APISecret:      apiSecret,
		MarginMode:     marginModeText(venue.MarginMode),
		PositionMode:   positionModeText(venue.PositionMode),
		DefaultFeeRate: 0.0004,
	})
	if err != nil {
		if isVenueExchangeCredentialError(err) {
			return nil, status.Errorf(codes.FailedPrecondition, "venue credential is invalid or lacks Binance futures account permission: %v", err)
		}
		return nil, status.Errorf(codes.Unavailable, "get venue online info: %v", err)
	}
	wallet, err := toProtoPortfolioWalletState(info)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "map Futures venue wallet: %v", err)
	}
	return &portfoliov1.GetVenueOnlineInfoResponse{
		Venue:  toProtoVenue(venue),
		Wallet: wallet,
	}, nil
}

func (s *PortfolioGRPCService) getBinanceSpotVenueOnlineInfo(ctx context.Context, venue domain.Venue) (*portfoliov1.GetVenueOnlineInfoResponse, error) {
	if s.registry == nil {
		return nil, status.Error(codes.FailedPrecondition, "exchange capability registry is not configured")
	}
	route := adapter.Route{
		VenueID:     venue.VenueID,
		Exchange:    venue.Exchange,
		Environment: venue.Environment,
		Market:      venue.Market,
	}
	validator, err := s.registry.CredentialValidator(route)
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "Spot credential validator: %v", err)
	}
	reader, err := s.registry.PortfolioSnapshotReader(route)
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "Spot account reader: %v", err)
	}
	parsed, err := s.parsedCredentialForVenue(ctx, venue, validator)
	if err != nil {
		return nil, err
	}
	portfolioID := int64(0)
	if venue.PortfolioID != nil {
		portfolioID = *venue.PortfolioID
	}
	snapshot, err := reader.ReadPortfolioSnapshot(ctx, adapter.PortfolioSnapshotRequest{
		UserID:      venue.UserID,
		PortfolioID: portfolioID,
		VenueID:     venue.VenueID,
		Exchange:    venue.Exchange,
		Environment: venue.Environment,
		Market:      venue.Market,
		Credential:  parsed,
	})
	if err != nil {
		return nil, mapBinanceSpotAccountError(err)
	}
	portfolio := domain.Portfolio{
		PortfolioID: portfolioID,
		UserID:      venue.UserID,
		Environment: venue.Environment,
	}
	info := onlineInfoFromPortfolioSnapshot(snapshot, portfolio)
	info.Futures = domain.FuturesWallet{}
	wallet, err := toProtoPortfolioWalletState(info)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "map Binance Spot wallet: %v", err)
	}
	return &portfoliov1.GetVenueOnlineInfoResponse{
		Venue:  toProtoVenue(venue),
		Wallet: wallet,
	}, nil
}

func mapBinanceSpotAccountError(err error) error {
	var typed adapter.Error
	if errors.As(err, &typed) {
		switch typed.Code {
		case adapter.CodeSpotAccountSignature, adapter.CodeSpotAccountPermission, adapter.CodeSpotAccountTradingDisabled:
			return status.Errorf(codes.FailedPrecondition, "Binance Spot credential or trading permission is invalid: %v", typed)
		case adapter.CodeSpotAccountNetwork, adapter.CodeSpotAccountSchema:
			return status.Errorf(codes.Unavailable, "read Binance Spot account: %v", typed)
		}
	}
	return status.Errorf(codes.Unavailable, "read Binance Spot account: %v", err)
}

func (s *PortfolioGRPCService) BindVenue(ctx context.Context, req *portfoliov1.BindVenueRequest) (*portfoliov1.BindVenueResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetPortfolioId() == 0 || req.GetVenueId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "portfolio_id and venue_id are required")
	}
	if n, err := s.repo.CountActiveSessionsForPortfolio(ctx, req.GetUserId(), req.GetPortfolioId()); err != nil {
		return nil, mapRepoErr(err)
	} else if n > 0 {
		return nil, status.Error(codes.FailedPrecondition, "portfolio has active sessions")
	}
	venue, err := s.repo.BindVenue(ctx, req.GetUserId(), req.GetPortfolioId(), req.GetVenueId(), strings.TrimSpace(req.GetReason()))
	if err != nil {
		return nil, mapRepoErr(err)
	}
	if venue.Environment == domain.EnvironmentBacktest {
		portfolio, err := s.repo.GetPortfolio(ctx, req.GetPortfolioId(), req.GetUserId())
		if err != nil {
			return nil, mapRepoErr(err)
		}
		if err := s.attachBacktestVenueWalletState(ctx, portfolio, venue); err != nil {
			return nil, status.Errorf(codes.Internal, "initialize backtest venue wallet state: %v", err)
		}
	}
	return &portfoliov1.BindVenueResponse{Venue: toProtoVenue(venue)}, nil
}

func (s *PortfolioGRPCService) ReleaseVenue(ctx context.Context, req *portfoliov1.ReleaseVenueRequest) (*portfoliov1.ReleaseVenueResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetVenueId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "venue_id is required")
	}
	venue, err := s.repo.GetVenue(ctx, req.GetVenueId(), req.GetUserId())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	if venue.PortfolioID != nil {
		if n, err := s.repo.CountActiveSessionsForPortfolio(ctx, req.GetUserId(), *venue.PortfolioID); err != nil {
			return nil, mapRepoErr(err)
		} else if n > 0 {
			return nil, status.Error(codes.FailedPrecondition, "portfolio has active sessions")
		}
	}
	venue, err = s.repo.ReleaseVenue(ctx, req.GetUserId(), req.GetVenueId(), strings.TrimSpace(req.GetReason()))
	if err != nil {
		return nil, mapRepoErr(err)
	}
	return &portfoliov1.ReleaseVenueResponse{Venue: toProtoVenue(venue)}, nil
}

func (s *PortfolioGRPCService) ArchiveVenue(ctx context.Context, req *portfoliov1.ArchiveVenueRequest) (*portfoliov1.ArchiveVenueResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetVenueId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "venue_id is required")
	}
	venue, err := s.repo.GetVenue(ctx, req.GetVenueId(), req.GetUserId())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	if venue.PortfolioID != nil {
		if n, err := s.repo.CountActiveSessionsForPortfolio(ctx, req.GetUserId(), *venue.PortfolioID); err != nil {
			return nil, mapRepoErr(err)
		} else if n > 0 {
			return nil, status.Error(codes.FailedPrecondition, "portfolio has active sessions")
		}
	}
	if err := s.repo.ArchiveVenue(ctx, req.GetUserId(), req.GetVenueId(), strings.TrimSpace(req.GetReason())); err != nil {
		return nil, mapRepoErr(err)
	}
	return &portfoliov1.ArchiveVenueResponse{}, nil
}

func (s *PortfolioGRPCService) PreflightStrategySession(ctx context.Context, req *portfoliov1.PreflightStrategySessionRequest) (*portfoliov1.PreflightStrategySessionResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetPortfolioId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "portfolio_id is required")
	}
	portfolio, err := s.repo.GetPortfolio(ctx, req.GetPortfolioId(), req.GetUserId())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	modeRequirements, modeShapeIssue, modeShapeErr := validateFuturesModeRequestShape(
		req.GetRequiredRoutes(), req.GetRequiredSymbols(), environmentFromPortfolio(portfolio),
	)
	if modeShapeErr != nil {
		return nil, modeShapeErr
	}
	if modeShapeIssue != nil {
		decoratePreflightIssues([]*portfoliov1.PreflightIssue{modeShapeIssue}, environmentFromPortfolio(portfolio))
		return &portfoliov1.PreflightStrategySessionResponse{
			Ok: false, Issues: []*portfoliov1.PreflightIssue{modeShapeIssue},
		}, nil
	}
	var issues []*portfoliov1.PreflightIssue
	if portfolio.Status != 0 && portfolio.Status != domain.PortfolioStatusActive {
		issues = append(issues, &portfoliov1.PreflightIssue{Code: "PORTFOLIO_INACTIVE", Message: "portfolio is not active"})
	}
	if n, err := s.repo.CountActiveSessionsForPortfolio(ctx, req.GetUserId(), req.GetPortfolioId()); err != nil {
		return nil, mapRepoErr(err)
	} else if n > 0 {
		issues = append(issues, &portfoliov1.PreflightIssue{Code: "ACTIVE_SESSION_EXISTS", Message: "portfolio already has an active session"})
	}
	spotRequirements, err := collectSpotPreflightRequirements(req, environmentFromPortfolio(portfolio))
	if err != nil {
		return nil, err
	}
	spotRequirementsByRoute := make(map[adapter.ImplementationRoute]spotPreflightRouteRequirement, len(spotRequirements))
	for _, requirement := range spotRequirements {
		spotRequirementsByRoute[requirement.Route] = requirement
	}
	spotRouteMeta := make(map[adapter.ImplementationRoute]domain.VenueRouteMeta, len(spotRequirements))
	spotRouteBlocked := make(map[adapter.ImplementationRoute]bool, len(spotRequirements))
	spotRiskFacts := make([]orderrisk.StoredSpotRiskFact, 0)
	spotAction := spotPreflightAction(req)
	spotCapabilityMessage := spotPreflightCapabilityMessage(spotAction)

	resolved := make([]*portfoliov1.VenueEntry, 0, len(req.GetRequiredRoutes()))
	resolvedVenueIDs := make(map[adapter.ImplementationRoute]int64, len(req.GetRequiredRoutes()))
	for _, required := range req.GetRequiredRoutes() {
		exchangeValue, err := validateExchange(required.GetExchange())
		if err != nil {
			return nil, err
		}
		market, err := validateMarket(required.GetMarket())
		if err != nil {
			return nil, err
		}
		implementation := adapter.ImplementationRoute{
			Exchange:    exchangeValue,
			Environment: environmentFromPortfolio(portfolio),
			Market:      market,
		}
		if market == domain.MarketSpot {
			decision := s.spotPreflightDecision(implementation.Environment, spotAction)
			if !decision.Effective {
				requirement := spotRequirementsByRoute[implementation]
				venueID := s.spotCapabilityVenueID(ctx, req.GetPortfolioId(), implementation)
				issues = append(issues, spotPreflightIssues(requirement, venueID, decision.Code, spotCapabilityMessage)...)
				spotRouteBlocked[implementation] = true
				continue
			}
		}
		meta, err := s.repo.ResolveVenueRouteMeta(ctx, req.GetPortfolioId(), exchangeValue, market)
		if err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				issues = append(issues, &portfoliov1.PreflightIssue{
					Code:     "VENUE_MISSING",
					Message:  "active venue is missing",
					Exchange: int32(exchangeValue),
					Market:   int32(market),
				})
				if market == domain.MarketSpot {
					spotRouteBlocked[implementation] = true
				}
				continue
			}
			return nil, mapRepoErr(err)
		}
		if meta.Environment != environmentFromPortfolio(portfolio) {
			issues = append(issues, &portfoliov1.PreflightIssue{
				Code:     "VENUE_ENVIRONMENT_MISMATCH",
				Message:  "venue environment does not match portfolio environment",
				Exchange: int32(exchangeValue),
				Market:   int32(market),
				VenueId:  meta.VenueID,
			})
			if market == domain.MarketSpot {
				spotRouteBlocked[implementation] = true
			}
			continue
		}
		if meta.Environment != domain.EnvironmentBacktest && strings.TrimSpace(meta.CredentialInfo) == "" {
			issues = append(issues, &portfoliov1.PreflightIssue{
				Code:     "VENUE_CREDENTIAL_MISSING",
				Message:  "venue credential is missing",
				Exchange: int32(exchangeValue),
				Market:   int32(market),
				VenueId:  meta.VenueID,
			})
			if market == domain.MarketSpot {
				spotRouteBlocked[implementation] = true
			}
			continue
		}
		resolved = append(resolved, &portfoliov1.VenueEntry{
			VenueId:      meta.VenueID,
			UserId:       meta.UserID,
			PortfolioId:  meta.PortfolioID,
			Exchange:     int32(meta.Exchange),
			Market:       int32(meta.Market),
			Environment:  int32(meta.Environment),
			Status:       int32(domain.VenueStatusActive),
			MarginMode:   int32(meta.MarginMode),
			PositionMode: int32(meta.PositionMode),
		})
		resolvedVenueIDs[implementation] = meta.VenueID
		if market == domain.MarketSpot {
			spotRouteMeta[implementation] = meta
		}
	}
	for _, requirement := range spotRequirements {
		if spotRouteBlocked[requirement.Route] {
			continue
		}
		meta, ok := spotRouteMeta[requirement.Route]
		if !ok {
			decision := s.spotPreflightDecision(requirement.Route.Environment, spotAction)
			if !decision.Effective {
				venueID := s.spotCapabilityVenueID(ctx, req.GetPortfolioId(), requirement.Route)
				issues = append(issues, spotPreflightIssues(requirement, venueID, decision.Code, spotCapabilityMessage)...)
				spotRouteBlocked[requirement.Route] = true
				continue
			}
			meta, err = s.repo.ResolveVenueRouteMeta(ctx, req.GetPortfolioId(), requirement.Route.Exchange, requirement.Route.Market)
			if err != nil {
				if errors.Is(err, repository.ErrNotFound) {
					issues = append(issues, spotPreflightIssues(requirement, 0, "VENUE_MISSING", "active Spot venue is missing")...)
					spotRouteBlocked[requirement.Route] = true
					continue
				}
				return nil, mapRepoErr(err)
			}
			if meta.Environment != requirement.Route.Environment {
				issues = append(issues, spotPreflightIssues(requirement, meta.VenueID, "VENUE_ENVIRONMENT_MISMATCH", "Spot venue environment does not match portfolio environment")...)
				spotRouteBlocked[requirement.Route] = true
				continue
			}
			if meta.Environment != domain.EnvironmentBacktest && strings.TrimSpace(meta.CredentialInfo) == "" {
				issues = append(issues, spotPreflightIssues(requirement, meta.VenueID, "VENUE_CREDENTIAL_MISSING", "Spot venue credential is missing")...)
				spotRouteBlocked[requirement.Route] = true
				continue
			}
			resolved = append(resolved, &portfoliov1.VenueEntry{
				VenueId:      meta.VenueID,
				UserId:       meta.UserID,
				PortfolioId:  meta.PortfolioID,
				Exchange:     int32(meta.Exchange),
				Market:       int32(meta.Market),
				Environment:  int32(meta.Environment),
				Status:       int32(domain.VenueStatusActive),
				MarginMode:   int32(meta.MarginMode),
				PositionMode: int32(meta.PositionMode),
			})
			resolvedVenueIDs[requirement.Route] = meta.VenueID
			spotRouteMeta[requirement.Route] = meta
		}
		issues = append(issues, s.preflightSpotRoute(ctx, portfolio, requirement, meta, req.GetSessionId(), &spotRiskFacts)...)
	}
	modePreviews := make([]*portfoliov1.FuturesModePreview, 0)
	modeTargets, modeTargetIssue, modeTargetErr := s.resolveStrategyLeverageTargets(
		ctx, portfolio, req.GetRequiredSymbols(), modeRequirements, false,
	)
	if modeTargetErr != nil {
		return nil, mapRepoErr(modeTargetErr)
	}
	if modeTargetIssue != nil {
		issues = append(issues, modeTargetIssue)
	} else if len(modeTargets) > 0 {
		if environmentFromPortfolio(portfolio) == domain.EnvironmentBacktest {
			confirmedModes := simulatedRequiredFuturesModes(modeTargets)
			modePreviews = futuresModePreviews(modeTargets, confirmedModes, nil, true)
		} else {
			var preparationIssues []*portfoliov1.PreflightIssue
			for index := range modeTargets {
				if issue := s.prepareStrategyFuturesModeExchange(ctx, portfolio, &modeTargets[index]); issue != nil {
					issue.VenueId = modeTargets[index].meta.VenueID
					issue.RequiredValue = modeTargets[index].requiredPositionMode
					issue.Source = "adapter"
					preparationIssues = append(preparationIssues, issue)
					break
				}
			}
			if len(preparationIssues) > 0 {
				issues = append(issues, preparationIssues...)
				modePreviews = futuresModePreviews(modeTargets, confirmedFuturesModes{}, preparationIssues, false)
			} else {
				confirmedModes, modeIssues := s.confirmRequiredFuturesModes(ctx, modeTargets)
				issues = append(issues, modeIssues...)
				modePreviews = futuresModePreviews(modeTargets, confirmedModes, modeIssues, false)
			}
		}
	}
	leverageTargetCounts := make(map[string]int)
	for _, sym := range req.GetRequiredSymbols() {
		exchangeValue := domain.Exchange(sym.GetExchange())
		market := domain.Market(sym.GetMarket())
		if market != domain.MarketSpot && (sym.GetOrderTarget() || sym.GetEffectiveLeverage() > 0) {
			key := fmt.Sprintf("%d:%d:%s", exchangeValue, market, strings.ToUpper(strings.TrimSpace(sym.GetSymbol())))
			leverageTargetCounts[key]++
		}
	}
	leverageChecked := make(map[string]struct{})
	leveragePreviews := make([]*portfoliov1.FuturesLeveragePreview, 0)
	for _, sym := range req.GetRequiredSymbols() {
		exchangeValue, err := validateExchange(sym.GetExchange())
		if err != nil {
			return nil, err
		}
		market, err := validateMarket(sym.GetMarket())
		if err != nil {
			return nil, err
		}
		if market == domain.MarketSpot {
			continue
		}
		symbol := strings.ToUpper(strings.TrimSpace(sym.GetSymbol()))
		if symbol == "" {
			issues = append(issues, &portfoliov1.PreflightIssue{
				Code:     "symbol_rules_missing",
				Message:  "symbol is required for symbol rules preflight",
				Exchange: int32(exchangeValue),
				Market:   int32(market),
			})
			continue
		}
		if s.registry == nil {
			issues = append(issues, &portfoliov1.PreflightIssue{
				Code: "symbol_rules_missing", Message: "symbol rules registry is not configured",
				Exchange: int32(exchangeValue), Market: int32(market), Symbol: symbol,
				Source: "adapter", Retryable: true,
			})
			continue
		}
		implementation := adapter.ImplementationRoute{
			Exchange:    exchangeValue,
			Environment: environmentFromPortfolio(portfolio),
			Market:      market,
		}
		venueID := resolvedVenueIDs[implementation]
		if venueID == 0 {
			meta, resolveErr := s.repo.ResolveVenueRouteMeta(ctx, req.GetPortfolioId(), exchangeValue, market)
			if resolveErr != nil && !errors.Is(resolveErr, repository.ErrNotFound) {
				return nil, mapRepoErr(resolveErr)
			}
			if resolveErr != nil || meta.Environment != implementation.Environment {
				issues = append(issues, &portfoliov1.PreflightIssue{
					Code:     "symbol_rules_missing",
					Message:  "active venue route is unavailable for symbol rules",
					Exchange: int32(exchangeValue),
					Market:   int32(market),
					Symbol:   symbol,
				})
				continue
			}
			venueID = meta.VenueID
			resolvedVenueIDs[implementation] = venueID
		}
		route := implementation.Bind(venueID)
		reader, err := s.registry.SymbolRulesReader(route)
		if err != nil || reader == nil {
			issues = append(issues, &portfoliov1.PreflightIssue{
				Code: "symbol_rules_missing", Message: "symbol rules reader is unavailable",
				Exchange: int32(exchangeValue), Market: int32(market), Symbol: symbol,
				Source: "adapter", Retryable: true,
			})
			continue
		}
		rules, err := reader.ReadSymbolRules(ctx, adapter.SymbolRulesRequest{
			VenueID:     venueID,
			Exchange:    exchangeValue,
			Environment: environmentFromPortfolio(portfolio),
			Market:      market,
			Symbols:     []string{symbol},
		})
		if err != nil {
			issues = append(issues, &portfoliov1.PreflightIssue{
				Code: "symbol_rules_missing", Message: "symbol rules could not be read for requested symbol",
				Exchange: int32(exchangeValue), Market: int32(market), Symbol: symbol,
				Source: "adapter", Retryable: true,
			})
			continue
		}
		if !symbolRulesContain(rules, symbol) {
			issues = append(issues, &portfoliov1.PreflightIssue{
				Code:     "symbol_rules_missing",
				Message:  "symbol rules are missing for requested symbol",
				Exchange: int32(exchangeValue),
				Market:   int32(market),
				Symbol:   symbol,
			})
			continue
		}
		if sym.GetOrderTarget() || sym.GetEffectiveLeverage() > 0 {
			key := fmt.Sprintf("%d:%d:%s", exchangeValue, market, symbol)
			if _, ok := leverageChecked[key]; !ok {
				leverageChecked[key] = struct{}{}
				if leverageTargetCounts[key] > 1 {
					issues = append(issues, strategyIssue("DUPLICATE_LEVERAGE_TARGET", "Futures leverage target is duplicated", environmentFromPortfolio(portfolio), exchangeValue, market, symbol, false))
					continue
				}
				preview, issue, previewErr := s.previewStrategyFuturesLeverage(ctx, portfolio, sym)
				if previewErr != nil {
					return nil, mapRepoErr(previewErr)
				}
				leveragePreviews = append(leveragePreviews, preview)
				if issue != nil {
					issues = append(issues, issue)
				}
			}
		}
	}
	decoratePreflightIssues(issues, environmentFromPortfolio(portfolio))
	spotRiskSnapshots := make([]*portfoliov1.SpotRiskFactSnapshot, 0, len(spotRiskFacts))
	for _, record := range spotRiskFacts {
		spotRiskSnapshots = append(spotRiskSnapshots, toProtoSpotRiskFact(record))
	}
	return &portfoliov1.PreflightStrategySessionResponse{
		Ok:                      len(issues) == 0,
		Issues:                  issues,
		ResolvedVenues:          resolved,
		SpotRiskSnapshots:       spotRiskSnapshots,
		FuturesLeveragePreviews: leveragePreviews,
		FuturesModePreviews:     modePreviews,
	}, nil
}

func decoratePreflightIssues(issues []*portfoliov1.PreflightIssue, environment domain.Environment) {
	for _, issue := range issues {
		if issue == nil {
			continue
		}
		issue.Environment = int32(environment)
		if strings.TrimSpace(issue.Source) == "" {
			issue.Source = "preflight"
		}
	}
}

func spotCapabilityRejected(issues []*portfoliov1.PreflightIssue) bool {
	for _, issue := range issues {
		switch issue.GetCode() {
		case capability.CodeSpotCapabilityDisabled, capability.CodeSpotLiveRolloutGuard:
			return true
		}
	}
	return false
}

func parsePreflightLeverage(value float64) (int32, *portfoliov1.PreflightIssue) {
	if value <= 0 {
		return 0, nil
	}
	const maxInt32Value = float64(1<<31 - 1)
	if math.IsNaN(value) || math.IsInf(value, 0) || math.Trunc(value) != value || value > maxInt32Value {
		return 0, &portfoliov1.PreflightIssue{
			Code:    "INVALID_LEVERAGE",
			Message: "Leverage must be a positive whole number.",
		}
	}
	return int32(value), nil
}

func (s *PortfolioGRPCService) ensurePreflightFuturesLeverage(
	ctx context.Context,
	portfolio domain.Portfolio,
	exchangeValue domain.Exchange,
	market domain.Market,
	symbol string,
	leverage int32,
) *portfoliov1.PreflightIssue {
	if market != domain.MarketPerpetualFutures || environmentFromPortfolio(portfolio) == domain.EnvironmentBacktest {
		return nil
	}
	if s.registry == nil {
		return leverageIssue("LEVERAGE_QUERY_FAILED", exchangeValue, market, symbol, true, "Futures leverage registry is not configured.")
	}
	meta, err := s.repo.ResolveVenueRouteMeta(ctx, portfolio.PortfolioID, exchangeValue, market)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return &portfoliov1.PreflightIssue{
				Code:     "VENUE_MISSING",
				Message:  "active venue is missing",
				Exchange: int32(exchangeValue),
				Market:   int32(market),
				Symbol:   symbol,
			}
		}
		return leverageIssue("LEVERAGE_QUERY_FAILED", exchangeValue, market, symbol, true, "Failed to resolve futures venue before leverage check: %v", err)
	}
	if meta.Environment != environmentFromPortfolio(portfolio) {
		return &portfoliov1.PreflightIssue{
			Code:     "VENUE_ENVIRONMENT_MISMATCH",
			Message:  "venue environment does not match portfolio environment",
			Exchange: int32(exchangeValue),
			Market:   int32(market),
			Symbol:   symbol,
		}
	}
	if strings.TrimSpace(meta.CredentialInfo) == "" {
		return &portfoliov1.PreflightIssue{
			Code:     "VENUE_CREDENTIAL_MISSING",
			Message:  "venue credential is missing",
			Exchange: int32(exchangeValue),
			Market:   int32(market),
			Symbol:   symbol,
		}
	}
	route := adapter.Route{VenueID: meta.VenueID, Exchange: exchangeValue, Environment: meta.Environment, Market: market}
	validator, err := s.registry.CredentialValidator(route)
	if err != nil || validator == nil {
		return leverageIssueForError("LEVERAGE_QUERY_FAILED", exchangeValue, market, symbol, err, "Failed to prepare credential validation before leverage check: %v", err)
	}
	manager, err := s.registry.FuturesLeverageManager(route)
	if err != nil || manager == nil {
		return leverageIssueForError("LEVERAGE_QUERY_FAILED", exchangeValue, market, symbol, err, "Futures leverage manager is unavailable: %v", err)
	}
	portfolioID := meta.PortfolioID
	venue := domain.Venue{
		VenueID:        meta.VenueID,
		UserID:         meta.UserID,
		PortfolioID:    &portfolioID,
		Exchange:       meta.Exchange,
		Market:         meta.Market,
		Environment:    meta.Environment,
		Status:         domain.VenueStatusActive,
		APIKey:         meta.APIKey,
		CredentialInfo: meta.CredentialInfo,
		MarginMode:     meta.MarginMode,
		PositionMode:   meta.PositionMode,
	}
	parsed, err := s.parsedCredentialForVenue(ctx, venue, validator)
	if err != nil {
		return leverageIssueForError("LEVERAGE_QUERY_FAILED", exchangeValue, market, symbol, err, "Failed to validate futures credential before leverage check: %v", err)
	}
	req := adapter.FuturesLeverageRequest{
		UserID:      portfolio.UserID,
		PortfolioID: portfolio.PortfolioID,
		VenueID:     meta.VenueID,
		Exchange:    route.Exchange,
		Environment: route.Environment,
		Market:      route.Market,
		Symbol:      symbol,
		Leverage:    leverage,
		Credential:  parsed,
	}
	current, err := manager.GetFuturesLeverage(ctx, req)
	if err != nil {
		return leverageIssueForError("LEVERAGE_QUERY_FAILED", exchangeValue, market, symbol, err, "Failed to read %s leverage before session start: %v", symbol, err)
	}
	if current.Leverage == leverage {
		return nil
	}
	return nil
}

func leverageIssue(code string, exchangeValue domain.Exchange, market domain.Market, symbol string, retryable bool, format string, args ...any) *portfoliov1.PreflightIssue {
	message := format
	if len(args) > 0 {
		message = fmt.Sprintf(format, args...)
	}
	return &portfoliov1.PreflightIssue{
		Code: code, Message: message,
		Exchange: int32(exchangeValue), Market: int32(market), Symbol: symbol,
		Source: "adapter", Retryable: retryable,
	}
}

func leverageIssueForError(code string, exchangeValue domain.Exchange, market domain.Market, symbol string, err error, format string, args ...any) *portfoliov1.PreflightIssue {
	retryable := false
	var adapterErr adapter.Error
	if errors.As(err, &adapterErr) {
		retryable = adapterErr.Retryable
	} else if errors.Is(err, context.DeadlineExceeded) {
		retryable = true
	} else {
		switch status.Code(err) {
		case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted:
			retryable = true
		}
	}
	return leverageIssue(code, exchangeValue, market, symbol, retryable, format, args...)
}

func (s *PortfolioGRPCService) savePreflightFailedSession(
	ctx context.Context,
	req *portfoliov1.PreflightStrategySessionRequest,
	portfolio domain.Portfolio,
	issues []*portfoliov1.PreflightIssue,
) error {
	sessionID := strings.TrimSpace(req.GetSessionId())
	if sessionID == "" || len(issues) == 0 {
		return nil
	}
	firstIssue := issues[0]
	type preflightIssueDetail struct {
		Code        string `json:"code"`
		Message     string `json:"message"`
		Exchange    int32  `json:"exchange,omitempty"`
		Market      int32  `json:"market,omitempty"`
		Symbol      string `json:"symbol,omitempty"`
		VenueID     int64  `json:"venue_id,omitempty"`
		FilterType  string `json:"filter_type,omitempty"`
		Environment int32  `json:"environment"`
		Retryable   bool   `json:"retryable"`
		Source      string `json:"source"`
	}
	details := make([]preflightIssueDetail, 0, len(issues))
	for _, issue := range issues {
		details = append(details, preflightIssueDetail{
			Code:        issue.GetCode(),
			Message:     issue.GetMessage(),
			Exchange:    issue.GetExchange(),
			Market:      issue.GetMarket(),
			Symbol:      issue.GetSymbol(),
			VenueID:     issue.GetVenueId(),
			FilterType:  issue.GetFilterType(),
			Environment: issue.GetEnvironment(),
			Retryable:   issue.GetRetryable(),
			Source:      issue.GetSource(),
		})
	}
	detailJSON, err := json.Marshal(struct {
		Issues []preflightIssueDetail `json:"issues"`
	}{Issues: details})
	if err != nil {
		return status.Errorf(codes.Internal, "marshal preflight issues: %v", err)
	}
	now := time.Now().UTC()
	env := environmentFromPortfolio(portfolio)
	sess := domain.StrategySession{
		SessionID:       sessionID,
		PortfolioID:     req.GetPortfolioId(),
		UserID:          portfolio.UserID,
		StrategyID:      req.GetStrategyId(),
		Environment:     env,
		Status:          domain.SessionStatusPreflightFailed,
		Error:           firstIssue.GetMessage(),
		ErrorCode:       firstIssue.GetCode(),
		ErrorMessage:    firstIssue.GetMessage(),
		ErrorDetailJSON: string(detailJSON),
		CompletedAt:     &now,
	}
	if err := s.repo.SaveSession(ctx, sess); err != nil {
		return mapRepoErr(err)
	}
	return nil
}

func symbolRulesContain(rules adapter.SymbolRules, symbol string) bool {
	for _, rule := range rules.Symbols {
		if strings.EqualFold(strings.TrimSpace(rule.Symbol), symbol) {
			return true
		}
	}
	return false
}

func toProtoRegistryEntry(a domain.Portfolio) *portfoliov1.PortfolioRegistryEntry {
	env := environmentFromPortfolio(a)
	statusValue := a.Status
	if statusValue == 0 {
		statusValue = domain.PortfolioStatusActive
	}
	return &portfoliov1.PortfolioRegistryEntry{
		PortfolioId: a.PortfolioID,
		Name:        a.Name,
		Environment: int32(env),
		CreatedAt:   timestamppb.New(a.CreatedAt),
		UserId:      a.UserID,
		Description: a.Description,
		Status:      int32(statusValue),
	}
}

func toProtoVenue(v domain.Venue) *portfoliov1.VenueEntry {
	var portfolioID int64
	if v.PortfolioID != nil {
		portfolioID = *v.PortfolioID
	}
	out := &portfoliov1.VenueEntry{
		VenueId:               v.VenueID,
		UserId:                v.UserID,
		PortfolioId:           portfolioID,
		Exchange:              int32(v.Exchange),
		Market:                int32(v.Market),
		Environment:           int32(v.Environment),
		Status:                int32(v.Status),
		DisplayName:           v.DisplayName,
		Description:           v.Description,
		ApiKey:                v.APIKey,
		CredentialFingerprint: v.CredentialFingerprint,
		MarginMode:            int32(v.MarginMode),
		PositionMode:          int32(v.PositionMode),
		CreatedAt:             timestamppb.New(v.CreatedAt),
		UpdatedAt:             timestamppb.New(v.UpdatedAt),
		ArchivedReason:        v.ArchivedReason,
	}
	if v.LastUsedAt != nil {
		out.LastUsedAt = timestamppb.New(*v.LastUsedAt)
	}
	if v.ArchivedAt != nil {
		out.ArchivedAt = timestamppb.New(*v.ArchivedAt)
	}
	return out
}

func (s *PortfolioGRPCService) GetPortfolioSnapshot(ctx context.Context, req *portfoliov1.GetPortfolioSnapshotRequest) (*portfoliov1.GetPortfolioSnapshotResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	portfolioID := req.GetPortfolioId()
	if portfolioID == 0 {
		return nil, status.Error(codes.InvalidArgument, "portfolio_id is required")
	}
	portfolio, err := s.repo.GetPortfolio(ctx, portfolioID, req.GetUserId())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	requiredSymbols, err := requiredSnapshotSymbolsByRoute(portfolio, req.GetRequiredSymbols())
	if err != nil {
		return nil, err
	}
	snapshot, err := s.readPortfolioSnapshot(ctx, portfolio, requiredSymbols)
	if err != nil {
		return nil, err
	}
	snapshotProto, err := toProtoPortfolioSnapshot(snapshot)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "map Portfolio snapshot: %v", err)
	}
	return &portfoliov1.GetPortfolioSnapshotResponse{Snapshot: snapshotProto}, nil
}

func (s *PortfolioGRPCService) UpdatePortfolioWalletState(ctx context.Context, req *portfoliov1.UpdatePortfolioWalletStateRequest) (*portfoliov1.UpdatePortfolioWalletStateResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	portfolioID := req.GetPortfolioId()
	if portfolioID == 0 {
		return nil, status.Error(codes.InvalidArgument, "portfolio_id is required")
	}
	portfolio, err := s.repo.GetPortfolio(ctx, portfolioID, req.GetUserId())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	reason := domain.SnapshotReason(req.GetSnapshotReason())
	allowTerminalSession := reason == domain.SnapshotReasonStrategyEnd
	allowPendingSession := reason == domain.SnapshotReasonStrategyStart
	if err := s.requireActiveSessionForPortfolio(ctx, req.GetSessionId(), portfolioID, req.GetStrategyId(), portfolio.UserID, allowTerminalSession, allowPendingSession); err != nil {
		return nil, err
	}
	hasFutures := req.GetFutures() != nil
	hasSpot := req.GetSpot() != nil
	if !hasFutures && !hasSpot {
		return nil, status.Error(codes.InvalidArgument, "futures or spot wallet payload is required")
	}
	updatedAt := requestTimestampOrZero(req.GetSnapshotTime())
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	}
	localVenues, err := s.localVenueWalletSnapshotsFromWalletStateRequest(ctx, req, portfolio, updatedAt, hasFutures, hasSpot)
	if err != nil {
		return nil, err
	}
	localInfo := aggregateVenueWalletSnapshots(portfolio, localVenues, updatedAt)
	portfolioEnv := environmentFromPortfolio(portfolio)
	if portfolioEnv == domain.EnvironmentBacktest {
		if err := s.updateBacktestVenueWalletStates(ctx, portfolio, localInfo, hasFutures, hasSpot); err != nil {
			return nil, err
		}
	}
	snapshot, err := s.readPortfolioSnapshot(ctx, portfolio, nil)
	if err != nil {
		return nil, err
	}
	var exchangeCompareVenues []domain.VenueWalletSnapshot
	if portfolioEnv != domain.EnvironmentBacktest {
		exchangeVenues := venueWalletSnapshotsFromPortfolioSnapshot(snapshot, portfolio)
		exchangeCompareVenues, err = matchVenueWalletSnapshots(exchangeVenues, localVenues)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "merge exchange wallet lifecycle facts: %v", err)
		}
		if err := s.updateVenueWalletStatesFromSnapshots(ctx, portfolio, exchangeCompareVenues); err != nil {
			return nil, err
		}
	}
	portfolioInfo := onlineInfoFromPortfolioSnapshot(snapshot, portfolio)
	if hasFutures {
		merged, err := domain.MergeFuturesOrderCheckpoints(
			portfolioInfo.Futures.OrderCheckpoints,
			localInfo.Futures.OrderCheckpoints,
		)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "merge portfolio order lifecycle facts: %v", err)
		}
		portfolioInfo.Futures.OrderCheckpoints = merged
	}
	if err := s.repo.UpdatePortfolioState(ctx, portfolioInfo); err != nil {
		return nil, status.Errorf(codes.Unavailable, "update portfolio state: %v", err)
	}
	if reason > 0 {
		if err := s.repo.SaveSnapshot(ctx, portfolioID, reason, req.GetStrategyId(), req.GetSessionId(), requestTimestampOrZero(req.GetSnapshotTime())); err != nil {
			return nil, status.Errorf(codes.Unavailable, "save snapshot: %v", err)
		}
		if portfolioEnv != domain.EnvironmentBacktest {
			if reason == domain.SnapshotReasonPeriodicSample && hasSpot {
				if err := s.repairPeriodicSpotWallets(ctx, portfolio, localVenues, req.GetSessionId(), req.GetStrategyId(), updatedAt); err != nil {
					return nil, err
				}
			}
			s.reconciler.LaunchAsync(reconciliation.Task{
				Portfolio:      portfolio,
				Local:          localInfo,
				Exchange:       aggregateVenueWalletSnapshots(portfolio, exchangeCompareVenues, updatedAt),
				LocalVenues:    localVenues,
				ExchangeVenues: exchangeCompareVenues,
				SessionID:      req.GetSessionId(),
				StrategyID:     req.GetStrategyId(),
				SnapshotReason: reason,
				TriggerTime:    updatedAt,
			})
		}
	}
	wallet, err := toProtoPortfolioWalletState(portfolioInfo)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "map Portfolio wallet: %v", err)
	}
	return &portfoliov1.UpdatePortfolioWalletStateResponse{Wallet: wallet}, nil
}

func (s *PortfolioGRPCService) repairPeriodicSpotWallets(
	ctx context.Context,
	portfolio domain.Portfolio,
	localVenues []domain.VenueWalletSnapshot,
	sessionID string,
	strategyID int64,
	triggeredAt time.Time,
) error {
	if s.spotRepair == nil {
		return status.Error(codes.FailedPrecondition, "Spot repair coordinator is unavailable")
	}
	for _, venue := range localVenues {
		if venue.Market != domain.MarketSpot {
			continue
		}
		_, err := s.spotRepair.Reconcile(ctx, reconciliation.SpotRepairRequest{
			RunID: uuid.NewString(), PortfolioID: portfolio.PortfolioID, VenueID: venue.VenueID, UserID: portfolio.UserID,
			SessionID: strings.TrimSpace(sessionID), StrategyID: strategyID,
			Exchange: venue.Exchange, Environment: venue.Environment, Market: venue.Market,
			RepairSource: reconciliation.SpotRepairSourcePeriodic, TriggeredAt: triggeredAt,
		})
		if err != nil {
			return status.Errorf(codes.Unavailable, "periodic Spot repair failed: %v", err)
		}
	}
	return nil
}

func onlineInfoFromWalletStateRequest(req *portfoliov1.UpdatePortfolioWalletStateRequest, portfolio domain.Portfolio, updatedAt time.Time, hasFutures bool, hasSpot bool) (domain.OnlinePortfolioInfo, error) {
	info := domain.OnlinePortfolioInfo{
		PortfolioID:      req.GetPortfolioId(),
		Environment:      environmentFromPortfolio(portfolio),
		TotalValue:       req.GetTotalValue(),
		WalletBalance:    req.GetWalletBalance(),
		AvailableBalance: req.GetAvailableBalance(),
		UpdatedAt:        updatedAt,
	}
	if hasFutures {
		futures, err := fromProtoFuturesWallet(req.GetFutures())
		if err != nil {
			return domain.OnlinePortfolioInfo{}, err
		}
		info.Futures = futures
	}
	if hasSpot {
		spot, err := fromProtoSpotWallet(req.GetSpot())
		if err != nil {
			return domain.OnlinePortfolioInfo{}, err
		}
		info.Spot = spot
	}
	return info, nil
}

func (s *PortfolioGRPCService) localVenueWalletSnapshotsFromWalletStateRequest(
	ctx context.Context,
	req *portfoliov1.UpdatePortfolioWalletStateRequest,
	portfolio domain.Portfolio,
	updatedAt time.Time,
	hasFutures bool,
	hasSpot bool,
) ([]domain.VenueWalletSnapshot, error) {
	venues, err := s.repo.ListActivePortfolioVenues(ctx, portfolio.UserID, portfolio.PortfolioID)
	if err != nil {
		return nil, mapRepoErr(err)
	}
	if len(venues) == 0 {
		return nil, status.Error(codes.FailedPrecondition, "portfolio has no active venue")
	}
	base, err := onlineInfoFromWalletStateRequest(req, portfolio, updatedAt, hasFutures, hasSpot)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid Spot wallet: %v", err)
	}
	out := make([]domain.VenueWalletSnapshot, 0, len(venues))
	for _, venue := range venues {
		switch venue.Market {
		case domain.MarketPerpetualFutures, domain.MarketDeliveryFutures:
			if !hasFutures {
				continue
			}
			info := base
			info.Spot = domain.SpotWallet{}
			info = futuresOnlyBacktestVenueInfo(info)
			info, err = ensureBacktestVenueOnlineInfoDefaults(info, portfolio, venue)
			if err != nil {
				return nil, status.Errorf(codes.InvalidArgument, "invalid Futures venue wallet: %v", err)
			}
			out = append(out, domain.VenueWalletSnapshot{
				VenueID:     venue.VenueID,
				Exchange:    venue.Exchange,
				Environment: venue.Environment,
				Market:      venue.Market,
				Snapshot:    info,
			})
		case domain.MarketSpot:
			if !hasSpot {
				continue
			}
			info := base
			info.Futures = domain.FuturesWallet{}
			info, err = spotOnlyBacktestVenueInfo(info)
			if err != nil {
				return nil, status.Errorf(codes.InvalidArgument, "invalid Spot venue wallet: %v", err)
			}
			info, err = ensureBacktestVenueOnlineInfoDefaults(info, portfolio, venue)
			if err != nil {
				return nil, status.Errorf(codes.InvalidArgument, "invalid Spot venue wallet: %v", err)
			}
			out = append(out, domain.VenueWalletSnapshot{
				VenueID:     venue.VenueID,
				Exchange:    venue.Exchange,
				Environment: venue.Environment,
				Market:      venue.Market,
				Snapshot:    info,
			})
		}
	}
	if len(out) == 0 {
		return nil, status.Error(codes.FailedPrecondition, "portfolio has no active venue for wallet payload")
	}
	return out, nil
}

func venueWalletSnapshotsFromPortfolioSnapshot(snapshot adapter.PortfolioSnapshot, portfolio domain.Portfolio) []domain.VenueWalletSnapshot {
	sourceVenues := snapshot.VenueSnapshots
	if len(sourceVenues) == 0 && snapshot.VenueID != 0 {
		sourceVenues = []adapter.PortfolioSnapshot{snapshot}
	}
	out := make([]domain.VenueWalletSnapshot, 0, len(sourceVenues))
	for _, venueSnapshot := range sourceVenues {
		info := onlineInfoFromPortfolioSnapshot(venueSnapshot, portfolio)
		if venueSnapshot.VenueID != 0 {
			out = append(out, domain.VenueWalletSnapshot{
				VenueID:     venueSnapshot.VenueID,
				Exchange:    venueSnapshot.Exchange,
				Environment: venueSnapshot.Environment,
				Market:      venueSnapshot.Market,
				Snapshot:    info,
			})
		}
	}
	return out
}

func matchVenueWalletSnapshots(source []domain.VenueWalletSnapshot, wanted []domain.VenueWalletSnapshot) ([]domain.VenueWalletSnapshot, error) {
	wantedByID := make(map[int64]domain.VenueWalletSnapshot, len(wanted))
	for _, item := range wanted {
		wantedByID[item.VenueID] = item
	}
	out := make([]domain.VenueWalletSnapshot, 0, len(source))
	for _, item := range source {
		local, ok := wantedByID[item.VenueID]
		if !ok {
			continue
		}
		if item.Market == domain.MarketPerpetualFutures || item.Market == domain.MarketDeliveryFutures {
			merged, err := domain.MergeFuturesOrderCheckpoints(
				item.Snapshot.Futures.OrderCheckpoints,
				local.Snapshot.Futures.OrderCheckpoints,
			)
			if err != nil {
				return nil, err
			}
			item.Snapshot.Futures.OrderCheckpoints = merged
		}
		out = append(out, item)
	}
	return out, nil
}

func aggregateVenueWalletSnapshots(portfolio domain.Portfolio, venues []domain.VenueWalletSnapshot, updatedAt time.Time) domain.OnlinePortfolioInfo {
	var merged *domain.OnlinePortfolioInfo
	for _, venue := range venues {
		info := venue.Snapshot
		if venue.Market == domain.MarketPerpetualFutures || venue.Market == domain.MarketDeliveryFutures {
			info.Futures.Positions = stampPositionVenue(info.Futures.Positions, venue.VenueID)
		}
		merged = mergePortfolioOnlineInfo(merged, &info, portfolio)
	}
	if merged == nil {
		return domain.OnlinePortfolioInfo{
			PortfolioID: portfolio.PortfolioID,
			Environment: environmentFromPortfolio(portfolio),
			UpdatedAt:   updatedAt,
		}
	}
	if merged.UpdatedAt.IsZero() {
		merged.UpdatedAt = updatedAt
	}
	return *merged
}

func requiredSnapshotSymbolsByRoute(portfolio domain.Portfolio, required []*portfoliov1.RequiredSymbol) (map[adapter.ImplementationRoute][]string, error) {
	if len(required) == 0 {
		return nil, nil
	}
	out := make(map[adapter.ImplementationRoute][]string)
	seen := make(map[string]struct{})
	for _, sym := range required {
		exchangeValue, err := validateExchange(sym.GetExchange())
		if err != nil {
			return nil, err
		}
		market, err := validateMarket(sym.GetMarket())
		if err != nil {
			return nil, err
		}
		symbol := strings.ToUpper(strings.TrimSpace(sym.GetSymbol()))
		if symbol == "" {
			return nil, status.Error(codes.InvalidArgument, "required symbol is empty")
		}
		route := adapter.ImplementationRoute{
			Exchange:    exchangeValue,
			Environment: environmentFromPortfolio(portfolio),
			Market:      market,
		}
		key := fmt.Sprintf("%d:%d:%d:%s", route.Exchange, route.Environment, route.Market, symbol)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out[route] = append(out[route], symbol)
	}
	return out, nil
}

func (s *PortfolioGRPCService) readPortfolioSnapshot(ctx context.Context, portfolio domain.Portfolio, requiredSymbols map[adapter.ImplementationRoute][]string) (adapter.PortfolioSnapshot, error) {
	if environmentFromPortfolio(portfolio) == domain.EnvironmentBacktest {
		venues, err := s.repo.ListActivePortfolioVenues(ctx, portfolio.UserID, portfolio.PortfolioID)
		if err != nil {
			return adapter.PortfolioSnapshot{}, mapRepoErr(err)
		}
		if len(venues) == 0 {
			return emptyPortfolioSnapshot(portfolio), nil
		}
		snapshot := adapter.PortfolioSnapshot{
			UserID:      portfolio.UserID,
			PortfolioID: portfolio.PortfolioID,
			Environment: environmentFromPortfolio(portfolio),
			UpdatedAt:   time.Now().UTC(),
		}
		for _, venue := range venues {
			info, err := s.repo.GetVenueWalletState(ctx, venue.VenueID, portfolio.UserID)
			if err != nil {
				if errors.Is(err, repository.ErrNotFound) {
					return adapter.PortfolioSnapshot{}, status.Errorf(codes.FailedPrecondition, "backtest venue wallet state is missing for venue_id=%d", venue.VenueID)
				}
				return adapter.PortfolioSnapshot{}, status.Errorf(codes.Unavailable, "read backtest venue wallet state: %v", err)
			}
			info, err = ensureBacktestVenueOnlineInfoDefaults(info, portfolio, venue)
			if err != nil {
				return adapter.PortfolioSnapshot{}, status.Errorf(codes.Internal, "invalid backtest venue wallet: %v", err)
			}
			venueSnapshot, err := portfolioSnapshotFromOnlineInfoForVenue(info, portfolio, venue)
			if err != nil {
				return adapter.PortfolioSnapshot{}, status.Errorf(codes.Internal, "build backtest venue snapshot: %v", err)
			}
			if venue.Market == domain.MarketSpot && len(requiredSymbols[adapter.Route{
				VenueID: venue.VenueID, Exchange: venue.Exchange, Environment: venue.Environment, Market: venue.Market,
			}.Implementation()]) > 0 {
				route := adapter.Route{VenueID: venue.VenueID, Exchange: venue.Exchange, Environment: venue.Environment, Market: venue.Market}
				if err := s.attachSpotMetadataSnapshot(ctx, route, adapter.ParsedCredential{}, requiredSymbols[route.Implementation()], &venueSnapshot); err != nil {
					return adapter.PortfolioSnapshot{}, err
				}
			}
			snapshot.TotalValue += venueSnapshot.TotalValue
			snapshot.WalletBalance += venueSnapshot.WalletBalance
			snapshot.AvailableBalance += venueSnapshot.AvailableBalance
			snapshot.Balances = append(snapshot.Balances, venueSnapshot.Balances...)
			snapshot.Positions = append(snapshot.Positions, venueSnapshot.Positions...)
			snapshot.OnlineInfo = mergePortfolioOnlineInfo(snapshot.OnlineInfo, venueSnapshot.OnlineInfo, portfolio)
			if venueSnapshot.UpdatedAt.After(snapshot.UpdatedAt) {
				snapshot.UpdatedAt = venueSnapshot.UpdatedAt
			}
			snapshot.VenueSnapshots = append(snapshot.VenueSnapshots, venueSnapshot)
		}
		if snapshot.OnlineInfo == nil {
			info := domain.OnlinePortfolioInfo{
				PortfolioID: portfolio.PortfolioID,
				Environment: environmentFromPortfolio(portfolio),
				UpdatedAt:   snapshot.UpdatedAt,
			}
			snapshot.OnlineInfo = &info
		}
		return snapshot, nil
	}
	venues, err := s.repo.ListActivePortfolioVenues(ctx, portfolio.UserID, portfolio.PortfolioID)
	if err != nil {
		return adapter.PortfolioSnapshot{}, mapRepoErr(err)
	}
	if len(venues) == 0 {
		return emptyPortfolioSnapshot(portfolio), nil
	}
	if s.registry == nil {
		return adapter.PortfolioSnapshot{}, status.Error(codes.FailedPrecondition, "exchange capability registry is not configured")
	}

	out := adapter.PortfolioSnapshot{
		UserID:      portfolio.UserID,
		PortfolioID: portfolio.PortfolioID,
		Environment: portfolio.Environment,
		UpdatedAt:   time.Now().UTC(),
	}
	for _, venue := range venues {
		route := adapter.Route{VenueID: venue.VenueID, Exchange: venue.Exchange, Environment: venue.Environment, Market: venue.Market}
		validator, err := s.registry.CredentialValidator(route)
		if err != nil {
			return adapter.PortfolioSnapshot{}, status.Errorf(codes.FailedPrecondition, "credential validator: %v", err)
		}
		reader, err := s.registry.PortfolioSnapshotReader(route)
		if err != nil {
			return adapter.PortfolioSnapshot{}, status.Errorf(codes.FailedPrecondition, "portfolio snapshot reader: %v", err)
		}
		parsed, err := s.parsedCredentialForVenue(ctx, venue, validator)
		if err != nil {
			return adapter.PortfolioSnapshot{}, err
		}
		venueSnapshot, err := reader.ReadPortfolioSnapshot(ctx, adapter.PortfolioSnapshotRequest{
			UserID:       portfolio.UserID,
			PortfolioID:  portfolio.PortfolioID,
			VenueID:      venue.VenueID,
			Exchange:     venue.Exchange,
			Environment:  venue.Environment,
			Market:       venue.Market,
			MarginMode:   marginModeText(venue.MarginMode),
			PositionMode: positionModeText(venue.PositionMode),
			Credential:   parsed,
			Symbols:      requiredSymbols[route.Implementation()],
		})
		if err != nil {
			return adapter.PortfolioSnapshot{}, status.Errorf(codes.Unavailable, "read venue portfolio snapshot: %v", err)
		}
		if venue.Market == domain.MarketSpot && len(requiredSymbols[route.Implementation()]) > 0 {
			if err := s.attachSpotMetadataSnapshot(ctx, route, parsed, requiredSymbols[route.Implementation()], &venueSnapshot); err != nil {
				return adapter.PortfolioSnapshot{}, err
			}
		}
		if venueSnapshot.VenueID == 0 {
			venueSnapshot.VenueID = venue.VenueID
		}
		if venueSnapshot.PortfolioID == 0 {
			venueSnapshot.PortfolioID = portfolio.PortfolioID
		}
		if venueSnapshot.UserID == 0 {
			venueSnapshot.UserID = portfolio.UserID
		}
		if venueSnapshot.Exchange == 0 {
			venueSnapshot.Exchange = venue.Exchange
		}
		if venueSnapshot.Environment == 0 {
			venueSnapshot.Environment = venue.Environment
		}
		if venueSnapshot.Market == 0 {
			venueSnapshot.Market = venue.Market
		}
		if venue.Market == domain.MarketPerpetualFutures || venue.Market == domain.MarketDeliveryFutures {
			persisted, err := s.repo.GetVenueWalletState(ctx, venue.VenueID, portfolio.UserID)
			if err != nil && !errors.Is(err, repository.ErrNotFound) {
				return adapter.PortfolioSnapshot{}, status.Errorf(codes.Unavailable, "read persisted Futures lifecycle state: %v", err)
			}
			if err == nil {
				info := onlineInfoFromPortfolioSnapshot(venueSnapshot, portfolio)
				merged, mergeErr := domain.MergeFuturesOrderCheckpoints(
					info.Futures.OrderCheckpoints,
					persisted.Futures.OrderCheckpoints,
				)
				if mergeErr != nil {
					return adapter.PortfolioSnapshot{}, status.Errorf(codes.Internal, "merge persisted Futures lifecycle state: %v", mergeErr)
				}
				info.Futures.OrderCheckpoints = merged
				venueSnapshot.OnlineInfo = &info
			}
			venueSnapshot.Positions = append([]adapter.PositionEntry(nil), venueSnapshot.Positions...)
			for index := range venueSnapshot.Positions {
				venueSnapshot.Positions[index].VenueID = venue.VenueID
			}
			if venueSnapshot.OnlineInfo != nil {
				info := *venueSnapshot.OnlineInfo
				info.Futures.Positions = stampPositionVenue(info.Futures.Positions, venue.VenueID)
				venueSnapshot.OnlineInfo = &info
			}
		}
		out.TotalValue += venueSnapshot.TotalValue
		out.WalletBalance += venueSnapshot.WalletBalance
		out.AvailableBalance += venueSnapshot.AvailableBalance
		out.Balances = append(out.Balances, venueSnapshot.Balances...)
		out.Positions = append(out.Positions, venueSnapshot.Positions...)
		out.OnlineInfo = mergePortfolioOnlineInfo(out.OnlineInfo, venueSnapshot.OnlineInfo, portfolio)
		out.RawPayload = venueSnapshot.RawPayload
		if venueSnapshot.UpdatedAt.After(out.UpdatedAt) {
			out.UpdatedAt = venueSnapshot.UpdatedAt
		}
		out.VenueSnapshots = append(out.VenueSnapshots, venueSnapshot)
	}
	return out, nil
}

func (s *PortfolioGRPCService) attachSpotMetadataSnapshot(
	ctx context.Context,
	route adapter.Route,
	credential adapter.ParsedCredential,
	symbols []string,
	target *adapter.PortfolioSnapshot,
) error {
	if target == nil || len(symbols) == 0 {
		return nil
	}
	requested := normalizeUniqueSymbols(symbols)
	if len(target.SpotSymbols) > 0 {
		metadata, err := requiredSpotMetadataFromAttachedSnapshot(target.SpotSymbols, requested)
		if err != nil {
			return status.Errorf(codes.FailedPrecondition, "invalid attached Spot metadata snapshot: %v", err)
		}
		target.SpotSymbols = metadata
		return nil
	}
	if s.registry == nil {
		return status.Error(codes.FailedPrecondition, "Spot metadata registry is not configured")
	}
	reader, err := s.registry.SpotSymbolRulesSnapshotReader(route)
	if err != nil || reader == nil {
		return status.Errorf(codes.FailedPrecondition, "Spot metadata reader: %v", err)
	}
	snapshot, err := reader.ReadSpotSymbolRulesSnapshot(ctx, adapter.SpotSymbolRulesSnapshotRequest{
		VenueID: route.VenueID, Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
		Credential: credential, Symbols: requested,
	})
	if err != nil {
		return status.Errorf(codes.Unavailable, "read Spot metadata snapshot: %v", err)
	}
	metadata, err := spotMetadataFromRulesSnapshot(snapshot, requested)
	if err != nil {
		return status.Errorf(codes.FailedPrecondition, "invalid Spot metadata snapshot: %v", err)
	}
	target.SpotSymbols = metadata
	if route.Environment == domain.EnvironmentBacktest && target.SpotAccount == nil {
		target.SpotAccount = &adapter.SpotAccountCapability{CanTrade: true, AccountType: "SPOT", Permissions: []string{"SPOT"}}
	}
	return nil
}

func requiredSpotMetadataFromAttachedSnapshot(metadata []adapter.SpotSymbolMetadata, requested []string) ([]adapter.SpotSymbolMetadata, error) {
	bySymbol := make(map[string]adapter.SpotSymbolMetadata, len(metadata))
	for _, item := range metadata {
		symbol := strings.ToUpper(strings.TrimSpace(item.Symbol))
		if symbol == "" {
			return nil, fmt.Errorf("metadata contains an empty symbol")
		}
		if _, duplicate := bySymbol[symbol]; duplicate {
			return nil, fmt.Errorf("metadata contains duplicate symbol %s", symbol)
		}
		bySymbol[symbol] = item
	}
	ordered := make([]adapter.SpotSymbolMetadata, 0, len(requested))
	for _, symbol := range requested {
		item, ok := bySymbol[symbol]
		if !ok {
			return nil, fmt.Errorf("metadata omitted requested symbol %s", symbol)
		}
		if !strings.EqualFold(strings.TrimSpace(item.Symbol), symbol) {
			return nil, fmt.Errorf("metadata symbol identity mismatch for %s", symbol)
		}
		ordered = append(ordered, item)
	}
	return ordered, nil
}

func normalizeUniqueSymbols(symbols []string) []string {
	seen := make(map[string]struct{}, len(symbols))
	out := make([]string, 0, len(symbols))
	for _, symbol := range symbols {
		symbol = strings.ToUpper(strings.TrimSpace(symbol))
		if symbol == "" {
			continue
		}
		if _, ok := seen[symbol]; ok {
			continue
		}
		seen[symbol] = struct{}{}
		out = append(out, symbol)
	}
	sort.Strings(out)
	return out
}

func spotMetadataFromRulesSnapshot(snapshot adapter.SpotSymbolRulesSnapshot, symbols []string) ([]adapter.SpotSymbolMetadata, error) {
	metadata := make([]adapter.SpotSymbolMetadata, 0, len(symbols))
	for _, symbol := range normalizeUniqueSymbols(symbols) {
		rule, ok := snapshot.RulesBySymbol[symbol]
		if !ok || !strings.EqualFold(strings.TrimSpace(rule.Symbol), symbol) {
			return nil, fmt.Errorf("symbol %s is missing", symbol)
		}
		permissionSets := make([][]string, len(rule.PermissionSets))
		for index := range rule.PermissionSets {
			permissionSets[index] = append([]string(nil), rule.PermissionSets[index]...)
		}
		metadata = append(metadata, adapter.SpotSymbolMetadata{
			Symbol:              rule.Symbol,
			Status:              rule.Status,
			BaseAsset:           rule.BaseAsset,
			QuoteAsset:          rule.QuoteAsset,
			BaseAssetPrecision:  rule.BaseAssetPrecision,
			QuoteAssetPrecision: rule.QuoteAssetPrecision,
			SpotTradingAllowed:  rule.SpotTradingAllowed,
			PermissionSets:      permissionSets,
			OrderTypes:          append([]string(nil), rule.OrderTypes...),
			Filters:             append([]adapter.SymbolFilter(nil), rule.Filters...),
			SnapshotTime:        snapshot.ReadAt,
		})
	}
	return metadata, nil
}

func emptyPortfolioSnapshot(portfolio domain.Portfolio) adapter.PortfolioSnapshot {
	updatedAt := time.Now().UTC()
	info := domain.OnlinePortfolioInfo{
		PortfolioID: portfolio.PortfolioID,
		Environment: environmentFromPortfolio(portfolio),
		UpdatedAt:   updatedAt,
	}
	return adapter.PortfolioSnapshot{
		UserID:      portfolio.UserID,
		PortfolioID: portfolio.PortfolioID,
		Environment: environmentFromPortfolio(portfolio),
		UpdatedAt:   updatedAt,
		OnlineInfo:  &info,
	}
}

func (s *PortfolioGRPCService) ensureBacktestVenueWalletState(ctx context.Context, portfolio domain.Portfolio, venue domain.Venue) error {
	if environmentFromPortfolio(portfolio) != domain.EnvironmentBacktest || venue.Environment != domain.EnvironmentBacktest {
		return nil
	}
	info, err := defaultBacktestVenueOnlineInfo(portfolio, venue)
	if err != nil {
		return err
	}
	return s.upsertBacktestVenueWalletState(ctx, portfolio, venue, info)
}

func (s *PortfolioGRPCService) upsertBacktestVenueWalletState(ctx context.Context, portfolio domain.Portfolio, venue domain.Venue, info domain.OnlinePortfolioInfo) error {
	if environmentFromPortfolio(portfolio) != domain.EnvironmentBacktest || venue.Environment != domain.EnvironmentBacktest {
		return nil
	}
	var err error
	info, err = ensureBacktestVenueOnlineInfoDefaults(info, portfolio, venue)
	if err != nil {
		return err
	}
	return s.repo.UpsertVenueWalletState(ctx, venue, info)
}

func (s *PortfolioGRPCService) attachBacktestVenueWalletState(ctx context.Context, portfolio domain.Portfolio, venue domain.Venue) error {
	if environmentFromPortfolio(portfolio) != domain.EnvironmentBacktest || venue.Environment != domain.EnvironmentBacktest {
		return nil
	}
	info, err := s.repo.GetVenueWalletState(ctx, venue.VenueID, portfolio.UserID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return s.ensureBacktestVenueWalletState(ctx, portfolio, venue)
		}
		return err
	}
	info.PortfolioID = portfolio.PortfolioID
	info, err = ensureBacktestVenueOnlineInfoDefaults(info, portfolio, venue)
	if err != nil {
		return err
	}
	return s.repo.UpsertVenueWalletState(ctx, venue, info)
}

func backtestVenueOnlineInfoFromCreateRequest(req *portfoliov1.CreateVenueRequest, portfolio domain.Portfolio, venue domain.Venue) (domain.OnlinePortfolioInfo, error) {
	info := domain.OnlinePortfolioInfo{
		PortfolioID:      portfolio.PortfolioID,
		Environment:      venue.Environment,
		TotalValue:       req.GetTotalValue(),
		WalletBalance:    req.GetWalletBalance(),
		AvailableBalance: req.GetAvailableBalance(),
		UpdatedAt:        time.Now().UTC(),
	}
	switch venue.Market {
	case domain.MarketPerpetualFutures, domain.MarketDeliveryFutures:
		if f := req.GetFutures(); f != nil {
			futures, err := fromProtoFuturesWallet(f)
			if err != nil {
				return domain.OnlinePortfolioInfo{}, err
			}
			info.Futures = futures
		}
	case domain.MarketSpot:
		if sp := req.GetSpot(); sp != nil {
			spot, err := fromProtoSpotWallet(sp)
			if err != nil {
				return domain.OnlinePortfolioInfo{}, err
			}
			info.Spot = spot
		}
	}
	return ensureBacktestVenueOnlineInfoDefaults(info, portfolio, venue)
}

func (s *PortfolioGRPCService) updateBacktestVenueWalletStates(ctx context.Context, portfolio domain.Portfolio, info domain.OnlinePortfolioInfo, hasFutures bool, hasSpot bool) error {
	venues, err := s.repo.ListActivePortfolioVenues(ctx, portfolio.UserID, portfolio.PortfolioID)
	if err != nil {
		return mapRepoErr(err)
	}
	if len(venues) == 0 {
		return status.Error(codes.FailedPrecondition, "portfolio has no active venue")
	}
	wrote := false
	for _, venue := range venues {
		if venue.Environment != domain.EnvironmentBacktest {
			continue
		}
		switch venue.Market {
		case domain.MarketPerpetualFutures, domain.MarketDeliveryFutures:
			if hasFutures || (!hasFutures && !hasSpot) {
				venueInfo := info
				venueInfo.Spot = domain.SpotWallet{}
				if hasFutures {
					venueInfo = futuresOnlyBacktestVenueInfo(venueInfo)
				}
				venueInfo, err = ensureBacktestVenueOnlineInfoDefaults(venueInfo, portfolio, venue)
				if err != nil {
					return status.Errorf(codes.InvalidArgument, "invalid Futures venue wallet: %v", err)
				}
				if err := s.repo.UpsertVenueWalletState(ctx, venue, venueInfo); err != nil {
					return status.Errorf(codes.Unavailable, "update backtest venue wallet state: %v", err)
				}
				wrote = true
			}
		case domain.MarketSpot:
			if hasSpot {
				venueInfo := info
				venueInfo.Futures = domain.FuturesWallet{}
				venueInfo, err = spotOnlyBacktestVenueInfo(venueInfo)
				if err != nil {
					return status.Errorf(codes.InvalidArgument, "invalid Spot venue wallet: %v", err)
				}
				venueInfo, err = ensureBacktestVenueOnlineInfoDefaults(venueInfo, portfolio, venue)
				if err != nil {
					return status.Errorf(codes.InvalidArgument, "invalid Spot venue wallet: %v", err)
				}
				if err := s.repo.UpsertVenueWalletState(ctx, venue, venueInfo); err != nil {
					return status.Errorf(codes.Unavailable, "update backtest venue wallet state: %v", err)
				}
				wrote = true
			}
		}
	}
	if !wrote {
		return status.Error(codes.FailedPrecondition, "portfolio has no active venue for wallet payload")
	}
	return nil
}

func (s *PortfolioGRPCService) updateVenueWalletStatesFromSnapshots(ctx context.Context, portfolio domain.Portfolio, snapshots []domain.VenueWalletSnapshot) error {
	if len(snapshots) == 0 {
		return nil
	}
	venues, err := s.repo.ListActivePortfolioVenues(ctx, portfolio.UserID, portfolio.PortfolioID)
	if err != nil {
		return mapRepoErr(err)
	}
	byID := make(map[int64]domain.Venue, len(venues))
	for _, venue := range venues {
		byID[venue.VenueID] = venue
	}
	for _, snapshot := range snapshots {
		venue, ok := byID[snapshot.VenueID]
		if !ok {
			continue
		}
		info, err := ensureBacktestVenueOnlineInfoDefaults(snapshot.Snapshot, portfolio, venue)
		if err != nil {
			return status.Errorf(codes.Internal, "invalid venue wallet snapshot: %v", err)
		}
		if err := s.repo.UpsertVenueWalletState(ctx, venue, info); err != nil {
			return status.Errorf(codes.Unavailable, "update venue wallet state: %v", err)
		}
	}
	return nil
}

func futuresOnlyBacktestVenueInfo(info domain.OnlinePortfolioInfo) domain.OnlinePortfolioInfo {
	value := futuresWalletBootstrapValue(info.Futures)
	info.TotalValue = value
	info.WalletBalance = value
	info.AvailableBalance = value
	if info.Futures.WalletBalance != 0 {
		info.WalletBalance = info.Futures.WalletBalance
	}
	if info.Futures.AvailableBalance != 0 {
		info.AvailableBalance = info.Futures.AvailableBalance
	}
	return info
}

func spotOnlyBacktestVenueInfo(info domain.OnlinePortfolioInfo) (domain.OnlinePortfolioInfo, error) {
	value, err := spotWalletBootstrapValue(info.Spot)
	if err != nil {
		return domain.OnlinePortfolioInfo{}, err
	}
	available, _, _, err := spotUSDTBalance(info.Spot)
	if err != nil {
		return domain.OnlinePortfolioInfo{}, err
	}
	info.TotalValue = value
	info.WalletBalance = value
	info.AvailableBalance = available
	return info, nil
}

func futuresWalletBootstrapValue(f domain.FuturesWallet) float64 {
	if f.MarginBalance != 0 {
		return f.MarginBalance
	}
	if f.WalletBalance != 0 {
		return f.WalletBalance
	}
	if f.InitialBalance != 0 {
		return f.InitialBalance
	}
	var total float64
	for _, p := range f.Positions {
		total += p.InitialBalance
	}
	return total
}

func spotWalletBootstrapValue(s domain.SpotWallet) (float64, error) {
	if err := s.Validate(); err != nil {
		return 0, fmt.Errorf("invalid canonical Spot wallet: %w", err)
	}
	total := new(big.Rat)
	for _, asset := range s.Assets {
		free, _ := domain.ParseSpotDecimal(asset.FreeDecimal)
		locked, _ := domain.ParseSpotDecimal(asset.LockedDecimal)
		quantity := new(big.Rat).Add(free, locked)
		if asset.Asset == "USDT" {
			total.Add(total, quantity)
			continue
		}
		priceDecimal := asset.AvgEntryPriceDecimal
		if asset.PriceDecimal != nil {
			priceDecimal = *asset.PriceDecimal
		}
		if priceDecimal != "" {
			price, _ := domain.ParseSpotDecimal(priceDecimal)
			total.Add(total, new(big.Rat).Mul(quantity, price))
		}
	}
	display, _ := total.Float64()
	if math.IsInf(display, 0) || math.IsNaN(display) {
		return 0, fmt.Errorf("Spot wallet value cannot be displayed")
	}
	return display, nil
}

func spotUSDTBalance(wallet domain.SpotWallet) (float64, float64, bool, error) {
	if err := wallet.Validate(); err != nil {
		return 0, 0, false, fmt.Errorf("invalid canonical Spot wallet: %w", err)
	}
	for _, asset := range wallet.Assets {
		if asset.Asset == "USDT" {
			free, err := spotDecimalDisplay(asset.FreeDecimal)
			if err != nil {
				return 0, 0, false, err
			}
			locked, err := spotDecimalDisplay(asset.LockedDecimal)
			if err != nil {
				return 0, 0, false, err
			}
			return free, locked, true, nil
		}
	}
	return 0, 0, false, nil
}

func spotDecimalDisplay(raw string) (float64, error) {
	value, err := domain.ParseSpotDecimal(raw)
	if err != nil {
		return 0, err
	}
	display, _ := value.Float64()
	if math.IsInf(display, 0) || math.IsNaN(display) {
		return 0, fmt.Errorf("exact Spot decimal cannot be displayed")
	}
	return display, nil
}

func defaultBacktestVenueOnlineInfo(portfolio domain.Portfolio, venue domain.Venue) (domain.OnlinePortfolioInfo, error) {
	info := domain.OnlinePortfolioInfo{
		PortfolioID:      portfolio.PortfolioID,
		Environment:      venue.Environment,
		TotalValue:       0,
		WalletBalance:    0,
		AvailableBalance: 0,
		UpdatedAt:        time.Now().UTC(),
	}
	switch venue.Market {
	case domain.MarketPerpetualFutures, domain.MarketDeliveryFutures:
		info.Futures = domain.FuturesWallet{
			MarginMode:   marginModeText(venue.MarginMode),
			PositionMode: positionModeText(venue.PositionMode),
		}
	}
	return ensureBacktestVenueOnlineInfoDefaults(info, portfolio, venue)
}

func ensureBacktestVenueOnlineInfoDefaults(info domain.OnlinePortfolioInfo, portfolio domain.Portfolio, venue domain.Venue) (domain.OnlinePortfolioInfo, error) {
	if venue.PortfolioID != nil {
		info.PortfolioID = *venue.PortfolioID
	} else {
		info.PortfolioID = portfolio.PortfolioID
	}
	info.Environment = venue.Environment
	if info.UpdatedAt.IsZero() {
		info.UpdatedAt = time.Now().UTC()
	}
	switch venue.Market {
	case domain.MarketPerpetualFutures, domain.MarketDeliveryFutures:
		if info.Futures.MarginMode == "" {
			info.Futures.MarginMode = marginModeText(venue.MarginMode)
		}
		if info.Futures.MarginMode == "" {
			info.Futures.MarginMode = portfolio.MarginMode
		}
		if info.Futures.MarginMode == "" {
			info.Futures.MarginMode = "cross"
		}
		if info.Futures.PositionMode == "" {
			info.Futures.PositionMode = positionModeText(venue.PositionMode)
		}
		if info.Futures.PositionMode == "" {
			info.Futures.PositionMode = portfolio.PositionMode
		}
		if info.Futures.PositionMode == "" {
			info.Futures.PositionMode = "one_way"
		}
		if info.Futures.WalletBalance == 0 && info.WalletBalance != 0 {
			info.Futures.WalletBalance = info.WalletBalance
		}
		if info.Futures.AvailableBalance == 0 && info.AvailableBalance != 0 {
			info.Futures.AvailableBalance = info.AvailableBalance
		}
		if info.Futures.UnrealizedPnl == 0 && info.Futures.TotalUnrealizedPnl != 0 {
			info.Futures.UnrealizedPnl = info.Futures.TotalUnrealizedPnl
		}
		if info.Futures.MarginBalance == 0 {
			info.Futures.MarginBalance = info.Futures.WalletBalance + info.Futures.UnrealizedPnl
		}
		if info.Futures.TotalMarginBalance == 0 {
			info.Futures.TotalMarginBalance = info.Futures.MarginBalance
		}
		if info.WalletBalance == 0 && info.Futures.WalletBalance != 0 {
			info.WalletBalance = info.Futures.WalletBalance
		}
		if info.AvailableBalance == 0 && info.Futures.AvailableBalance != 0 {
			info.AvailableBalance = info.Futures.AvailableBalance
		}
		if info.TotalValue == 0 && info.Futures.MarginBalance != 0 {
			info.TotalValue = info.Futures.MarginBalance
		}
	case domain.MarketSpot:
		available, locked, _, err := spotUSDTBalance(info.Spot)
		if err != nil {
			return domain.OnlinePortfolioInfo{}, err
		}
		walletBalance := available + locked
		if info.WalletBalance == 0 && walletBalance != 0 {
			info.WalletBalance = walletBalance
		}
		if info.AvailableBalance == 0 && available != 0 {
			info.AvailableBalance = available
		}
		if info.TotalValue == 0 && walletBalance != 0 {
			info.TotalValue = walletBalance
		}
	}
	return info, nil
}

func (s *PortfolioGRPCService) parsedCredentialForVenue(ctx context.Context, venue domain.Venue, validator adapter.CredentialValidator) (adapter.ParsedCredential, error) {
	if venue.Environment == domain.EnvironmentBacktest {
		return adapter.ParsedCredential{Exchange: venue.Exchange, Environment: venue.Environment}, nil
	}
	if s.creds == nil {
		return adapter.ParsedCredential{}, status.Error(codes.FailedPrecondition, "credential manager is not configured")
	}
	if strings.TrimSpace(venue.CredentialInfo) == "" {
		return adapter.ParsedCredential{}, status.Error(codes.FailedPrecondition, "venue credential is missing")
	}
	credentialJSON, err := s.creds.Decrypt(venue.CredentialInfo)
	if err != nil {
		return adapter.ParsedCredential{}, status.Errorf(codes.FailedPrecondition, "decrypt venue credential: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(credentialJSON), &payload); err != nil {
		return adapter.ParsedCredential{}, status.Errorf(codes.FailedPrecondition, "invalid venue credential json: %v", err)
	}
	payload["api_key"] = venue.APIKey
	raw, err := json.Marshal(payload)
	if err != nil {
		return adapter.ParsedCredential{}, status.Errorf(codes.FailedPrecondition, "marshal venue credential json: %v", err)
	}
	parsed, err := validator.ValidateCredential(ctx, raw)
	if err != nil {
		return adapter.ParsedCredential{}, status.Errorf(codes.FailedPrecondition, "validate venue credential: %v", err)
	}
	if parsed.Exchange == 0 {
		parsed.Exchange = venue.Exchange
	}
	if parsed.Environment == 0 {
		parsed.Environment = venue.Environment
	}
	return parsed, nil
}

func portfolioSnapshotFromOnlineInfo(info domain.OnlinePortfolioInfo, portfolio domain.Portfolio) adapter.PortfolioSnapshot {
	if info.UpdatedAt.IsZero() {
		info.UpdatedAt = time.Now().UTC()
	}
	snapshot := adapter.PortfolioSnapshot{
		UserID:           portfolio.UserID,
		PortfolioID:      portfolio.PortfolioID,
		Environment:      portfolio.Environment,
		TotalValue:       info.TotalValue,
		WalletBalance:    info.WalletBalance,
		AvailableBalance: info.AvailableBalance,
		Balances: []adapter.BalanceEntry{
			{
				Asset:            "USDT",
				WalletBalance:    info.WalletBalance,
				AvailableBalance: info.AvailableBalance,
				ValueUSDT:        info.WalletBalance,
			},
		},
		OnlineInfo: &info,
		UpdatedAt:  info.UpdatedAt,
	}
	for _, position := range info.Futures.Positions {
		snapshot.Positions = append(snapshot.Positions, adapter.PositionEntry{
			VenueID:          position.VenueID,
			Symbol:           position.Symbol,
			PositionSide:     position.PositionSide,
			SignedQtyDecimal: position.SignedQtyDecimal,
			Qty:              position.PositionQty,
			EntryPrice:       position.EntryPrice,
			MarkPrice:        position.MarkPrice,
			UnrealizedPnl:    position.UnrealizedPnl,
			LiquidationPrice: position.LiquidationPrice,
		})
	}
	return snapshot
}

func portfolioSnapshotFromOnlineInfoForVenue(info domain.OnlinePortfolioInfo, portfolio domain.Portfolio, venue domain.Venue) (adapter.PortfolioSnapshot, error) {
	switch venue.Market {
	case domain.MarketSpot:
		return spotPortfolioSnapshotFromOnlineInfoForVenue(info, portfolio, venue)
	case domain.MarketPerpetualFutures, domain.MarketDeliveryFutures:
		return futuresPortfolioSnapshotFromOnlineInfoForVenue(info, portfolio, venue), nil
	}
	snapshot := portfolioSnapshotFromOnlineInfo(info, portfolio)
	snapshot.VenueID = venue.VenueID
	snapshot.Exchange = venue.Exchange
	snapshot.Environment = venue.Environment
	snapshot.Market = venue.Market
	snapshot.VenueSnapshots = nil
	return snapshot, nil
}

func futuresPortfolioSnapshotFromOnlineInfoForVenue(info domain.OnlinePortfolioInfo, portfolio domain.Portfolio, venue domain.Venue) adapter.PortfolioSnapshot {
	if info.UpdatedAt.IsZero() {
		info.UpdatedAt = time.Now().UTC()
	}
	futures := info.Futures
	futures.Positions = stampPositionVenue(futures.Positions, venue.VenueID)
	if futures.MarginMode == "" {
		futures.MarginMode = marginModeText(venue.MarginMode)
	}
	if futures.PositionMode == "" {
		futures.PositionMode = positionModeText(venue.PositionMode)
	}
	walletBalance := futures.WalletBalance
	availableBalance := futures.AvailableBalance
	marginBalance := futures.MarginBalance
	if marginBalance == 0 {
		marginBalance = futures.TotalMarginBalance
	}
	if marginBalance == 0 {
		marginBalance = walletBalance + futures.UnrealizedPnl
	}
	totalValue := marginBalance
	if totalValue == 0 {
		totalValue = walletBalance
	}
	venueInfo := domain.OnlinePortfolioInfo{
		PortfolioID:      portfolio.PortfolioID,
		Environment:      venue.Environment,
		Futures:          futures,
		TotalValue:       totalValue,
		WalletBalance:    walletBalance,
		AvailableBalance: availableBalance,
		UpdatedAt:        info.UpdatedAt,
	}
	snapshot := adapter.PortfolioSnapshot{
		UserID:           portfolio.UserID,
		PortfolioID:      portfolio.PortfolioID,
		VenueID:          venue.VenueID,
		Exchange:         venue.Exchange,
		Environment:      venue.Environment,
		Market:           venue.Market,
		TotalValue:       totalValue,
		WalletBalance:    walletBalance,
		AvailableBalance: availableBalance,
		Balances: []adapter.BalanceEntry{
			{
				Asset:            "USDT",
				WalletBalance:    walletBalance,
				AvailableBalance: availableBalance,
				ValueUSDT:        walletBalance,
			},
		},
		OnlineInfo: &venueInfo,
		UpdatedAt:  info.UpdatedAt,
	}
	for _, position := range futures.Positions {
		snapshot.Positions = append(snapshot.Positions, adapter.PositionEntry{
			VenueID:          venue.VenueID,
			Symbol:           position.Symbol,
			PositionSide:     position.PositionSide,
			SignedQtyDecimal: position.SignedQtyDecimal,
			Qty:              position.PositionQty,
			EntryPrice:       position.EntryPrice,
			MarkPrice:        position.MarkPrice,
			UnrealizedPnl:    position.UnrealizedPnl,
			LiquidationPrice: position.LiquidationPrice,
		})
	}
	return snapshot
}

func spotPortfolioSnapshotFromOnlineInfoForVenue(info domain.OnlinePortfolioInfo, portfolio domain.Portfolio, venue domain.Venue) (adapter.PortfolioSnapshot, error) {
	if info.UpdatedAt.IsZero() {
		info.UpdatedAt = time.Now().UTC()
	}
	spot := info.Spot
	if err := spot.Validate(); err != nil {
		return adapter.PortfolioSnapshot{}, fmt.Errorf("invalid canonical Spot wallet: %w", err)
	}
	walletBalance := 0.0
	availableBalance := 0.0
	totalValue := 0.0
	balances := make([]adapter.BalanceEntry, 0, len(spot.Assets)+1)
	for _, asset := range spot.Assets {
		freeRat, _ := domain.ParseSpotDecimal(asset.FreeDecimal)
		lockedRat, _ := domain.ParseSpotDecimal(asset.LockedDecimal)
		walletRat := new(big.Rat).Add(freeRat, lockedRat)
		free, _ := freeRat.Float64()
		locked, _ := lockedRat.Float64()
		assetWalletBalance, _ := walletRat.Float64()
		if math.IsInf(free, 0) || math.IsInf(locked, 0) || math.IsInf(assetWalletBalance, 0) {
			return adapter.PortfolioSnapshot{}, fmt.Errorf("Spot asset %s cannot be displayed", asset.Asset)
		}
		valueUSDT := 0.0
		if asset.Asset == "USDT" {
			walletBalance = assetWalletBalance
			availableBalance = free
			valueUSDT = assetWalletBalance
		} else {
			priceDecimal := asset.AvgEntryPriceDecimal
			if asset.PriceDecimal != nil {
				priceDecimal = *asset.PriceDecimal
			}
			if priceDecimal != "" {
				price, _ := domain.ParseSpotDecimal(priceDecimal)
				valueRat := new(big.Rat).Mul(walletRat, price)
				valueUSDT, _ = valueRat.Float64()
				if math.IsInf(valueUSDT, 0) {
					return adapter.PortfolioSnapshot{}, fmt.Errorf("Spot asset %s value cannot be displayed", asset.Asset)
				}
			}
		}
		totalValue += valueUSDT
		walletDecimal, err := finiteSpotDecimalText(walletRat)
		if err != nil {
			return adapter.PortfolioSnapshot{}, fmt.Errorf("Spot asset %s wallet balance: %w", asset.Asset, err)
		}
		balances = append(balances, adapter.BalanceEntry{
			Asset:            asset.Asset,
			WalletBalance:    assetWalletBalance,
			AvailableBalance: free,
			Locked:           locked,
			ValueUSDT:        valueUSDT,
			AvailableDecimal: asset.FreeDecimal,
			LockedDecimal:    asset.LockedDecimal,
			WalletDecimal:    walletDecimal,
		})
	}
	venueInfo := domain.OnlinePortfolioInfo{
		PortfolioID:      portfolio.PortfolioID,
		Environment:      venue.Environment,
		Spot:             spot,
		TotalValue:       totalValue,
		WalletBalance:    walletBalance,
		AvailableBalance: availableBalance,
		UpdatedAt:        info.UpdatedAt,
	}
	return adapter.PortfolioSnapshot{
		UserID:           portfolio.UserID,
		PortfolioID:      portfolio.PortfolioID,
		VenueID:          venue.VenueID,
		Exchange:         venue.Exchange,
		Environment:      venue.Environment,
		Market:           venue.Market,
		TotalValue:       totalValue,
		WalletBalance:    walletBalance,
		AvailableBalance: availableBalance,
		Balances:         balances,
		OnlineInfo:       &venueInfo,
		UpdatedAt:        info.UpdatedAt,
	}, nil
}

func finiteSpotDecimalText(value *big.Rat) (string, error) {
	for scale := 0; scale <= 18; scale++ {
		candidate := value.FloatString(scale)
		parsed, ok := new(big.Rat).SetString(candidate)
		if ok && parsed.Cmp(value) == 0 {
			if strings.Contains(candidate, ".") {
				candidate = strings.TrimRight(strings.TrimRight(candidate, "0"), ".")
			}
			if candidate == "" {
				candidate = "0"
			}
			return candidate, nil
		}
	}
	return "", fmt.Errorf("exact value exceeds 18 decimal places")
}

func onlineInfoFromPortfolioSnapshot(snapshot adapter.PortfolioSnapshot, portfolio domain.Portfolio) domain.OnlinePortfolioInfo {
	if snapshot.OnlineInfo != nil {
		info := *snapshot.OnlineInfo
		if snapshot.VenueID > 0 && (snapshot.Market == domain.MarketPerpetualFutures || snapshot.Market == domain.MarketDeliveryFutures) {
			info.Futures.Positions = stampPositionVenue(info.Futures.Positions, snapshot.VenueID)
		}
		info.PortfolioID = portfolio.PortfolioID
		info.Environment = environmentFromPortfolio(portfolio)
		if info.UpdatedAt.IsZero() {
			info.UpdatedAt = snapshot.UpdatedAt
		}
		return info
	}
	futures := domain.FuturesWallet{
		MarginMode:       portfolio.MarginMode,
		PositionMode:     portfolio.PositionMode,
		WalletBalance:    snapshot.WalletBalance,
		AvailableBalance: snapshot.AvailableBalance,
		MarginBalance:    snapshot.WalletBalance,
	}
	for _, position := range snapshot.Positions {
		venueID := position.VenueID
		if snapshot.VenueID > 0 {
			venueID = snapshot.VenueID
		}
		futures.Positions = append(futures.Positions, domain.FuturesPosition{
			VenueID:          venueID,
			Symbol:           position.Symbol,
			PositionSide:     position.PositionSide,
			SignedQtyDecimal: position.SignedQtyDecimal,
			PositionQty:      position.Qty,
			Qty:              position.Qty,
			EntryPrice:       position.EntryPrice,
			MarkPrice:        position.MarkPrice,
			UnrealizedPnl:    position.UnrealizedPnl,
			LiquidationPrice: position.LiquidationPrice,
		})
	}
	return domain.OnlinePortfolioInfo{
		PortfolioID:      portfolio.PortfolioID,
		Environment:      environmentFromPortfolio(portfolio),
		Futures:          futures,
		TotalValue:       snapshot.TotalValue,
		WalletBalance:    snapshot.WalletBalance,
		AvailableBalance: snapshot.AvailableBalance,
		UpdatedAt:        snapshot.UpdatedAt,
	}
}

func stampPositionVenue(positions []domain.FuturesPosition, venueID int64) []domain.FuturesPosition {
	stamped := append([]domain.FuturesPosition(nil), positions...)
	for index := range stamped {
		stamped[index].VenueID = venueID
	}
	return stamped
}

func mergePortfolioOnlineInfo(current *domain.OnlinePortfolioInfo, next *domain.OnlinePortfolioInfo, portfolio domain.Portfolio) *domain.OnlinePortfolioInfo {
	if next == nil {
		return current
	}
	merged := *next
	merged.PortfolioID = portfolio.PortfolioID
	merged.Environment = environmentFromPortfolio(portfolio)
	if current == nil {
		return &merged
	}
	merged.TotalValue += current.TotalValue
	merged.WalletBalance += current.WalletBalance
	merged.AvailableBalance += current.AvailableBalance
	merged.Futures.Positions = append(current.Futures.Positions, merged.Futures.Positions...)
	merged.Spot.Assets = append(current.Spot.Assets, merged.Spot.Assets...)
	if current.UpdatedAt.After(merged.UpdatedAt) {
		merged.UpdatedAt = current.UpdatedAt
	}
	return &merged
}

func toProtoPortfolioSnapshot(snapshot adapter.PortfolioSnapshot) (*portfoliov1.PortfolioSnapshot, error) {
	wallet, err := toProtoPortfolioWalletState(onlineInfoFromPortfolioSnapshot(snapshot, domain.Portfolio{
		PortfolioID: snapshot.PortfolioID,
		UserID:      snapshot.UserID,
		Environment: snapshot.Environment,
	}))
	if err != nil {
		return nil, err
	}
	out := &portfoliov1.PortfolioSnapshot{
		PortfolioId:      snapshot.PortfolioID,
		UserId:           snapshot.UserID,
		TotalValue:       snapshot.TotalValue,
		WalletBalance:    snapshot.WalletBalance,
		AvailableBalance: snapshot.AvailableBalance,
		UpdatedAt:        timestamppb.New(snapshot.UpdatedAt),
		Wallet:           wallet,
	}
	sourceVenues := snapshot.VenueSnapshots
	if len(sourceVenues) == 0 && snapshot.VenueID != 0 {
		sourceVenues = []adapter.PortfolioSnapshot{snapshot}
	}
	for _, venue := range sourceVenues {
		venueProto, err := toProtoVenueSnapshot(venue)
		if err != nil {
			return nil, err
		}
		out.Venues = append(out.Venues, venueProto)
	}
	return out, nil
}

func toProtoVenueSnapshot(snapshot adapter.PortfolioSnapshot) (*portfoliov1.VenueSnapshot, error) {
	wallet, err := toProtoPortfolioWalletState(onlineInfoFromPortfolioSnapshot(snapshot, domain.Portfolio{
		PortfolioID: snapshot.PortfolioID,
		UserID:      snapshot.UserID,
		Environment: snapshot.Environment,
	}))
	if err != nil {
		return nil, err
	}
	out := &portfoliov1.VenueSnapshot{
		VenueId:          snapshot.VenueID,
		Exchange:         int32(snapshot.Exchange),
		Environment:      int32(snapshot.Environment),
		Market:           int32(snapshot.Market),
		TotalValue:       snapshot.TotalValue,
		WalletBalance:    snapshot.WalletBalance,
		AvailableBalance: snapshot.AvailableBalance,
		UpdatedAt:        timestamppb.New(snapshot.UpdatedAt),
		Wallet:           wallet,
	}
	for _, balance := range snapshot.Balances {
		out.Balances = append(out.Balances, &portfoliov1.BalanceEntry{
			Asset:            balance.Asset,
			WalletBalance:    balance.WalletBalance,
			AvailableBalance: balance.AvailableBalance,
			Locked:           balance.Locked,
			ValueUsdt:        balance.ValueUSDT,
			AvailableDecimal: balance.AvailableDecimal,
			LockedDecimal:    balance.LockedDecimal,
			WalletDecimal:    balance.WalletDecimal,
		})
	}
	for _, position := range snapshot.Positions {
		positionSide, err := domain.FuturesPositionSideFromLabel(position.PositionSide)
		if err != nil {
			return nil, fmt.Errorf("venue position %s: %w", position.Symbol, err)
		}
		out.Positions = append(out.Positions, &portfoliov1.PositionEntry{
			VenueId:          position.VenueID,
			Symbol:           position.Symbol,
			PositionSide:     positionSide,
			SignedQtyDecimal: position.SignedQtyDecimal,
			Qty:              position.Qty,
			EntryPrice:       position.EntryPrice,
			MarkPrice:        position.MarkPrice,
			UnrealizedPnl:    position.UnrealizedPnl,
			MarginBalance:    position.MarginBalance,
			LiquidationPrice: position.LiquidationPrice,
		})
	}
	for _, metadata := range snapshot.SpotSymbols {
		out.SpotSymbols = append(out.SpotSymbols, toProtoSpotSymbolMetadata(metadata))
	}
	if snapshot.SpotAccount != nil {
		out.SpotAccount = &portfoliov1.SpotAccountCapability{
			CanTrade:    snapshot.SpotAccount.CanTrade,
			AccountType: snapshot.SpotAccount.AccountType,
			Permissions: append([]string(nil), snapshot.SpotAccount.Permissions...),
		}
	}
	return out, nil
}

func toProtoSpotSymbolMetadata(metadata adapter.SpotSymbolMetadata) *portfoliov1.SpotSymbolMetadata {
	out := &portfoliov1.SpotSymbolMetadata{
		Symbol:              metadata.Symbol,
		Status:              metadata.Status,
		BaseAsset:           metadata.BaseAsset,
		QuoteAsset:          metadata.QuoteAsset,
		BaseAssetPrecision:  metadata.BaseAssetPrecision,
		QuoteAssetPrecision: metadata.QuoteAssetPrecision,
		SpotTradingAllowed:  metadata.SpotTradingAllowed,
		OrderTypes:          append([]string(nil), metadata.OrderTypes...),
	}
	if !metadata.SnapshotTime.IsZero() {
		out.SnapshotTimeMs = metadata.SnapshotTime.UnixMilli()
	}
	for _, permissionSet := range metadata.PermissionSets {
		out.PermissionSets = append(out.PermissionSets, &portfoliov1.SpotSymbolPermissionSet{
			Alternatives: append([]string(nil), permissionSet...),
		})
	}
	for _, filter := range metadata.Filters {
		out.Filters = append(out.Filters, &portfoliov1.SpotSymbolFilter{
			FilterType:          filter.FilterType,
			MinPrice:            filter.MinPrice,
			MaxPrice:            filter.MaxPrice,
			TickSize:            filter.TickSize,
			MinQty:              filter.MinQty,
			MaxQty:              filter.MaxQty,
			StepSize:            filter.StepSize,
			MinNotional:         filter.MinNotional,
			MaxNotional:         filter.MaxNotional,
			ApplyToMarket:       filter.ApplyToMarket,
			ApplyMinToMarket:    filter.ApplyMinToMarket,
			ApplyMaxToMarket:    filter.ApplyMaxToMarket,
			AvgPriceMins:        filter.AvgPriceMins,
			Limit:               filter.Limit,
			MultiplierUp:        filter.MultiplierUp,
			MultiplierDown:      filter.MultiplierDown,
			BidMultiplierUp:     filter.BidMultiplierUp,
			BidMultiplierDown:   filter.BidMultiplierDown,
			AskMultiplierUp:     filter.AskMultiplierUp,
			AskMultiplierDown:   filter.AskMultiplierDown,
			RawJson:             filter.RawJSON,
			MaxPosition:         filter.MaxPosition,
			MaxNumOrders:        filter.MaxNumOrders,
			MaxNumAlgoOrders:    filter.MaxNumAlgoOrders,
			MaxNumIcebergOrders: filter.MaxNumIcebergOrders,
			MaxNumOrderAmends:   filter.MaxNumOrderAmends,
			MaxNumOrderLists:    filter.MaxNumOrderLists,
		})
	}
	return out
}

func toProtoSpotRiskFact(record orderrisk.StoredSpotRiskFact) *portfoliov1.SpotRiskFactSnapshot {
	facts := record.Facts
	metadata := facts.Metadata
	out := &portfoliov1.SpotRiskFactSnapshot{
		SnapshotId:  record.SnapshotID,
		VenueId:     record.VenueID,
		Exchange:    record.Exchange,
		Environment: record.Environment,
		Market:      record.Market,
		Symbol:      record.Symbol,
		CapturedAt:  timestamppb.New(record.CapturedAt),
		Metadata: toProtoSpotSymbolMetadata(adapter.SpotSymbolMetadata{
			Symbol: metadata.Symbol, Status: metadata.Status, BaseAsset: metadata.BaseAsset, QuoteAsset: metadata.QuoteAsset,
			BaseAssetPrecision: metadata.BaseAssetPrecision, QuoteAssetPrecision: metadata.QuoteAssetPrecision,
			SpotTradingAllowed: metadata.SpotTradingAllowed, PermissionSets: metadata.PermissionSets,
			OrderTypes: metadata.OrderTypes, Filters: metadata.Filters, SnapshotTime: record.CapturedAt,
		}),
		ReferencePriceDecimal: facts.ReferencePriceDecimal,
		AveragePriceDecimal:   facts.AveragePriceDecimal,
		AveragePriceMins:      facts.AveragePriceMins,
	}
	for _, filter := range facts.ExchangeFilters {
		out.ExchangeFilters = append(out.ExchangeFilters, toProtoSpotFilter(filter))
	}
	for _, filter := range facts.SymbolFilters {
		out.SymbolFilters = append(out.SymbolFilters, toProtoSpotFilter(filter))
	}
	for _, filter := range facts.AssetFilters {
		out.AssetFilters = append(out.AssetFilters, &portfoliov1.SpotAssetFilter{
			FilterType: filter.FilterType, Asset: filter.Asset, Limit: filter.Limit,
		})
	}
	for _, order := range facts.OpenOrders {
		out.OpenOrders = append(out.OpenOrders, &portfoliov1.SpotOpenOrderFact{
			Symbol: order.Symbol, Side: order.Side,
			OrigQtyDecimal: order.OrigQtyDecimal, ExecutedQtyDecimal: order.ExecutedQtyDecimal,
		})
	}
	return out
}

func toProtoSpotFilter(filter adapter.SymbolFilter) *portfoliov1.SpotSymbolFilter {
	return &portfoliov1.SpotSymbolFilter{
		FilterType: filter.FilterType, MinPrice: filter.MinPrice, MaxPrice: filter.MaxPrice, TickSize: filter.TickSize,
		MinQty: filter.MinQty, MaxQty: filter.MaxQty, StepSize: filter.StepSize,
		MinNotional: filter.MinNotional, MaxNotional: filter.MaxNotional,
		ApplyToMarket: filter.ApplyToMarket, ApplyMinToMarket: filter.ApplyMinToMarket, ApplyMaxToMarket: filter.ApplyMaxToMarket,
		AvgPriceMins: filter.AvgPriceMins, Limit: filter.Limit,
		MultiplierUp: filter.MultiplierUp, MultiplierDown: filter.MultiplierDown,
		BidMultiplierUp: filter.BidMultiplierUp, BidMultiplierDown: filter.BidMultiplierDown,
		AskMultiplierUp: filter.AskMultiplierUp, AskMultiplierDown: filter.AskMultiplierDown,
		RawJson: filter.RawJSON, MaxPosition: filter.MaxPosition, MaxNumOrders: filter.MaxNumOrders,
		MaxNumAlgoOrders: filter.MaxNumAlgoOrders, MaxNumIcebergOrders: filter.MaxNumIcebergOrders,
		MaxNumOrderAmends: filter.MaxNumOrderAmends, MaxNumOrderLists: filter.MaxNumOrderLists,
	}
}

func toProtoPortfolioWalletState(info domain.OnlinePortfolioInfo) (*portfoliov1.PortfolioWalletState, error) {
	disp, err := walletmetrics.ComputeDisplay(info)
	if err != nil {
		return nil, err
	}
	futures, err := toProtoFuturesWalletWithDisplay(info.Futures, disp.PositionDisplay)
	if err != nil {
		return nil, err
	}
	return &portfoliov1.PortfolioWalletState{
		Futures:               futures,
		Spot:                  toProtoSpotWallet(info.Spot),
		TotalValue:            info.TotalValue,
		Environment:           int32(info.Environment),
		UpdatedAt:             timestamppb.New(info.UpdatedAt),
		SpotEstimatedValue:    disp.SpotEstimated,
		FuturesPositionEquity: disp.FuturesEquity,
		MetricsAuthoritative:  disp.Authoritative,
	}, nil
}

func toProtoFuturesWalletWithDisplay(fw domain.FuturesWallet, display []*float64) (*portfoliov1.FuturesWallet, error) {
	positions := make([]*portfoliov1.FuturesPosition, 0, len(fw.Positions))
	for i, p := range fw.Positions {
		positionQty := p.PositionQty
		if positionQty == 0 {
			positionQty = p.Qty
		}
		marginMode := p.MarginMode
		if marginMode == "" {
			marginMode = p.MarginType
		}
		if marginMode == "" {
			marginMode = fw.MarginMode
		}
		if marginMode == "" {
			marginMode = "cross"
		}
		positionSide, err := domain.FuturesPositionSideFromLabel(p.PositionSide)
		if err != nil {
			return nil, fmt.Errorf("futures position %s: %w", p.Symbol, err)
		}
		fp := &portfoliov1.FuturesPosition{
			VenueId:          p.VenueID,
			Symbol:           p.Symbol,
			InitialBalance:   p.InitialBalance,
			Leverage:         p.Leverage,
			FeeRate:          p.FeeRate,
			MarkPrice:        p.MarkPrice,
			Qty:              p.Qty,
			PositionQty:      positionQty,
			EntryPrice:       p.EntryPrice,
			UnrealizedPnl:    p.UnrealizedPnl,
			PositionSide:     positionSide,
			SignedQtyDecimal: p.SignedQtyDecimal,
			// Phase A additive fields
			MarginType:             p.MarginType,
			MarginMode:             marginMode,
			Notional:               p.Notional,
			InitialMargin:          p.InitialMargin,
			PositionInitialMargin:  p.PositionInitialMargin,
			OpenOrderInitialMargin: p.OpenOrderInitialMargin,
			MaintMargin:            p.MaintMargin,
			IsolatedWallet:         p.IsolatedWallet,
			IsolatedMarginBasis:    p.IsolatedMarginBasis,
			LiquidationPrice:       p.LiquidationPrice,
			BreakEvenPrice:         p.BreakEvenPrice,
		}
		if display != nil && i < len(display) && display[i] != nil {
			v := *display[i]
			fp.DisplayEquity = &v
		}
		positions = append(positions, fp)
	}
	riskMetadata := make([]*portfoliov1.FuturesRiskMetadata, 0, len(fw.RiskMetadata))
	for _, item := range fw.RiskMetadata {
		brackets := make([]*portfoliov1.FuturesRiskBracket, 0, len(item.Brackets))
		for _, bracket := range item.Brackets {
			brackets = append(brackets, &portfoliov1.FuturesRiskBracket{
				Bracket:          bracket.Bracket,
				NotionalFloor:    bracket.NotionalFloor,
				NotionalCap:      bracket.NotionalCap,
				InitialLeverage:  bracket.InitialLeverage,
				MaintMarginRatio: bracket.MaintMarginRatio,
				Cumulative:       bracket.Cumulative,
			})
		}
		riskMetadata = append(riskMetadata, &portfoliov1.FuturesRiskMetadata{
			Symbol:               item.Symbol,
			ConfiguredLeverage:   item.ConfiguredLeverage,
			ConfiguredMarginMode: item.ConfiguredMarginMode,
			PricePrecision:       item.PricePrecision,
			QuantityPrecision:    item.QuantityPrecision,
			TickSize:             item.TickSize,
			StepSize:             item.StepSize,
			Brackets:             brackets,
		})
	}
	orderCheckpoints := make([]*portfoliov1.FuturesOrderCheckpoint, 0, len(fw.OrderCheckpoints))
	for _, checkpoint := range fw.OrderCheckpoints {
		orderCheckpoints = append(orderCheckpoints, &portfoliov1.FuturesOrderCheckpoint{
			OrderId: checkpoint.OrderID, ExecutedQtyDecimal: checkpoint.ExecutedQtyDecimal, Terminal: checkpoint.Terminal,
		})
	}
	marginBalance := fw.MarginBalance
	if marginBalance == 0 {
		marginBalance = fw.TotalMarginBalance
	}
	unrealizedPnL := fw.UnrealizedPnl
	if unrealizedPnL == 0 {
		unrealizedPnL = fw.TotalUnrealizedPnl
	}
	walletMarginMode := fw.MarginMode
	if walletMarginMode == "" {
		walletMarginMode = "cross"
	}
	positionMode := fw.PositionMode
	if positionMode == "" {
		positionMode = "one_way"
	}
	return &portfoliov1.FuturesWallet{
		MarginMode:         walletMarginMode,
		PositionMode:       positionMode,
		InitialBalance:     fw.InitialBalance,
		DepositSum:         fw.DepositSum,
		WithdrawalSum:      fw.WithdrawalSum,
		Positions:          positions,
		WalletBalance:      fw.WalletBalance,
		AvailableBalance:   fw.AvailableBalance,
		TotalUnrealizedPnl: fw.TotalUnrealizedPnl,
		// Phase A additive portfolio-level fields
		TotalMarginBalance:          fw.TotalMarginBalance,
		TotalPositionInitialMargin:  fw.TotalPositionInitialMargin,
		TotalOpenOrderInitialMargin: fw.TotalOpenOrderInitialMargin,
		TotalMaintMargin:            fw.TotalMaintMargin,
		TotalCrossWalletBalance:     fw.TotalCrossWalletBalance,
		TotalCrossUnPnl:             fw.TotalCrossUnPnl,
		RiskMetadata:                riskMetadata,
		MarginBalance:               marginBalance,
		UnrealizedPnl:               unrealizedPnL,
		MultiAssetsMode:             fw.MultiAssetsMode,
		PortfolioMargin:             fw.PortfolioMargin,
		DisplayWalletBalanceUsd:     fw.DisplayWalletBalanceUsd,
		DisplayMarginBalanceUsd:     fw.DisplayMarginBalanceUsd,
		DisplayUnrealizedPnlUsd:     fw.DisplayUnrealizedPnlUsd,
		LastAppliedIncomeEntryId:    fw.LastAppliedIncomeEntryID,
		OrderCheckpoints:            orderCheckpoints,
	}, nil
}

func toProtoSpotWallet(sw domain.SpotWallet) *portfoliov1.SpotWallet {
	assets := make([]*portfoliov1.SpotAsset, 0, len(sw.Assets))
	for _, a := range sw.Assets {
		asset := &portfoliov1.SpotAsset{
			Asset:                a.Asset,
			FreeDecimal:          a.FreeDecimal,
			LockedDecimal:        a.LockedDecimal,
			AvgEntryPriceDecimal: a.AvgEntryPriceDecimal,
		}
		if a.PriceDecimal != nil {
			price := *a.PriceDecimal
			asset.PriceDecimal = &price
		}
		assets = append(assets, asset)
	}
	return &portfoliov1.SpotWallet{Assets: assets}
}

func fromProtoFuturesWallet(f *portfoliov1.FuturesWallet) (domain.FuturesWallet, error) {
	positions := make([]domain.FuturesPosition, 0, len(f.GetPositions()))
	for _, p := range f.GetPositions() {
		positionQty := p.GetPositionQty()
		if positionQty == 0 {
			positionQty = p.GetQty()
		}
		marginMode := p.GetMarginMode()
		if marginMode == "" {
			marginMode = p.GetMarginType()
		}
		if marginMode == "" {
			marginMode = f.GetMarginMode()
		}
		if marginMode == "" {
			marginMode = "cross"
		}
		positionSide, err := domain.FuturesPositionSideLabel(p.GetPositionSide())
		if err != nil {
			return domain.FuturesWallet{}, fmt.Errorf("futures position %s: %w", p.GetSymbol(), err)
		}
		positions = append(positions, domain.FuturesPosition{
			VenueID:          p.GetVenueId(),
			Symbol:           p.GetSymbol(),
			InitialBalance:   p.GetInitialBalance(),
			Leverage:         p.GetLeverage(),
			FeeRate:          p.GetFeeRate(),
			MarkPrice:        p.GetMarkPrice(),
			Qty:              p.GetQty(),
			PositionQty:      positionQty,
			EntryPrice:       p.GetEntryPrice(),
			UnrealizedPnl:    p.GetUnrealizedPnl(),
			PositionSide:     positionSide,
			SignedQtyDecimal: p.GetSignedQtyDecimal(),
			// Phase A additive fields
			MarginType:             p.GetMarginType(),
			MarginMode:             marginMode,
			Notional:               p.GetNotional(),
			InitialMargin:          p.GetInitialMargin(),
			PositionInitialMargin:  p.GetPositionInitialMargin(),
			OpenOrderInitialMargin: p.GetOpenOrderInitialMargin(),
			MaintMargin:            p.GetMaintMargin(),
			IsolatedWallet:         p.GetIsolatedWallet(),
			IsolatedMarginBasis:    p.IsolatedMarginBasis,
			LiquidationPrice:       p.GetLiquidationPrice(),
			BreakEvenPrice:         p.GetBreakEvenPrice(),
		})
	}
	riskMetadata := make([]domain.FuturesRiskMetadata, 0, len(f.GetRiskMetadata()))
	for _, item := range f.GetRiskMetadata() {
		brackets := make([]domain.FuturesRiskBracket, 0, len(item.GetBrackets()))
		for _, bracket := range item.GetBrackets() {
			brackets = append(brackets, domain.FuturesRiskBracket{
				Bracket:          bracket.GetBracket(),
				NotionalFloor:    bracket.GetNotionalFloor(),
				NotionalCap:      bracket.GetNotionalCap(),
				InitialLeverage:  bracket.GetInitialLeverage(),
				MaintMarginRatio: bracket.GetMaintMarginRatio(),
				Cumulative:       bracket.GetCumulative(),
			})
		}
		riskMetadata = append(riskMetadata, domain.FuturesRiskMetadata{
			Symbol:               item.GetSymbol(),
			ConfiguredLeverage:   item.GetConfiguredLeverage(),
			ConfiguredMarginMode: item.GetConfiguredMarginMode(),
			PricePrecision:       item.GetPricePrecision(),
			QuantityPrecision:    item.GetQuantityPrecision(),
			TickSize:             item.GetTickSize(),
			StepSize:             item.GetStepSize(),
			Brackets:             brackets,
		})
	}
	orderCheckpoints := make([]domain.FuturesOrderCheckpoint, 0, len(f.GetOrderCheckpoints()))
	for _, checkpoint := range f.GetOrderCheckpoints() {
		orderCheckpoints = append(orderCheckpoints, domain.FuturesOrderCheckpoint{
			OrderID: checkpoint.GetOrderId(), ExecutedQtyDecimal: checkpoint.GetExecutedQtyDecimal(), Terminal: checkpoint.GetTerminal(),
		})
	}
	marginBalance := f.GetMarginBalance()
	if marginBalance == 0 {
		marginBalance = f.GetTotalMarginBalance()
	}
	unrealizedPnL := f.GetUnrealizedPnl()
	if unrealizedPnL == 0 {
		unrealizedPnL = f.GetTotalUnrealizedPnl()
	}
	if marginBalance == 0 {
		marginBalance = f.GetWalletBalance() + unrealizedPnL
	}
	totalMarginBalance := f.GetTotalMarginBalance()
	if totalMarginBalance == 0 {
		totalMarginBalance = marginBalance
	}
	walletMarginMode := f.GetMarginMode()
	if walletMarginMode == "" {
		walletMarginMode = "cross"
	}
	positionMode := f.GetPositionMode()
	if positionMode == "" {
		positionMode = "one_way"
	}
	return domain.FuturesWallet{
		MarginMode:         walletMarginMode,
		PositionMode:       positionMode,
		InitialBalance:     f.GetInitialBalance(),
		DepositSum:         f.GetDepositSum(),
		WithdrawalSum:      f.GetWithdrawalSum(),
		Positions:          positions,
		WalletBalance:      f.GetWalletBalance(),
		AvailableBalance:   f.GetAvailableBalance(),
		TotalUnrealizedPnl: f.GetTotalUnrealizedPnl(),
		// Phase A additive portfolio-level fields
		TotalMarginBalance:          totalMarginBalance,
		TotalPositionInitialMargin:  f.GetTotalPositionInitialMargin(),
		TotalOpenOrderInitialMargin: f.GetTotalOpenOrderInitialMargin(),
		TotalMaintMargin:            f.GetTotalMaintMargin(),
		TotalCrossWalletBalance:     f.GetTotalCrossWalletBalance(),
		TotalCrossUnPnl:             f.GetTotalCrossUnPnl(),
		RiskMetadata:                riskMetadata,
		MarginBalance:               marginBalance,
		UnrealizedPnl:               unrealizedPnL,
		MultiAssetsMode:             f.GetMultiAssetsMode(),
		PortfolioMargin:             f.GetPortfolioMargin(),
		DisplayWalletBalanceUsd:     f.GetDisplayWalletBalanceUsd(),
		DisplayMarginBalanceUsd:     f.GetDisplayMarginBalanceUsd(),
		DisplayUnrealizedPnlUsd:     f.GetDisplayUnrealizedPnlUsd(),
		LastAppliedIncomeEntryID:    f.GetLastAppliedIncomeEntryId(),
		OrderCheckpoints:            orderCheckpoints,
	}, nil
}

func fromProtoSpotWallet(s *portfoliov1.SpotWallet) (domain.SpotWallet, error) {
	if s == nil {
		return domain.SpotWallet{}, nil
	}
	assets := make([]domain.SpotAsset, 0, len(s.GetAssets()))
	for _, a := range s.GetAssets() {
		asset := domain.SpotAsset{
			Asset:                a.GetAsset(),
			FreeDecimal:          a.GetFreeDecimal(),
			LockedDecimal:        a.GetLockedDecimal(),
			AvgEntryPriceDecimal: a.GetAvgEntryPriceDecimal(),
		}
		if a.PriceDecimal != nil {
			price := a.GetPriceDecimal()
			asset.PriceDecimal = &price
		}
		assets = append(assets, asset)
	}
	wallet := domain.SpotWallet{Assets: assets}
	if err := wallet.Validate(); err != nil {
		return domain.SpotWallet{}, fmt.Errorf("invalid canonical Spot wallet protobuf: %w", err)
	}
	return wallet, nil
}

// ── 策略管理 RPC ──────────────────────────────────────────────────────────────

func (s *PortfolioGRPCService) CreateStrategy(ctx context.Context, req *portfoliov1.CreateStrategyRequest) (*portfoliov1.CreateStrategyResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	name := strings.TrimSpace(req.GetName())
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "name is required")
	}
	ver := strings.TrimSpace(req.GetVersion())
	if !reValidVersion.MatchString(ver) {
		return nil, status.Error(codes.InvalidArgument, "version must be semver (e.g. 1.0.0)")
	}
	code := req.GetCode()
	if !reMyStrategyClass.MatchString(code) {
		return nil, status.Error(codes.InvalidArgument, "code must define 'class MyStrategy'")
	}
	if !reOnMarketData.MatchString(code) {
		return nil, status.Error(codes.InvalidArgument, "code must define 'def on_market_data(self, data, wallet)'")
	}

	st := domain.Strategy{
		UserID:         req.GetUserId(),
		Name:           name,
		Version:        ver,
		Description:    strings.TrimSpace(req.GetDescription()),
		Code:           code,
		RuntimeVersion: normalizeServiceRuntimeVersion(req.GetRuntimeVersion()),
		RuntimeProfile: normalizeServiceRuntimeProfile(req.GetRuntimeProfile()),
	}
	id, err := s.repo.CreateStrategy(ctx, st)
	if err != nil {
		// name+version unique constraint violation
		if isDuplicateErr(err) {
			return nil, status.Errorf(codes.AlreadyExists, "strategy %s@%s already exists", name, ver)
		}
		return nil, status.Errorf(codes.Internal, "create strategy: %v", err)
	}
	st.StrategyID = id
	return &portfoliov1.CreateStrategyResponse{Strategy: toProtoStrategy(st, true)}, nil
}

func (s *PortfolioGRPCService) ListStrategies(ctx context.Context, req *portfoliov1.ListStrategiesRequest) (*portfoliov1.ListStrategiesResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetLimit() > 0 || req.GetOffset() > 0 {
		list, meta, err := s.repo.ListStrategiesPage(ctx, req.GetUserId(), req.GetNamePrefix(), req.GetActiveOnly(), int(req.GetLimit()), int(req.GetOffset()))
		if err != nil {
			return nil, status.Errorf(codes.Internal, "list strategies: %v", err)
		}
		out := make([]*portfoliov1.StrategyEntry, 0, len(list))
		for _, st := range list {
			out = append(out, toProtoStrategy(st, false))
		}
		return &portfoliov1.ListStrategiesResponse{Strategies: out, HasMore: meta.HasMore, Total: meta.Total}, nil
	}
	list, err := s.repo.ListStrategies(ctx, req.GetUserId(), req.GetNamePrefix(), req.GetActiveOnly())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list strategies: %v", err)
	}
	out := make([]*portfoliov1.StrategyEntry, 0, len(list))
	for _, st := range list {
		out = append(out, toProtoStrategy(st, false)) // no code in list
	}
	return &portfoliov1.ListStrategiesResponse{Strategies: out, Total: int64(len(out))}, nil
}

func (s *PortfolioGRPCService) GetStrategy(ctx context.Context, req *portfoliov1.GetStrategyRequest) (*portfoliov1.GetStrategyResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetStrategyId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "strategy_id is required")
	}
	st, err := s.repo.GetStrategy(ctx, req.GetStrategyId(), req.GetUserId())
	if err != nil {
		return nil, mapStrategyErr(err)
	}
	return &portfoliov1.GetStrategyResponse{Strategy: toProtoStrategy(st, true)}, nil
}

func (s *PortfolioGRPCService) ArchiveStrategy(ctx context.Context, req *portfoliov1.ArchiveStrategyRequest) (*portfoliov1.ArchiveStrategyResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetStrategyId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "strategy_id is required")
	}
	if _, err := s.repo.GetStrategy(ctx, req.GetStrategyId(), req.GetUserId()); err != nil {
		return nil, mapStrategyErr(err)
	}
	if err := s.repo.ArchiveStrategy(ctx, req.GetStrategyId()); err != nil {
		return nil, mapStrategyErr(err)
	}
	return &portfoliov1.ArchiveStrategyResponse{}, nil
}

func (s *PortfolioGRPCService) MountStrategy(ctx context.Context, req *portfoliov1.MountStrategyRequest) (*portfoliov1.MountStrategyResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetPortfolioId() == 0 || req.GetStrategyId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "portfolio_id and strategy_id are required")
	}
	if _, err := s.repo.GetPortfolio(ctx, req.GetPortfolioId(), req.GetUserId()); err != nil {
		return nil, mapRepoErr(err)
	}
	// Verify strategy exists and is not archived
	st, err := s.repo.GetStrategy(ctx, req.GetStrategyId(), req.GetUserId())
	if err != nil {
		return nil, mapStrategyErr(err)
	}
	if st.Archived {
		return nil, status.Error(codes.FailedPrecondition, "cannot mount an archived strategy")
	}
	if err := s.repo.MountStrategy(ctx, req.GetPortfolioId(), req.GetStrategyId()); err != nil {
		return nil, status.Errorf(codes.Internal, "mount strategy: %v", err)
	}
	return &portfoliov1.MountStrategyResponse{}, nil
}

func (s *PortfolioGRPCService) UnmountStrategy(ctx context.Context, req *portfoliov1.UnmountStrategyRequest) (*portfoliov1.UnmountStrategyResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetPortfolioId() == 0 || req.GetStrategyId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "portfolio_id and strategy_id are required")
	}
	if _, err := s.repo.GetPortfolio(ctx, req.GetPortfolioId(), req.GetUserId()); err != nil {
		return nil, mapRepoErr(err)
	}
	if _, err := s.repo.GetStrategy(ctx, req.GetStrategyId(), req.GetUserId()); err != nil {
		return nil, mapStrategyErr(err)
	}
	// 检查是否在尝试卸载 active 策略
	active, err := s.repo.GetActiveStrategy(ctx, req.GetPortfolioId())
	if err == nil && active.StrategyID == req.GetStrategyId() {
		return nil, status.Error(codes.FailedPrecondition, "cannot unmount the active strategy; deactivate it first")
	}
	if err := s.repo.UnmountStrategy(ctx, req.GetPortfolioId(), req.GetStrategyId()); err != nil {
		return nil, mapStrategyErr(err)
	}
	return &portfoliov1.UnmountStrategyResponse{}, nil
}

func (s *PortfolioGRPCService) ActivateStrategy(ctx context.Context, req *portfoliov1.ActivateStrategyRequest) (*portfoliov1.ActivateStrategyResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetPortfolioId() == 0 || req.GetStrategyId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "portfolio_id and strategy_id are required")
	}
	if _, err := s.repo.GetPortfolio(ctx, req.GetPortfolioId(), req.GetUserId()); err != nil {
		return nil, mapRepoErr(err)
	}
	if _, err := s.repo.GetStrategy(ctx, req.GetStrategyId(), req.GetUserId()); err != nil {
		return nil, mapStrategyErr(err)
	}
	if err := s.repo.ActivateStrategy(ctx, req.GetPortfolioId(), req.GetStrategyId()); err != nil {
		return nil, mapStrategyErr(err)
	}
	return &portfoliov1.ActivateStrategyResponse{}, nil
}

func (s *PortfolioGRPCService) DeactivateStrategy(ctx context.Context, req *portfoliov1.DeactivateStrategyRequest) (*portfoliov1.DeactivateStrategyResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetPortfolioId() == 0 || req.GetStrategyId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "portfolio_id and strategy_id are required")
	}
	if _, err := s.repo.GetPortfolio(ctx, req.GetPortfolioId(), req.GetUserId()); err != nil {
		return nil, mapRepoErr(err)
	}
	if _, err := s.repo.GetStrategy(ctx, req.GetStrategyId(), req.GetUserId()); err != nil {
		return nil, mapStrategyErr(err)
	}
	if err := s.repo.DeactivateStrategy(ctx, req.GetPortfolioId(), req.GetStrategyId()); err != nil {
		return nil, mapStrategyErr(err)
	}
	return &portfoliov1.DeactivateStrategyResponse{}, nil
}

func (s *PortfolioGRPCService) ListPortfolioStrategies(ctx context.Context, req *portfoliov1.ListPortfolioStrategiesRequest) (*portfoliov1.ListPortfolioStrategiesResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetPortfolioId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "portfolio_id is required")
	}
	if _, err := s.repo.GetPortfolio(ctx, req.GetPortfolioId(), req.GetUserId()); err != nil {
		return nil, mapRepoErr(err)
	}
	list, err := s.repo.ListPortfolioStrategies(ctx, req.GetPortfolioId())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list portfolio strategies: %v", err)
	}
	out := make([]*portfoliov1.PortfolioStrategyEntry, 0, len(list))
	for _, entry := range list {
		if entry.Strategy.UserID != 0 && entry.Strategy.UserID != req.GetUserId() {
			continue
		}
		out = append(out, &portfoliov1.PortfolioStrategyEntry{
			Strategy:  toProtoStrategy(entry.Strategy, false),
			Active:    entry.Active,
			MountedAt: timestamppb.New(entry.MountedAt),
		})
	}
	return &portfoliov1.ListPortfolioStrategiesResponse{Entries: out}, nil
}

func (s *PortfolioGRPCService) GetActiveStrategy(ctx context.Context, req *portfoliov1.GetActiveStrategyRequest) (*portfoliov1.GetActiveStrategyResponse, error) {
	if req.GetPortfolioId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "portfolio_id is required")
	}
	st, err := s.repo.GetActiveStrategy(ctx, req.GetPortfolioId())
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			// No active strategy — return zero ID
			return &portfoliov1.GetActiveStrategyResponse{StrategyId: 0}, nil
		}
		return nil, status.Errorf(codes.Internal, "get active strategy: %v", err)
	}
	return &portfoliov1.GetActiveStrategyResponse{
		StrategyId:     st.StrategyID,
		Code:           st.Code,
		Name:           st.Name,
		Version:        st.Version,
		RuntimeVersion: st.RuntimeVersion,
		RuntimeProfile: st.RuntimeProfile,
	}, nil
}

func toProtoStrategy(st domain.Strategy, includeCode bool) *portfoliov1.StrategyEntry {
	e := &portfoliov1.StrategyEntry{
		StrategyId:     st.StrategyID,
		Name:           st.Name,
		Version:        st.Version,
		Description:    st.Description,
		Archived:       st.Archived,
		CreatedAt:      timestamppb.New(st.CreatedAt),
		UserId:         st.UserID,
		RuntimeVersion: normalizeServiceRuntimeVersion(st.RuntimeVersion),
		RuntimeProfile: normalizeServiceRuntimeProfile(st.RuntimeProfile),
	}
	if includeCode {
		e.Code = st.Code
	}
	return e
}

// ── Session RPC ─────────────────────────────────────────────────────────────

func (s *PortfolioGRPCService) SaveSession(ctx context.Context, req *portfoliov1.SaveSessionRequest) (*portfoliov1.SaveSessionResponse, error) {
	if req.GetSessionId() == "" || req.GetPortfolioId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "session_id and portfolio_id are required")
	}
	if req.GetStrategyId() == 0 && strings.TrimSpace(req.GetSessionType()) != sessionTypeDebugging {
		return nil, status.Error(codes.InvalidArgument, "strategy_id is required unless session_type=debugging")
	}
	if strings.TrimSpace(req.GetRuntimeId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "runtime_id is required")
	}
	initialStatus := strings.ToLower(strings.TrimSpace(req.GetInitialStatus()))
	switch initialStatus {
	case "pending", "running":
	default:
		return nil, status.Error(codes.InvalidArgument, "initial_status must be pending or running")
	}
	portfolio, err := s.repo.GetPortfolio(ctx, req.GetPortfolioId(), req.GetUserId())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	env := environmentFromPortfolio(portfolio)
	sessionType := normalizeServiceSessionType(env, req.GetSessionType())
	sess := domain.StrategySession{
		SessionID:      req.GetSessionId(),
		PortfolioID:    req.GetPortfolioId(),
		UserID:         portfolio.UserID,
		StrategyID:     req.GetStrategyId(),
		Environment:    env,
		Status:         initialStatus,
		Interval:       req.GetInterval(),
		RuntimeID:      req.GetRuntimeId(),
		RuntimeSource:  req.GetRuntimeSource(),
		RuntimeName:    req.GetRuntimeName(),
		SessionType:    sessionType,
		RuntimeVersion: normalizeServiceRuntimeVersion(req.GetRuntimeVersion()),
		SessionName:    strings.TrimSpace(req.GetSessionName()),
		StartedAt:      time.Now().UTC(),
	}
	if req.GetStartTimeMs() != 0 {
		v := req.GetStartTimeMs()
		sess.StartTimeMs = &v
	}
	if req.GetEndTimeMs() != 0 {
		v := req.GetEndTimeMs()
		sess.EndTimeMs = &v
	}
	if sess.Interval == "" {
		sess.Interval = "1m"
	}
	if err := s.repo.SaveSession(ctx, sess); err != nil {
		return nil, mapRepoErr(err)
	}
	return &portfoliov1.SaveSessionResponse{}, nil
}

func (s *PortfolioGRPCService) UpdateSession(ctx context.Context, req *portfoliov1.UpdateSessionRequest) (*portfoliov1.UpdateSessionResponse, error) {
	if req.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if !isKnownSessionStatus(req.GetStatus()) {
		return nil, status.Error(codes.InvalidArgument, "status is invalid")
	}
	expectedStatus := strings.TrimSpace(req.GetExpectedStatus())
	if expectedStatus != "" && !isKnownSessionStatus(expectedStatus) {
		return nil, status.Error(codes.InvalidArgument, "expected_status is invalid")
	}
	if strings.EqualFold(strings.TrimSpace(req.GetStatus()), "pending") {
		return nil, status.Error(codes.InvalidArgument, "pending is only valid as an initial session status")
	}
	errorDetailJSON, err := repository.NormalizeSessionErrorDetailJSON(req.GetErrorDetailJson())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	existing, err := s.repo.GetSession(ctx, req.GetSessionId(), 0)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "session not found")
		}
		return nil, status.Errorf(codes.Internal, "get session: %v", err)
	}
	if !isActiveSessionStatus(existing.Status) &&
		!sameSessionStatus(existing.Status, req.GetStatus()) &&
		!isPendingSessionTransition(existing.Status, req.GetStatus()) {
		return nil, status.Errorf(codes.FailedPrecondition, "session %s is not active: %s", req.GetSessionId(), existing.Status)
	}
	if err := s.repo.UpdateSessionWithIndicatorFinalization(
		ctx,
		req.GetSessionId(),
		req.GetStatus(),
		int(req.GetBarsProcessed()),
		repository.SessionError{
			Text: req.GetError(), Code: req.GetErrorCode(),
			Message: req.GetErrorMessage(), DetailJSON: errorDetailJSON,
		},
		req.GetRuntimeId(),
		req.IndicatorFinalizationPending,
		expectedStatus,
	); err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "session not found")
		}
		return nil, status.Errorf(codes.Internal, "update session: %v", err)
	}
	return &portfoliov1.UpdateSessionResponse{}, nil
}

func (s *PortfolioGRPCService) GetSession(ctx context.Context, req *portfoliov1.GetSessionRequest) (*portfoliov1.GetSessionResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	sess, err := s.repo.GetSession(ctx, req.GetSessionId(), req.GetUserId())
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "session not found")
		}
		return nil, status.Errorf(codes.Internal, "get session: %v", err)
	}
	return &portfoliov1.GetSessionResponse{Session: toProtoSession(sess)}, nil
}

func (s *PortfolioGRPCService) ListVenueIncomeEntries(
	ctx context.Context,
	req *portfoliov1.ListVenueIncomeEntriesRequest,
) (*portfoliov1.ListVenueIncomeEntriesResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	sessionID := strings.TrimSpace(req.GetSessionId())
	if sessionID == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if req.GetAfterIncomeEntryId() < 0 {
		return nil, status.Error(codes.InvalidArgument, "after_income_entry_id cannot be negative")
	}
	if s.repo == nil {
		return nil, status.Error(codes.Unavailable, "Income repository is unavailable")
	}
	if _, err := s.repo.GetSession(ctx, sessionID, req.GetUserId()); err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "session not found")
		}
		return nil, status.Error(codes.Unavailable, "Income repository is unavailable")
	}
	limit := int(req.GetLimit())
	if limit <= 0 {
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}
	entries, err := s.repo.ListAfter(ctx, sessionID, req.GetAfterIncomeEntryId(), limit)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "Income repository is unavailable")
	}
	response := &portfoliov1.ListVenueIncomeEntriesResponse{
		Entries:                make([]*portfoliov1.VenueIncomeEntry, 0, len(entries)),
		NextAfterIncomeEntryId: req.GetAfterIncomeEntryId(),
	}
	lastID := req.GetAfterIncomeEntryId()
	for _, entry := range entries {
		if entry.SessionID != sessionID || entry.IncomeEntryID <= lastID {
			return nil, status.Error(codes.Internal, "Income repository returned an invalid page")
		}
		if entry.Status == income.EntryPendingActual {
			break
		}
		if entry.Status != income.EntryConfirmed && entry.Status != income.EntryCalculated {
			return nil, status.Error(codes.Internal, "Income repository returned an invalid page")
		}
		response.Entries = append(response.Entries, toProtoVenueIncomeEntry(entry))
		lastID = entry.IncomeEntryID
	}
	response.NextAfterIncomeEntryId = lastID
	return response, nil
}

func (s *PortfolioGRPCService) SettleBacktestFunding(
	ctx context.Context,
	req *portfoliov1.SettleBacktestFundingRequest,
) (*portfoliov1.SettleBacktestFundingResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	sessionID := strings.TrimSpace(req.GetSessionId())
	if sessionID == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	fact := req.GetFact()
	if fact == nil || fact.GetVenueId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "Funding fact and venue_id are required")
	}
	exchangeID, err := validateExchange(fact.GetExchange())
	if err != nil {
		return nil, err
	}
	market, err := validateMarket(fact.GetMarket())
	if err != nil {
		return nil, err
	}
	if market != domain.MarketPerpetualFutures {
		return nil, status.Error(codes.FailedPrecondition, "Funding settlement requires a Futures route")
	}
	fundingTime := requestTimestampOrZero(fact.GetFundingTime())
	if fundingTime.IsZero() || strings.TrimSpace(fact.GetSymbol()) == "" ||
		strings.TrimSpace(fact.GetFundingRateDecimal()) == "" || strings.TrimSpace(fact.GetMarkPriceDecimal()) == "" ||
		strings.TrimSpace(fact.GetSettlementAsset()) == "" || strings.TrimSpace(req.GetPositionMode()) == "" {
		return nil, status.Error(codes.InvalidArgument, "complete Funding fact and position_mode are required")
	}
	if len(req.GetPositionLegs()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "at least one Funding position leg is required")
	}
	legs := make([]adapter.FundingPositionLeg, 0, len(req.GetPositionLegs()))
	for _, leg := range req.GetPositionLegs() {
		if leg == nil || strings.TrimSpace(leg.GetSymbol()) == "" ||
			strings.TrimSpace(leg.GetMarginMode()) == "" || strings.TrimSpace(leg.GetSignedQtyDecimal()) == "" {
			return nil, status.Error(codes.InvalidArgument, "complete Funding position legs are required")
		}
		positionSide, err := domain.FuturesPositionSideLabel(leg.GetPositionSide())
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "Funding position side: %v", err)
		}
		legs = append(legs, adapter.FundingPositionLeg{
			Symbol: leg.GetSymbol(), PositionSide: positionSide, MarginMode: leg.GetMarginMode(),
			SignedQtyDecimal: leg.GetSignedQtyDecimal(),
		})
	}
	if s.income == nil {
		return nil, status.Error(codes.FailedPrecondition, "Funding settlement is unavailable")
	}
	entry, _, err := s.income.SettleBacktestFunding(ctx, income.BacktestFundingRequest{
		UserID: req.GetUserId(), SessionID: sessionID,
		Route: adapter.Route{
			VenueID: fact.GetVenueId(), Exchange: exchangeID,
			Environment: domain.EnvironmentBacktest, Market: market,
		},
		Fact: adapter.FundingFact{
			Symbol: fact.GetSymbol(), FundingTime: fundingTime,
			FundingRateDecimal: fact.GetFundingRateDecimal(), MarkPriceDecimal: fact.GetMarkPriceDecimal(),
			SettlementAsset: fact.GetSettlementAsset(),
		},
		PositionMode: req.GetPositionMode(), PositionLegs: legs,
	})
	if err != nil {
		return nil, mapIncomeSettlementError(err)
	}
	return &portfoliov1.SettleBacktestFundingResponse{Entry: toProtoVenueIncomeEntry(entry)}, nil
}

func toProtoVenueIncomeEntry(entry income.Entry) *portfoliov1.VenueIncomeEntry {
	exchangeAmount := ""
	if entry.ExchangeAmountDecimal != nil {
		exchangeAmount = *entry.ExchangeAmountDecimal
	}
	return &portfoliov1.VenueIncomeEntry{
		IncomeEntryId: entry.IncomeEntryID, SessionId: entry.SessionID, VenueId: entry.VenueID,
		IncomeType: entry.IncomeType, Source: string(entry.Source),
		ExternalTransactionId: entry.ExternalTransactionID, SettlementKey: entry.SettlementKey,
		Symbol: entry.Symbol, Asset: entry.Asset, OccurredAt: timestamppb.New(entry.OccurredAt.UTC()),
		CalculatedAmountDecimal: entry.CalculatedAmountDecimal, ExchangeAmountDecimal: exchangeAmount,
		AppliedAmountDecimal:       entry.AppliedAmountDecimal,
		ReconciliationDeltaDecimal: entry.ReconciliationDeltaDecimal,
		CalculationDetailsJson:     string(entry.CalculationDetails), Status: string(entry.Status),
	}
}

func mapIncomeSettlementError(err error) error {
	if errors.Is(err, context.Canceled) {
		return status.Error(codes.Canceled, "Funding settlement canceled")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, "Funding settlement timed out")
	}
	return status.Error(codes.FailedPrecondition, "Funding settlement rejected")
}

func (s *PortfolioGRPCService) ListSessions(ctx context.Context, req *portfoliov1.ListSessionsRequest) (*portfoliov1.ListSessionsResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if statusFilter := strings.TrimSpace(req.GetStatus()); statusFilter != "" &&
		!isKnownSessionStatus(statusFilter) {
		return nil, status.Error(codes.InvalidArgument, "status is invalid")
	}
	list, meta, err := s.repo.ListSessionsPage(ctx, repository.SessionListFilter{
		PortfolioID:       req.GetPortfolioId(),
		UserID:            req.GetUserId(),
		RuntimeID:         strings.TrimSpace(req.GetRuntimeId()),
		StrategyID:        req.GetStrategyId(),
		Environment:       domain.Environment(req.GetEnvironment()),
		EnvironmentSet:    req.GetEnvironmentSet(),
		Status:            strings.TrimSpace(req.GetStatus()),
		SessionIDContains: strings.TrimSpace(req.GetSessionIdContains()),
		StartedAfterMs:    req.GetStartedAfterMs(),
		StartedBeforeMs:   req.GetStartedBeforeMs(),
		Limit:             int(req.GetLimit()),
		Offset:            int(req.GetOffset()),
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list sessions: %v", err)
	}
	out := make([]*portfoliov1.StrategySessionEntry, 0, len(list))
	for _, sess := range list {
		out = append(out, toProtoSession(sess))
	}
	return &portfoliov1.ListSessionsResponse{Sessions: out, HasMore: meta.HasMore, Total: meta.Total}, nil
}

func (s *PortfolioGRPCService) ListRunningSessions(ctx context.Context, req *portfoliov1.ListRunningSessionsRequest) (*portfoliov1.ListRunningSessionsResponse, error) {
	list, err := s.repo.ListRunningSessions(ctx, req.GetRuntimeId())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list running sessions: %v", err)
	}
	out := make([]*portfoliov1.StrategySessionEntry, 0, len(list))
	for _, sess := range list {
		out = append(out, toProtoSession(sess))
	}
	return &portfoliov1.ListRunningSessionsResponse{Sessions: out}, nil
}

func (s *PortfolioGRPCService) MarkRuntimeSessionsRecoverable(ctx context.Context, req *portfoliov1.MarkRuntimeSessionsRecoverableRequest) (*portfoliov1.MarkRuntimeSessionsRecoverableResponse, error) {
	runtimeID := strings.TrimSpace(req.GetRuntimeId())
	if runtimeID == "" {
		return nil, status.Error(codes.InvalidArgument, "runtime_id is required")
	}
	count, err := s.repo.MarkRuntimeSessionsRecoverable(ctx, runtimeID, req.GetError())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	return &portfoliov1.MarkRuntimeSessionsRecoverableResponse{SessionsMarked: count}, nil
}

// Pagination bounds shared by every session-scoped audit list endpoint;
// see "paginate-session-detail-lists" spec.
const (
	auditListDefaultLimit = 20
	auditListMaxLimit     = 200
)

// clampAuditListLimit enforces the shared audit-list paging contract:
// non-positive → default (20); oversized → silently clamped to max (200).
func clampAuditListLimit(raw int32) int {
	v := int(raw)
	if v <= 0 {
		return auditListDefaultLimit
	}
	if v > auditListMaxLimit {
		return auditListMaxLimit
	}
	return v
}

func clampAuditListOffset(raw int32) int {
	v := int(raw)
	if v < 0 {
		return 0
	}
	return v
}

func (s *PortfolioGRPCService) ListSessionSnapshots(ctx context.Context, req *portfoliov1.ListSessionSnapshotsRequest) (*portfoliov1.ListSessionSnapshotsResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	limit := clampAuditListLimit(req.GetLimit())
	offset := clampAuditListOffset(req.GetOffset())
	rows, total, hasMore, err := s.repo.ListSessionSnapshots(ctx, req.GetSessionId(), req.GetUserId(), limit, offset)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list session snapshots: %v", err)
	}
	out := make([]*portfoliov1.SnapshotEntry, 0, len(rows))
	for _, r := range rows {
		out = append(out, &portfoliov1.SnapshotEntry{
			Time:             timestamppb.New(r.Time),
			PortfolioId:      r.PortfolioID,
			SnapshotReason:   int32(r.SnapshotReason),
			TotalValue:       r.TotalValue,
			WalletBalance:    r.WalletBalance,
			AvailableBalance: r.AvailableBalance,
			FuturesJson:      r.FuturesJSON,
			SpotJson:         r.SpotJSON,
			SessionId:        r.SessionID,
			StrategyId:       r.StrategyID,
		})
	}
	return &portfoliov1.ListSessionSnapshotsResponse{
		Items:      out,
		NextOffset: int32(offset + len(out)),
		HasMore:    hasMore,
		Total:      total,
	}, nil
}

func (s *PortfolioGRPCService) ListReconciliationRuns(ctx context.Context, req *portfoliov1.ListReconciliationRunsRequest) (*portfoliov1.ListReconciliationRunsResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}

	limit := clampAuditListLimit(req.GetLimit())
	offset := clampAuditListOffset(req.GetOffset())

	runs, total, hasMore, err := s.repo.ListReconciliationRuns(ctx, req.GetSessionId(), req.GetUserId(), limit, offset)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list reconciliation runs: %v", err)
	}

	out := make([]*portfoliov1.ReconciliationRunEntry, 0, len(runs))
	for _, run := range runs {
		localJSON, err := json.Marshal(run.LocalSnapshot)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "marshal local snapshot for run %s: %v", run.RunID, err)
		}
		exchangeJSON, err := json.Marshal(run.ExchangeSnapshot)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "marshal exchange snapshot for run %s: %v", run.RunID, err)
		}
		venueDiffsJSON, err := json.Marshal(run.VenueDiffs)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "marshal venue diffs for run %s: %v", run.RunID, err)
		}

		entry := &portfoliov1.ReconciliationRunEntry{
			Time:                 timestamppb.New(run.Time),
			RunId:                run.RunID,
			PortfolioId:          run.PortfolioID,
			StrategyId:           run.StrategyID,
			SessionId:            run.SessionID,
			SnapshotReason:       int32(run.SnapshotReason),
			RunType:              string(run.RunType),
			Environment:          int32(run.Environment),
			HardPass:             run.HardPass,
			SoftPass:             run.SoftPass,
			LocalSnapshotJson:    string(localJSON),
			ExchangeSnapshotJson: string(exchangeJSON),
			VenueDiffsJson:       string(venueDiffsJSON),
		}
		for _, diff := range run.FieldDiffs {
			entry.FieldDiffs = append(entry.FieldDiffs, toProtoFieldDiff(diff))
		}
		for _, diff := range run.AdvisoryDiffs {
			entry.AdvisoryDiffs = append(entry.AdvisoryDiffs, toProtoFieldDiff(diff))
		}
		out = append(out, entry)
	}

	return &portfoliov1.ListReconciliationRunsResponse{
		Items:      out,
		NextOffset: int32(offset + len(out)),
		HasMore:    hasMore,
		Total:      total,
	}, nil
}

func (s *PortfolioGRPCService) GetSessionReconciliationSummary(ctx context.Context, req *portfoliov1.GetSessionReconciliationSummaryRequest) (*portfoliov1.GetSessionReconciliationSummaryResponse, error) {
	if err := requireUserID(req.GetUserId()); err != nil {
		return nil, err
	}
	if req.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	totalRuns, hardFailRuns, softFailRuns, err := s.repo.GetSessionReconciliationSummary(ctx, req.GetSessionId(), req.GetUserId())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "session reconciliation summary: %v", err)
	}
	return &portfoliov1.GetSessionReconciliationSummaryResponse{
		TotalRuns:    totalRuns,
		HardFailRuns: hardFailRuns,
		SoftFailRuns: softFailRuns,
	}, nil
}

func (s *PortfolioGRPCService) SaveStrategyIndicatorsV2(
	ctx context.Context,
	req *portfoliov1.SaveStrategyIndicatorsV2Request,
) (*portfoliov1.SaveStrategyIndicatorsV2Response, error) {
	session, sessionID, err := s.requireStrategyIndicatorSession(
		ctx,
		req.GetSessionId(),
		req.GetUserId(),
	)
	if err != nil {
		return nil, err
	}
	definitions, definitionTypes, err := strategyIndicatorDefinitionsV2FromProto(
		sessionID,
		session.StrategyID,
		req.GetDefinitions(),
	)
	if err != nil {
		return nil, err
	}
	needsExistingDefinitions := false
	for _, chunk := range req.GetChunks() {
		if chunk == nil {
			continue
		}
		key := strings.TrimSpace(chunk.GetStreamKey()) + "\x00" +
			strings.TrimSpace(chunk.GetIndicatorKey())
		if _, supplied := definitionTypes[key]; !supplied {
			needsExistingDefinitions = true
			break
		}
	}
	if needsExistingDefinitions {
		existingDefinitions, listErr :=
			s.repo.ListStrategyIndicatorDefinitionsV2(ctx, sessionID, "")
		if listErr != nil {
			return nil, mapRepoErr(listErr)
		}
		for _, definition := range existingDefinitions {
			key := strings.TrimSpace(definition.StreamKey) + "\x00" +
				strings.TrimSpace(definition.IndicatorKey)
			if _, supplied := definitionTypes[key]; !supplied {
				definitionTypes[key] = strings.TrimSpace(
					strings.ToLower(definition.Type),
				)
			}
		}
	}
	chunks, err := strategyIndicatorChunksV2FromProto(
		sessionID,
		req.GetChunks(),
		definitionTypes,
	)
	if err != nil {
		return nil, err
	}
	definitionsSaved, chunksSaved, err := s.repo.SaveStrategyIndicatorsV2(
		ctx,
		sessionID,
		definitions,
		chunks,
	)
	if err != nil {
		return nil, mapRepoErr(err)
	}
	return &portfoliov1.SaveStrategyIndicatorsV2Response{
		DefinitionsSaved: int32(definitionsSaved),
		ChunksSaved:      int32(chunksSaved),
	}, nil
}

func (s *PortfolioGRPCService) FinalizeStrategyIndicatorChunksV2(
	ctx context.Context,
	req *portfoliov1.FinalizeStrategyIndicatorChunksV2Request,
) (*portfoliov1.FinalizeStrategyIndicatorChunksV2Response, error) {
	_, sessionID, err := s.requireStrategyIndicatorSession(
		ctx,
		req.GetSessionId(),
		req.GetUserId(),
	)
	if err != nil {
		return nil, err
	}
	chunks := make(
		[]domain.StrategyIndicatorChunkFinalizationV2,
		0,
		len(req.GetChunks()),
	)
	seen := make(map[string]struct{}, len(req.GetChunks()))
	for index, chunk := range req.GetChunks() {
		if chunk == nil {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"finalization[%d] is required",
				index,
			)
		}
		streamKey := strings.TrimSpace(chunk.GetStreamKey())
		indicatorKey := strings.TrimSpace(chunk.GetIndicatorKey())
		if streamKey == "" || indicatorKey == "" {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"finalization[%d] stream_key and indicator_key are required",
				index,
			)
		}
		if chunk.GetExpectedRevision() == 0 ||
			chunk.GetExpectedRevision() > maxIndicatorChunkRevisionV2 {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"finalization[%d] expected_revision must be between 1 and 1024",
				index,
			)
		}
		key := fmt.Sprintf(
			"%s\x00%s\x00%d",
			streamKey,
			indicatorKey,
			chunk.GetChunkIndex(),
		)
		if _, duplicate := seen[key]; duplicate {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"finalization[%d] is duplicated",
				index,
			)
		}
		seen[key] = struct{}{}
		chunks = append(chunks, domain.StrategyIndicatorChunkFinalizationV2{
			StreamKey:        streamKey,
			IndicatorKey:     indicatorKey,
			ChunkIndex:       chunk.GetChunkIndex(),
			ExpectedRevision: chunk.GetExpectedRevision(),
		})
	}
	finalized, err := s.repo.FinalizeStrategyIndicatorChunksV2(
		ctx,
		sessionID,
		chunks,
	)
	if err != nil {
		return nil, mapRepoErr(err)
	}
	return &portfoliov1.FinalizeStrategyIndicatorChunksV2Response{
		ChunksFinalized: int32(finalized),
	}, nil
}

func (s *PortfolioGRPCService) ListStrategyIndicatorsV2(
	ctx context.Context,
	req *portfoliov1.ListStrategyIndicatorsV2Request,
) (*portfoliov1.ListStrategyIndicatorsV2Response, error) {
	_, sessionID, err := s.requireStrategyIndicatorSession(
		ctx,
		req.GetSessionId(),
		req.GetUserId(),
	)
	if err != nil {
		return nil, err
	}
	definitions, err := s.repo.ListStrategyIndicatorDefinitionsV2(
		ctx,
		sessionID,
		strings.TrimSpace(req.GetStreamKey()),
	)
	if err != nil {
		return nil, mapRepoErr(err)
	}
	out := make([]*portfoliov1.StrategyIndicatorDefinitionV2, 0, len(definitions))
	for _, definition := range definitions {
		out = append(out, strategyIndicatorDefinitionV2ToProto(definition))
	}
	return &portfoliov1.ListStrategyIndicatorsV2Response{
		Definitions: out,
	}, nil
}

func (s *PortfolioGRPCService) ListStrategyIndicatorChunksV2(
	ctx context.Context,
	req *portfoliov1.ListStrategyIndicatorChunksV2Request,
) (*portfoliov1.ListStrategyIndicatorChunksV2Response, error) {
	_, sessionID, err := s.requireStrategyIndicatorSession(
		ctx,
		req.GetSessionId(),
		req.GetUserId(),
	)
	if err != nil {
		return nil, err
	}
	streamKey := strings.TrimSpace(req.GetStreamKey())
	if streamKey == "" {
		return nil, status.Error(codes.InvalidArgument, "stream_key is required")
	}
	if req.GetStartTimeMs() <= 0 || req.GetEndTimeMs() <= 0 {
		return nil, status.Error(
			codes.InvalidArgument,
			"start_time_ms and end_time_ms are required",
		)
	}
	if req.GetEndTimeMs() < req.GetStartTimeMs() {
		return nil, status.Error(
			codes.InvalidArgument,
			"end_time_ms must be greater than or equal to start_time_ms",
		)
	}
	chunks, err := s.repo.ListStrategyIndicatorChunksV2(
		ctx,
		repository.StrategyIndicatorChunkFilter{
			SessionID:     sessionID,
			StreamKey:     streamKey,
			IndicatorKeys: trimNonEmptyStrings(req.GetIndicatorKeys()),
			StartTimeMS:   req.GetStartTimeMs(),
			EndTimeMS:     req.GetEndTimeMs(),
		},
	)
	if err != nil {
		return nil, mapRepoErr(err)
	}
	out := make([]*portfoliov1.StrategyIndicatorChunkV2, 0, len(chunks))
	for _, chunk := range chunks {
		out = append(out, strategyIndicatorChunkV2ToProto(chunk))
	}
	return &portfoliov1.ListStrategyIndicatorChunksV2Response{Chunks: out}, nil
}

func (s *PortfolioGRPCService) requireStrategyIndicatorSession(ctx context.Context, sessionID string, userID int64) (domain.StrategySession, string, error) {
	if err := requireUserID(userID); err != nil {
		return domain.StrategySession{}, "", err
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return domain.StrategySession{}, "", status.Error(codes.InvalidArgument, "session_id is required")
	}
	session, err := s.repo.GetSession(ctx, sessionID, userID)
	if err != nil {
		return domain.StrategySession{}, "", mapRepoErr(err)
	}
	return session, sessionID, nil
}

func strategyIndicatorDefinitionsV2FromProto(
	sessionID string,
	strategyID int64,
	in []*portfoliov1.StrategyIndicatorDefinitionV2,
) (
	[]domain.StrategyIndicatorDefinitionV2,
	map[string]string,
	error,
) {
	out := make([]domain.StrategyIndicatorDefinitionV2, 0, len(in))
	types := make(map[string]string, len(in))
	for index, definition := range in {
		if definition == nil {
			return nil, nil, status.Errorf(
				codes.InvalidArgument,
				"definition[%d] is required",
				index,
			)
		}
		streamKey := strings.TrimSpace(definition.GetStreamKey())
		indicatorKey := strings.TrimSpace(definition.GetIndicatorKey())
		indicatorType := strings.TrimSpace(
			strings.ToLower(definition.GetType()),
		)
		pane := strings.TrimSpace(definition.GetPane())
		if streamKey == "" || indicatorKey == "" ||
			indicatorType == "" || pane == "" {
			return nil, nil, status.Errorf(
				codes.InvalidArgument,
				"definition[%d] stream_key, indicator_key, type, and pane are required",
				index,
			)
		}
		if definition.GetProtocolVersion() != 2 {
			return nil, nil, status.Errorf(
				codes.InvalidArgument,
				"definition[%d] protocol_version must be 2",
				index,
			)
		}
		switch indicatorType {
		case "line", "histogram", "marker":
		default:
			return nil, nil, status.Errorf(
				codes.InvalidArgument,
				"definition[%d] type is invalid",
				index,
			)
		}
		typeKey := streamKey + "\x00" + indicatorKey
		if _, duplicate := types[typeKey]; duplicate {
			return nil, nil, status.Errorf(
				codes.InvalidArgument,
				"definition[%d] stream/key is duplicated",
				index,
			)
		}
		configJSON := strings.TrimSpace(definition.GetConfigJson())
		if configJSON == "" {
			configJSON = "{}"
		}
		var config map[string]json.RawMessage
		if json.Unmarshal([]byte(configJSON), &config) != nil ||
			config == nil {
			return nil, nil, status.Errorf(
				codes.InvalidArgument,
				"definition[%d] config_json must be a JSON object",
				index,
			)
		}
		types[typeKey] = indicatorType
		out = append(out, domain.StrategyIndicatorDefinitionV2{
			SessionID:       sessionID,
			StrategyID:      strategyID,
			StreamKey:       streamKey,
			IndicatorKey:    indicatorKey,
			Name:            strings.TrimSpace(definition.GetName()),
			Type:            indicatorType,
			Pane:            pane,
			Color:           strings.TrimSpace(definition.GetColor()),
			Unit:            strings.TrimSpace(definition.GetUnit()),
			Description:     strings.TrimSpace(definition.GetDescription()),
			ConfigJSON:      configJSON,
			ProtocolVersion: 2,
		})
	}
	return out, types, nil
}

func strategyIndicatorChunksV2FromProto(
	sessionID string,
	in []*portfoliov1.StrategyIndicatorChunkV2,
	definitionTypes map[string]string,
) ([]domain.StrategyIndicatorChunkV2, error) {
	out := make([]domain.StrategyIndicatorChunkV2, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for index, chunk := range in {
		if chunk == nil {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] is required",
				index,
			)
		}
		streamKey := strings.TrimSpace(chunk.GetStreamKey())
		indicatorKey := strings.TrimSpace(chunk.GetIndicatorKey())
		if streamKey == "" || indicatorKey == "" {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] stream_key and indicator_key are required",
				index,
			)
		}
		if chunk.GetProtocolVersion() != 2 {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] protocol_version must be 2",
				index,
			)
		}
		if chunk.GetFinalized() {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] must be saved open and finalized explicitly",
				index,
			)
		}
		if chunk.GetChunkIndex() > maxIndicatorChunkIndexV2 {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] chunk_index exceeds database integer range",
				index,
			)
		}
		count := chunk.GetCount()
		if count == 0 || count > 1024 {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] count must be between 1 and 1024",
				index,
			)
		}
		wantStartSequence := uint64(chunk.GetChunkIndex()) * 1024
		if chunk.GetStartSequence() != wantStartSequence {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] start_sequence must equal chunk_index * 1024",
				index,
			)
		}
		if chunk.GetEndSequence() !=
			chunk.GetStartSequence()+uint64(count)-1 {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] end_sequence does not match count",
				index,
			)
		}
		if chunk.GetRevision() != uint64(count) {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] revision must equal count",
				index,
			)
		}
		times := chunk.GetTimesMs()
		if len(times) != int(count) {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] times_ms cardinality must equal count",
				index,
			)
		}
		if chunk.GetIntervalMs() <= 0 {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] interval_ms must be positive",
				index,
			)
		}
		for timeIndex, timeMS := range times {
			if timeMS <= 0 {
				return nil, status.Errorf(
					codes.InvalidArgument,
					"chunk[%d] times_ms[%d] must be positive",
					index,
					timeIndex,
				)
			}
			if timeIndex > 0 && timeMS <= times[timeIndex-1] {
				return nil, status.Errorf(
					codes.InvalidArgument,
					"chunk[%d] times_ms must strictly increase",
					index,
				)
			}
		}
		if chunk.GetStartTimeMs() != times[0] ||
			chunk.GetEndTimeMs() != times[len(times)-1] {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] start/end time must match times_ms",
				index,
			)
		}
		scalars := chunk.GetScalarValues()
		if len(scalars) != 0 && len(scalars) != int(count) {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] scalar_values cardinality must be zero or count",
				index,
			)
		}
		indicatorType := definitionTypes[streamKey+"\x00"+indicatorKey]
		if indicatorType == "" {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] has no matching indicator definition",
				index,
			)
		}
		if indicatorType == "marker" && len(scalars) != 0 {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] marker indicator cannot contain scalar_values",
				index,
			)
		}
		if (indicatorType == "line" || indicatorType == "histogram") &&
			len(scalars) != int(count) {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] scalar indicator must contain count scalar_values",
				index,
			)
		}
		if (indicatorType == "line" || indicatorType == "histogram") &&
			len(chunk.GetMarkers()) != 0 {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] scalar indicator cannot contain markers",
				index,
			)
		}
		domainScalars := make([]*float64, len(scalars))
		for scalarIndex, scalar := range scalars {
			if scalar != nil && scalar.Value != nil {
				value := scalar.GetValue()
				if math.IsNaN(value) || math.IsInf(value, 0) {
					return nil, status.Errorf(
						codes.InvalidArgument,
						"chunk[%d] scalar_values[%d] must be finite",
						index,
						scalarIndex,
					)
				}
				domainScalars[scalarIndex] = &value
			}
		}
		domainMarkers := make(
			[]domain.StrategyIndicatorMarkerV2,
			0,
			len(chunk.GetMarkers()),
		)
		for markerIndex, marker := range chunk.GetMarkers() {
			if marker == nil {
				return nil, status.Errorf(
					codes.InvalidArgument,
					"chunk[%d] marker[%d] is required",
					index,
					markerIndex,
				)
			}
			if marker.GetSequence() < chunk.GetStartSequence() ||
				marker.GetSequence() > chunk.GetEndSequence() {
				return nil, status.Errorf(
					codes.InvalidArgument,
					"chunk[%d] marker[%d] sequence is outside chunk",
					index,
					markerIndex,
				)
			}
			wantOffset := uint32(
				marker.GetSequence() - chunk.GetStartSequence(),
			)
			if marker.GetOffset() != wantOffset ||
				marker.GetTimeMs() != times[wantOffset] {
				return nil, status.Errorf(
					codes.InvalidArgument,
					"chunk[%d] marker[%d] offset/time mismatch",
					index,
					markerIndex,
				)
			}
			var price *float64
			if marker.Price != nil {
				value := marker.GetPrice()
				if math.IsNaN(value) || math.IsInf(value, 0) {
					return nil, status.Errorf(
						codes.InvalidArgument,
						"chunk[%d] marker[%d] price must be finite",
						index,
						markerIndex,
					)
				}
				price = &value
			}
			position := strings.TrimSpace(marker.GetPosition())
			switch position {
			case "", "aboveBar", "belowBar", "inBar":
			default:
				return nil, status.Errorf(
					codes.InvalidArgument,
					"chunk[%d] marker[%d] position is invalid",
					index,
					markerIndex,
				)
			}
			shape := strings.TrimSpace(marker.GetShape())
			switch shape {
			case "", "circle", "square", "arrowUp", "arrowDown":
			default:
				return nil, status.Errorf(
					codes.InvalidArgument,
					"chunk[%d] marker[%d] shape is invalid",
					index,
					markerIndex,
				)
			}
			domainMarkers = append(
				domainMarkers,
				domain.StrategyIndicatorMarkerV2{
					Sequence: marker.GetSequence(),
					Offset:   marker.GetOffset(),
					TimeMS:   marker.GetTimeMs(),
					Text:     marker.GetText(),
					Price:    price,
					Color:    marker.GetColor(),
					Position: position,
					Shape:    shape,
				},
			)
		}
		key := fmt.Sprintf(
			"%s\x00%s\x00%d",
			streamKey,
			indicatorKey,
			chunk.GetChunkIndex(),
		)
		if _, duplicate := seen[key]; duplicate {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"chunk[%d] stream/key/index is duplicated",
				index,
			)
		}
		seen[key] = struct{}{}
		out = append(out, domain.StrategyIndicatorChunkV2{
			SessionID:       sessionID,
			StreamKey:       streamKey,
			IndicatorKey:    indicatorKey,
			ChunkIndex:      chunk.GetChunkIndex(),
			StartSequence:   chunk.GetStartSequence(),
			EndSequence:     chunk.GetEndSequence(),
			StartTimeMS:     chunk.GetStartTimeMs(),
			EndTimeMS:       chunk.GetEndTimeMs(),
			IntervalMS:      chunk.GetIntervalMs(),
			Count:           count,
			TimesMS:         append([]int64(nil), times...),
			ScalarValues:    domainScalars,
			Markers:         domainMarkers,
			Revision:        chunk.GetRevision(),
			Finalized:       false,
			ProtocolVersion: 2,
		})
	}
	return out, nil
}

func strategyIndicatorDefinitionV2ToProto(
	definition domain.StrategyIndicatorDefinitionV2,
) *portfoliov1.StrategyIndicatorDefinitionV2 {
	return &portfoliov1.StrategyIndicatorDefinitionV2{
		SessionId:       definition.SessionID,
		StrategyId:      definition.StrategyID,
		StreamKey:       definition.StreamKey,
		IndicatorKey:    definition.IndicatorKey,
		Name:            definition.Name,
		Type:            definition.Type,
		Pane:            definition.Pane,
		Color:           definition.Color,
		Unit:            definition.Unit,
		Description:     definition.Description,
		ConfigJson:      definition.ConfigJSON,
		ProtocolVersion: definition.ProtocolVersion,
	}
}

func strategyIndicatorChunkV2ToProto(
	chunk domain.StrategyIndicatorChunkV2,
) *portfoliov1.StrategyIndicatorChunkV2 {
	scalars := make(
		[]*portfoliov1.NullableDoubleV2,
		len(chunk.ScalarValues),
	)
	for index, value := range chunk.ScalarValues {
		scalars[index] = &portfoliov1.NullableDoubleV2{}
		if value != nil {
			cloned := *value
			scalars[index].Value = &cloned
		}
	}
	markers := make(
		[]*portfoliov1.StrategyIndicatorMarkerV2,
		0,
		len(chunk.Markers),
	)
	for _, marker := range chunk.Markers {
		out := &portfoliov1.StrategyIndicatorMarkerV2{
			Sequence: marker.Sequence,
			Offset:   marker.Offset,
			TimeMs:   marker.TimeMS,
			Text:     marker.Text,
			Color:    marker.Color,
			Position: marker.Position,
			Shape:    marker.Shape,
		}
		if marker.Price != nil {
			price := *marker.Price
			out.Price = &price
		}
		markers = append(markers, out)
	}
	return &portfoliov1.StrategyIndicatorChunkV2{
		SessionId:       chunk.SessionID,
		StreamKey:       chunk.StreamKey,
		IndicatorKey:    chunk.IndicatorKey,
		ChunkIndex:      chunk.ChunkIndex,
		StartSequence:   chunk.StartSequence,
		EndSequence:     chunk.EndSequence,
		StartTimeMs:     chunk.StartTimeMS,
		EndTimeMs:       chunk.EndTimeMS,
		IntervalMs:      chunk.IntervalMS,
		Count:           chunk.Count,
		TimesMs:         append([]int64(nil), chunk.TimesMS...),
		ScalarValues:    scalars,
		Markers:         markers,
		Revision:        chunk.Revision,
		Finalized:       chunk.Finalized,
		ProtocolVersion: chunk.ProtocolVersion,
	}
}

func trimNonEmptyStrings(in []string) []string {
	out := make([]string, 0, len(in))
	for _, item := range in {
		item = strings.TrimSpace(item)
		if item != "" {
			out = append(out, item)
		}
	}
	return out
}

func toProtoFieldDiff(diff domain.FieldDiff) *portfoliov1.FieldDiffEntry {
	thresholdJSON := ""
	if diff.Threshold != nil {
		if b, err := json.Marshal(diff.Threshold); err == nil {
			thresholdJSON = string(b)
		}
	}
	return &portfoliov1.FieldDiffEntry{
		Field:         diff.Field,
		Severity:      string(diff.Severity),
		Exchange:      diff.Exchange,
		Local:         diff.Local,
		DiffAbs:       diff.DiffAbs,
		DiffRatio:     diff.DiffRatio,
		ThresholdJson: thresholdJSON,
		Passed:        diff.Passed,
	}
}

func toProtoSession(s domain.StrategySession) *portfoliov1.StrategySessionEntry {
	e := &portfoliov1.StrategySessionEntry{
		SessionId:                    s.SessionID,
		PortfolioId:                  s.PortfolioID,
		StrategyId:                   s.StrategyID,
		Environment:                  int32(s.Environment),
		Status:                       s.Status,
		Interval:                     s.Interval,
		BarsProcessed:                int32(s.BarsProcessed),
		Error:                        s.Error,
		CreatedAt:                    timestamppb.New(s.CreatedAt),
		UserId:                       s.UserID,
		RuntimeId:                    s.RuntimeID,
		RuntimeSource:                s.RuntimeSource,
		RuntimeName:                  s.RuntimeName,
		SessionType:                  normalizeServiceSessionType(s.Environment, s.SessionType),
		RuntimeVersion:               normalizeServiceRuntimeVersion(s.RuntimeVersion),
		SessionName:                  s.SessionName,
		LaunchOperationId:            s.LaunchOperationID,
		ErrorCode:                    s.ErrorCode,
		ErrorMessage:                 s.ErrorMessage,
		ErrorDetailJson:              s.ErrorDetailJSON,
		IndicatorFinalizationPending: s.IndicatorFinalizationPending,
	}
	e.TargetLeverageFacts = make([]*portfoliov1.SessionTargetFact, 0, len(s.TargetLeverageFacts))
	for _, fact := range s.TargetLeverageFacts {
		e.TargetLeverageFacts = append(e.TargetLeverageFacts, toProtoSessionTargetLeverageFact(fact))
	}
	if !s.StartedAt.IsZero() {
		e.StartedAt = timestamppb.New(s.StartedAt)
	}
	if s.StartTimeMs != nil {
		e.StartTimeMs = *s.StartTimeMs
	}
	if s.EndTimeMs != nil {
		e.EndTimeMs = *s.EndTimeMs
	}
	if s.CompletedAt != nil {
		e.CompletedAt = timestamppb.New(*s.CompletedAt)
	}
	return e
}

func normalizeServiceRuntimeVersion(version string) string {
	version = strings.TrimSpace(version)
	if version == "" {
		return defaultRuntimeVersion
	}
	return version
}

func normalizeServiceRuntimeProfile(profile string) string {
	profile = strings.TrimSpace(profile)
	if profile == "" {
		return defaultRuntimeProfile
	}
	return profile
}

func normalizeServiceSessionType(env domain.Environment, sessionType string) string {
	sessionType = strings.TrimSpace(sessionType)
	if sessionType != "" {
		return sessionType
	}
	if env == domain.EnvironmentDemo {
		return sessionTypeDemo
	}
	return sessionTypeBacktest
}

func mapRepoErr(err error) error {
	if errors.Is(err, repository.ErrNotFound) {
		return status.Error(codes.NotFound, "resource not found")
	}
	if errors.Is(err, repository.ErrConflict) {
		return status.Error(codes.FailedPrecondition, "resource conflict")
	}
	return status.Errorf(codes.Unavailable, "repository error: %v", err)
}

func mapStrategyErr(err error) error {
	if errors.Is(err, repository.ErrNotFound) {
		return status.Error(codes.NotFound, "strategy not found")
	}
	return status.Errorf(codes.Internal, "repository error: %v", err)
}

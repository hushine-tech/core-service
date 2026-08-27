package service

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/exchange/binance"
	incomedomain "github.com/hushine-tech/core-service/internal/income"
	"github.com/hushine-tech/core-service/internal/repository"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *stubRepo) FindSessionVenueAt(context.Context, int64, time.Time) (incomedomain.SessionVenue, error) {
	return incomedomain.SessionVenue{}, errors.New("not implemented")
}

func (s *stubRepo) FindBacktestSessionVenue(context.Context, int64, string, adapter.Route, time.Time) (incomedomain.SessionVenue, error) {
	return incomedomain.SessionVenue{}, errors.New("not implemented")
}

func (s *stubRepo) UpsertAndApply(context.Context, incomedomain.ApplyRequest) (incomedomain.Entry, incomedomain.ApplyOutcome, error) {
	return incomedomain.Entry{}, incomedomain.ApplyOutcome{}, errors.New("not implemented")
}

func (s *stubRepo) ListAfter(context.Context, string, int64, int) ([]incomedomain.Entry, error) {
	return nil, errors.New("not implemented")
}

type incomeServiceRepo struct {
	stubRepo
	session         domain.StrategySession
	route           adapter.Route
	owner           incomedomain.SessionVenue
	listEntries     []incomedomain.Entry
	listCalls       int
	lastListSession string
	lastListAfter   int64
	lastListLimit   int
	backtestLookups int
	applyRequests   []incomedomain.ApplyRequest
	walletEffects   int
	entriesByKey    map[string]incomedomain.Entry
	nextIncomeEntry int64
}

func (r *incomeServiceRepo) GetSession(_ context.Context, sessionID string, userID int64) (domain.StrategySession, error) {
	if r.session.SessionID != sessionID || r.session.UserID != userID {
		return domain.StrategySession{}, repository.ErrNotFound
	}
	return r.session, nil
}

func (r *incomeServiceRepo) ListAfter(_ context.Context, sessionID string, afterIncomeEntryID int64, limit int) ([]incomedomain.Entry, error) {
	r.listCalls++
	r.lastListSession = sessionID
	r.lastListAfter = afterIncomeEntryID
	r.lastListLimit = limit
	entries := make([]incomedomain.Entry, 0, limit)
	for _, entry := range r.listEntries {
		if entry.SessionID == sessionID && entry.IncomeEntryID > afterIncomeEntryID {
			entries = append(entries, entry)
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].IncomeEntryID < entries[j].IncomeEntryID })
	if len(entries) > limit {
		entries = entries[:limit]
	}
	return entries, nil
}

func (r *incomeServiceRepo) FindSessionVenueAt(context.Context, int64, time.Time) (incomedomain.SessionVenue, error) {
	return incomedomain.SessionVenue{}, errors.New("exchange occurrence ownership is not used by Backtest RPC tests")
}

func (r *incomeServiceRepo) FindBacktestSessionVenue(
	_ context.Context,
	userID int64,
	sessionID string,
	route adapter.Route,
	fundingTime time.Time,
) (incomedomain.SessionVenue, error) {
	r.backtestLookups++
	if userID != r.session.UserID || sessionID != r.session.SessionID || r.session.Status != "running" ||
		r.session.Environment != domain.EnvironmentBacktest || route != r.route || r.owner.SessionID != sessionID ||
		r.session.StartTimeMs == nil || r.session.EndTimeMs == nil ||
		fundingTime.UnixMilli() < *r.session.StartTimeMs || fundingTime.UnixMilli() >= *r.session.EndTimeMs {
		return incomedomain.SessionVenue{}, fmt.Errorf("%w: Backtest Session/Venue is not eligible", incomedomain.ErrIntegrity)
	}
	return r.owner, nil
}

func (r *incomeServiceRepo) UpsertAndApply(
	ctx context.Context,
	request incomedomain.ApplyRequest,
) (incomedomain.Entry, incomedomain.ApplyOutcome, error) {
	if _, err := r.FindBacktestSessionVenue(
		ctx, request.UserID, request.Entry.SessionID, request.Route, request.Entry.OccurredAt,
	); err != nil {
		return incomedomain.Entry{}, incomedomain.ApplyOutcome{}, err
	}
	r.applyRequests = append(r.applyRequests, request)
	if r.entriesByKey == nil {
		r.entriesByKey = make(map[string]incomedomain.Entry)
	}
	if existing, ok := r.entriesByKey[request.Entry.SettlementKey]; ok {
		return existing, incomedomain.ApplyOutcome{}, nil
	}
	if r.nextIncomeEntry == 0 {
		r.nextIncomeEntry = 700
	}
	r.nextIncomeEntry++
	request.Entry.IncomeEntryID = r.nextIncomeEntry
	r.entriesByKey[request.Entry.SettlementKey] = request.Entry
	r.walletEffects++
	return request.Entry, incomedomain.ApplyOutcome{Created: true, Applied: true}, nil
}

func TestListVenueIncomeEntriesRequiresOwningExactSession(t *testing.T) {
	repo := &incomeServiceRepo{session: domain.StrategySession{SessionID: "session-owned", UserID: 41}}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	for _, request := range []*portfoliov1.ListVenueIncomeEntriesRequest{
		{UserId: 42, SessionId: "session-owned", Limit: 20},
		{UserId: 41, SessionId: "session-other", Limit: 20},
	} {
		_, err := svc.ListVenueIncomeEntries(context.Background(), request)
		if status.Code(err) != codes.NotFound {
			t.Fatalf("unauthorized exact Session code = %s, err=%v", status.Code(err), err)
		}
	}
	if repo.listCalls != 0 {
		t.Fatalf("unauthorized requests reached Income listing %d times", repo.listCalls)
	}
}

func TestListVenueIncomeEntriesUsesAscendingCursorAndHardMaximum(t *testing.T) {
	repo := &incomeServiceRepo{session: domain.StrategySession{SessionID: "session-page", UserID: 51}}
	occurredAt := time.Date(2024, 2, 3, 4, 5, 6, 789000000, time.UTC)
	for id := int64(1); id <= 520; id++ {
		exchangeAmount := "1.000000000000000011"
		repo.listEntries = append(repo.listEntries, incomedomain.Entry{
			IncomeEntryID: id, SessionID: "session-page", VenueID: 81, IncomeType: "FUNDING_FEE",
			Source: incomedomain.SourceExchange, ExternalTransactionID: fmt.Sprintf("tran-%d", id),
			SettlementKey: fmt.Sprintf("settlement-%d", id), Symbol: "BTCUSDT", Asset: "USDT",
			OccurredAt: occurredAt, CalculatedAmountDecimal: "1.000000000000000001",
			ExchangeAmountDecimal: &exchangeAmount, AppliedAmountDecimal: exchangeAmount,
			ReconciliationDeltaDecimal: "0.000000000000000010",
			CalculationDetails:         []byte(`[{"signed_qty_decimal":"0.100000000000000001"}]`),
			Status:                     incomedomain.EntryConfirmed,
		})
	}
	repo.listEntries = append(repo.listEntries, incomedomain.Entry{IncomeEntryID: 521, SessionID: "session-other"})
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	response, err := svc.ListVenueIncomeEntries(context.Background(), &portfoliov1.ListVenueIncomeEntriesRequest{
		UserId: 51, SessionId: "session-page", AfterIncomeEntryId: 10, Limit: 999,
	})
	if err != nil {
		t.Fatalf("ListVenueIncomeEntries: %v", err)
	}
	if len(response.GetEntries()) != 500 || response.GetEntries()[0].GetIncomeEntryId() != 11 ||
		response.GetEntries()[499].GetIncomeEntryId() != 510 || response.GetNextAfterIncomeEntryId() != 510 {
		t.Fatalf("Income page bounds/cursor = len:%d first:%d last:%d next:%d",
			len(response.GetEntries()), response.GetEntries()[0].GetIncomeEntryId(),
			response.GetEntries()[len(response.GetEntries())-1].GetIncomeEntryId(), response.GetNextAfterIncomeEntryId())
	}
	first := response.GetEntries()[0]
	if first.GetCalculatedAmountDecimal() != "1.000000000000000001" ||
		first.GetExchangeAmountDecimal() != "1.000000000000000011" ||
		first.GetCalculationDetailsJson() != `[{"signed_qty_decimal":"0.100000000000000001"}]` ||
		first.GetOccurredAt().AsTime() != occurredAt {
		t.Fatalf("typed exact Income entry = %+v", first)
	}
	if repo.lastListSession != "session-page" || repo.lastListAfter != 10 || repo.lastListLimit != 500 {
		t.Fatalf("repository page request = session:%q after:%d limit:%d", repo.lastListSession, repo.lastListAfter, repo.lastListLimit)
	}
}

func TestListVenueIncomeEntriesKeepsCursorStableOnEmptyPage(t *testing.T) {
	repo := &incomeServiceRepo{session: domain.StrategySession{SessionID: "session-empty", UserID: 61}}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	response, err := svc.ListVenueIncomeEntries(context.Background(), &portfoliov1.ListVenueIncomeEntriesRequest{
		UserId: 61, SessionId: "session-empty", AfterIncomeEntryId: 987, Limit: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.GetEntries()) != 0 || response.GetNextAfterIncomeEntryId() != 987 {
		t.Fatalf("empty Income page = entries:%d next:%d", len(response.GetEntries()), response.GetNextAfterIncomeEntryId())
	}
}

func TestListVenueIncomeEntriesDoesNotCrossPendingCursorGapAtPageBoundary(t *testing.T) {
	repo := &incomeServiceRepo{
		session: domain.StrategySession{SessionID: "session-gap", UserID: 62},
		listEntries: []incomedomain.Entry{
			{IncomeEntryID: 10, SessionID: "session-gap", Status: incomedomain.EntryConfirmed},
			{IncomeEntryID: 11, SessionID: "session-gap", Status: incomedomain.EntryPendingActual},
			{IncomeEntryID: 12, SessionID: "session-gap", Status: incomedomain.EntryConfirmed},
		},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	first, err := svc.ListVenueIncomeEntries(context.Background(), &portfoliov1.ListVenueIncomeEntriesRequest{
		UserId: 62, SessionId: "session-gap", AfterIncomeEntryId: 9, Limit: 1,
	})
	if err != nil {
		t.Fatalf("list page before pending boundary: %v", err)
	}
	if len(first.GetEntries()) != 1 || first.GetEntries()[0].GetIncomeEntryId() != 10 || first.GetNextAfterIncomeEntryId() != 10 {
		t.Fatalf("first page = %+v", first)
	}

	blocked, err := svc.ListVenueIncomeEntries(context.Background(), &portfoliov1.ListVenueIncomeEntriesRequest{
		UserId: 62, SessionId: "session-gap", AfterIncomeEntryId: 10, Limit: 10,
	})
	if err != nil {
		t.Fatalf("list blocked page: %v", err)
	}
	if len(blocked.GetEntries()) != 0 || blocked.GetNextAfterIncomeEntryId() != 10 {
		t.Fatalf("blocked page crossed pending ID 11: %+v", blocked)
	}

	repo.listEntries[1].Status = incomedomain.EntryConfirmed
	unblocked, err := svc.ListVenueIncomeEntries(context.Background(), &portfoliov1.ListVenueIncomeEntriesRequest{
		UserId: 62, SessionId: "session-gap", AfterIncomeEntryId: 10, Limit: 10,
	})
	if err != nil {
		t.Fatalf("list unblocked page: %v", err)
	}
	if len(unblocked.GetEntries()) != 2 || unblocked.GetEntries()[0].GetIncomeEntryId() != 11 ||
		unblocked.GetEntries()[1].GetIncomeEntryId() != 12 || unblocked.GetNextAfterIncomeEntryId() != 12 {
		t.Fatalf("unblocked page = %+v", unblocked)
	}
}

type incomeRPCHarness struct {
	service     *PortfolioGRPCService
	repo        *incomeServiceRepo
	route       adapter.Route
	fundingTime time.Time
	calculator  *incomeServiceFundingCalculator
}

type incomeServiceFundingCalculator struct {
	delegate adapter.FundingSettlementCalculator
	calls    int
}

func (c *incomeServiceFundingCalculator) CalculateFundingSettlement(
	ctx context.Context,
	request adapter.FundingSettlementRequest,
) (adapter.FundingSettlementResult, error) {
	c.calls++
	return c.delegate.CalculateFundingSettlement(ctx, request)
}

type incomeServiceFundingFactory struct {
	adapter.Factory
	calculator adapter.FundingSettlementCalculator
}

func (f incomeServiceFundingFactory) FundingSettlementCalculator() (adapter.FundingSettlementCalculator, error) {
	return f.calculator, nil
}

func newIncomeRPCHarness(t *testing.T) incomeRPCHarness {
	t.Helper()
	start := time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2024, 3, 2, 0, 0, 0, 0, time.UTC)
	fundingTime := time.Date(2024, 3, 1, 8, 0, 0, 123000000, time.UTC)
	startMS, endMS := start.UnixMilli(), end.UnixMilli()
	route := adapter.Route{
		VenueID: 91, Exchange: domain.ExchangeBinance,
		Environment: domain.EnvironmentBacktest, Market: domain.MarketPerpetualFutures,
	}
	repo := &incomeServiceRepo{
		session: domain.StrategySession{
			SessionID: "backtest-session", UserID: 71, PortfolioID: 72,
			Environment: domain.EnvironmentBacktest, Status: "running",
			StartTimeMs: &startMS, EndTimeMs: &endMS,
		},
		route: route,
		owner: incomedomain.SessionVenue{
			SessionID: "backtest-session", UserID: 71, PortfolioID: 72, VenueID: route.VenueID,
			Exchange: int16(route.Exchange), Environment: int16(route.Environment), Market: int16(route.Market),
			MarginMode: int16(domain.MarginModeCross), PositionMode: int16(domain.PositionModeOneWay),
		},
	}
	registry := adapter.NewRegistry()
	baseFactory := binance.NewBacktestFactory(route)
	baseCalculator, err := baseFactory.FundingSettlementCalculator()
	if err != nil {
		t.Fatalf("create Binance Backtest Funding calculator: %v", err)
	}
	calculator := &incomeServiceFundingCalculator{delegate: baseCalculator}
	registry.Register(route.Implementation(), incomeServiceFundingFactory{Factory: baseFactory, calculator: calculator})
	coordinator := incomedomain.NewCoordinator(registry, repo, incomedomain.NewPositionProjector(), incomedomain.CoordinatorConfig{})
	return incomeRPCHarness{
		service:     NewPortfolioGRPCService(repo, nil, nil, nil, WithIncomeCoordinator(coordinator)),
		repo:        repo,
		route:       route,
		fundingTime: fundingTime,
		calculator:  calculator,
	}
}

func (h incomeRPCHarness) request() *portfoliov1.SettleBacktestFundingRequest {
	return &portfoliov1.SettleBacktestFundingRequest{
		UserId: 71, SessionId: "backtest-session", PositionMode: "ONE_WAY",
		Fact: &portfoliov1.FundingFact{
			VenueId: h.route.VenueID, Exchange: int32(h.route.Exchange), Market: int32(h.route.Market),
			Symbol: "BTCUSDT", FundingTime: timestamppb.New(h.fundingTime),
			FundingRateDecimal: "0.0001", MarkPriceDecimal: "100", SettlementAsset: "USDT",
		},
		PositionLegs: []*portfoliov1.FundingPositionLegFact{{
			Symbol: "BTCUSDT", PositionSide: portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_BOTH, MarginMode: "cross", SignedQtyDecimal: "2",
		}},
	}
}

func TestSettleBacktestFundingReturnsExactTypedEntryAndIsIdempotent(t *testing.T) {
	h := newIncomeRPCHarness(t)
	request := h.request()
	first, err := h.service.SettleBacktestFunding(context.Background(), request)
	if err != nil {
		t.Fatalf("first SettleBacktestFunding: %v", err)
	}
	equivalent := h.request()
	equivalent.PositionMode = " one-way "
	equivalent.Fact.Symbol = " btcusdt "
	equivalent.Fact.SettlementAsset = " usdt "
	equivalent.PositionLegs[0].Symbol = " btcusdt "
	equivalent.PositionLegs[0].MarginMode = " CROSS "
	second, err := h.service.SettleBacktestFunding(context.Background(), equivalent)
	if err != nil {
		t.Fatalf("repeat SettleBacktestFunding: %v", err)
	}
	if first.GetEntry().GetIncomeEntryId() != 701 || second.GetEntry().GetIncomeEntryId() != 701 || h.repo.walletEffects != 1 {
		t.Fatalf("idempotent settlement = first:%+v second:%+v wallet_effects:%d", first.GetEntry(), second.GetEntry(), h.repo.walletEffects)
	}
	entry := first.GetEntry()
	if entry.GetSessionId() != "backtest-session" || entry.GetVenueId() != 91 || entry.GetSource() != "backtest" ||
		entry.GetStatus() != "calculated" || entry.GetCalculatedAmountDecimal() != "-0.02" ||
		entry.GetAppliedAmountDecimal() != "-0.02" || entry.GetExchangeAmountDecimal() != "" ||
		entry.GetOccurredAt().AsTime() != h.fundingTime {
		t.Fatalf("typed Backtest Income entry = %+v", entry)
	}
	if entry.GetCalculationDetailsJson() != `[{"symbol":"BTCUSDT","position_side":"BOTH","margin_mode":"cross","signed_qty_decimal":"2","funding_rate_decimal":"0.0001","mark_price_decimal":"100","calculated_amount_decimal":"-0.02","applied_amount_decimal":"-0.02","calculator_version":"binance-usdm-linear-v1"}]` {
		t.Fatalf("exact calculation details = %s", entry.GetCalculationDetailsJson())
	}
}

func TestSettleBacktestFundingRejectsIneligibleSessionBeforeMutation(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*incomeRPCHarness, *portfoliov1.SettleBacktestFundingRequest)
	}{
		{name: "Demo Session", mutate: func(h *incomeRPCHarness, _ *portfoliov1.SettleBacktestFundingRequest) {
			h.repo.session.Environment = domain.EnvironmentDemo
		}},
		{name: "Live Session", mutate: func(h *incomeRPCHarness, _ *portfoliov1.SettleBacktestFundingRequest) {
			h.repo.session.Environment = domain.EnvironmentLive
		}},
		{name: "non-running Session", mutate: func(h *incomeRPCHarness, _ *portfoliov1.SettleBacktestFundingRequest) {
			h.repo.session.Status = "stopped"
		}},
		{name: "wrong user", mutate: func(_ *incomeRPCHarness, request *portfoliov1.SettleBacktestFundingRequest) {
			request.UserId++
		}},
		{name: "wrong member Venue", mutate: func(_ *incomeRPCHarness, request *portfoliov1.SettleBacktestFundingRequest) {
			request.Fact.VenueId++
		}},
		{name: "before Backtest start", mutate: func(h *incomeRPCHarness, request *portfoliov1.SettleBacktestFundingRequest) {
			request.Fact.FundingTime = timestamppb.New(time.UnixMilli(*h.repo.session.StartTimeMs - 1))
		}},
		{name: "at Backtest end", mutate: func(h *incomeRPCHarness, request *portfoliov1.SettleBacktestFundingRequest) {
			request.Fact.FundingTime = timestamppb.New(time.UnixMilli(*h.repo.session.EndTimeMs))
		}},
		{name: "wrong exchange route", mutate: func(_ *incomeRPCHarness, request *portfoliov1.SettleBacktestFundingRequest) {
			request.Fact.Exchange = int32(domain.ExchangeOKX)
		}},
		{name: "Spot route", mutate: func(_ *incomeRPCHarness, request *portfoliov1.SettleBacktestFundingRequest) {
			request.Fact.Market = int32(domain.MarketSpot)
		}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			h := newIncomeRPCHarness(t)
			request := h.request()
			test.mutate(&h, request)
			_, err := h.service.SettleBacktestFunding(context.Background(), request)
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("ineligible Backtest code = %s, err=%v", status.Code(err), err)
			}
			if len(h.repo.applyRequests) != 0 || h.repo.walletEffects != 0 {
				t.Fatalf("ineligible Backtest mutated repository: requests=%d effects=%d", len(h.repo.applyRequests), h.repo.walletEffects)
			}
			if h.calculator.calls != 0 {
				t.Fatalf("ineligible Backtest reached calculator %d times", h.calculator.calls)
			}
		})
	}
}

func TestSettleBacktestFundingRejectsMissingOrAmbiguousLegsBeforeMutation(t *testing.T) {
	tests := []struct {
		name     string
		mutate   func(*portfoliov1.SettleBacktestFundingRequest)
		wantCode codes.Code
	}{
		{name: "missing legs", mutate: func(request *portfoliov1.SettleBacktestFundingRequest) {
			request.PositionLegs = nil
		}, wantCode: codes.InvalidArgument},
		{name: "duplicate leg", mutate: func(request *portfoliov1.SettleBacktestFundingRequest) {
			request.PositionLegs = append(request.PositionLegs, request.PositionLegs[0])
		}, wantCode: codes.FailedPrecondition},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			h := newIncomeRPCHarness(t)
			request := h.request()
			test.mutate(request)
			_, err := h.service.SettleBacktestFunding(context.Background(), request)
			if status.Code(err) != test.wantCode {
				t.Fatalf("invalid legs code = %s, want %s, err=%v", status.Code(err), test.wantCode, err)
			}
			if len(h.repo.applyRequests) != 0 || h.repo.walletEffects != 0 {
				t.Fatalf("invalid legs mutated repository: requests=%d effects=%d", len(h.repo.applyRequests), h.repo.walletEffects)
			}
		})
	}
}

package service

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/capability"
	"github.com/hushine-tech/core-service/internal/config"
	"github.com/hushine-tech/core-service/internal/credential"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/exchange/binance"
)

type countingSpotRulesReader struct {
	calls    int
	requests []adapter.SpotSymbolRulesSnapshotRequest
	snapshot adapter.SpotSymbolRulesSnapshot
	err      error
}

func (r *countingSpotRulesReader) ReadSpotSymbolRulesSnapshot(_ context.Context, req adapter.SpotSymbolRulesSnapshotRequest) (adapter.SpotSymbolRulesSnapshot, error) {
	r.calls++
	r.requests = append(r.requests, req)
	if r.err != nil {
		return r.snapshot, r.err
	}
	return r.snapshot, nil
}

type countingPortfolioSnapshotReader struct {
	calls    int
	requests []adapter.PortfolioSnapshotRequest
	snapshot adapter.PortfolioSnapshot
	err      error
}

type countingSpotRiskFactsReader struct {
	calls     int
	requests  []adapter.SpotRiskFactsRequest
	snapshots map[string]adapter.SpotRiskFactsSnapshot
	err       error
}

func (r *countingSpotRiskFactsReader) ReadSpotRiskFacts(_ context.Context, req adapter.SpotRiskFactsRequest) (adapter.SpotRiskFactsSnapshot, error) {
	r.calls++
	r.requests = append(r.requests, req)
	if r.err != nil {
		return adapter.SpotRiskFactsSnapshot{}, r.err
	}
	return r.snapshots[strings.ToUpper(strings.TrimSpace(req.Symbol))], nil
}

func (r *countingPortfolioSnapshotReader) ReadPortfolioSnapshot(_ context.Context, req adapter.PortfolioSnapshotRequest) (adapter.PortfolioSnapshot, error) {
	r.calls++
	r.requests = append(r.requests, req)
	if r.err != nil {
		return adapter.PortfolioSnapshot{}, r.err
	}
	return r.snapshot, nil
}

type countingLegacyRulesReader struct {
	calls int
	rules adapter.SymbolRules
}

func (r *countingLegacyRulesReader) ReadSymbolRules(_ context.Context, _ adapter.SymbolRulesRequest) (adapter.SymbolRules, error) {
	r.calls++
	return r.rules, nil
}

type spotPreflightHarness struct {
	service *PortfolioGRPCService
	repo    *stubRepo
	rules   *countingSpotRulesReader
	risk    *countingSpotRiskFactsReader
	account *countingPortfolioSnapshotReader
}

func newSpotPreflightHarness(t *testing.T, environment domain.Environment, flags config.SpotUSDTFlags, snapshot adapter.SpotSymbolRulesSnapshot, account *adapter.SpotAccountCapability) spotPreflightHarness {
	t.Helper()
	portfolioID := int64(11)
	venue := domain.Venue{
		VenueID:     22,
		UserID:      serviceTestUserID,
		PortfolioID: &portfolioID,
		Environment: environment,
		Exchange:    domain.ExchangeBinance,
		Market:      domain.MarketSpot,
		Status:      domain.VenueStatusActive,
		APIKey:      "spot-key",
	}
	var creds *credential.Manager
	if environment != domain.EnvironmentBacktest {
		var err error
		creds, err = credential.NewManager("12345678901234567890123456789012", "test-v1")
		if err != nil {
			t.Fatalf("credential manager: %v", err)
		}
		venue.CredentialInfo, err = creds.Encrypt(`{"api_key":"spot-key","api_secret":"spot-secret"}`)
		if err != nil {
			t.Fatalf("encrypt credential: %v", err)
		}
	}
	repo := &stubRepo{
		portfolio: domain.Portfolio{
			PortfolioID: portfolioID,
			UserID:      serviceTestUserID,
			Environment: environment,
			Status:      domain.PortfolioStatusActive,
		},
		venues: []domain.Venue{venue},
	}
	snapshot.Environment = environment
	rules := &countingSpotRulesReader{snapshot: snapshot}
	if account == nil {
		account = &adapter.SpotAccountCapability{CanTrade: true, AccountType: "SPOT", Permissions: []string{"SPOT"}}
	}
	accountReader := &countingPortfolioSnapshotReader{snapshot: adapter.PortfolioSnapshot{SpotAccount: account}}
	riskSnapshots := make(map[string]adapter.SpotRiskFactsSnapshot, len(snapshot.RulesBySymbol))
	for symbol, rule := range snapshot.RulesBySymbol {
		riskSnapshots[symbol] = adapter.SpotRiskFactsSnapshot{
			Rule: rule, AccountFilters: snapshot.AccountFilters,
			ReferencePriceDecimal: "50000", ReadAt: snapshot.ReadAt,
		}
	}
	riskReader := &countingSpotRiskFactsReader{snapshots: riskSnapshots}
	registry := adapter.NewRegistry()
	registry.Register(adapter.ImplementationRoute{
		Exchange: domain.ExchangeBinance, Environment: environment, Market: domain.MarketSpot,
	}, preflightFactory{
		credentialValidator:     preflightCredentialValidator{},
		portfolioSnapshotReader: accountReader,
		spotRulesSnapshotReader: rules,
		spotRiskFactsReader:     riskReader,
	})
	opts := []any{
		WithExchangeRegistry(registry),
		WithProductCapabilityPolicy(capability.NewPolicy(flags)),
	}
	if creds != nil {
		opts = append(opts, WithCredentialManager(creds))
	}
	return spotPreflightHarness{
		service: NewPortfolioGRPCService(repo, nil, nil, nil, opts...),
		repo:    repo,
		rules:   rules,
		risk:    riskReader,
		account: accountReader,
	}
}

func validSpotRule(symbol, baseAsset string) adapter.SpotSymbolRule {
	return adapter.SpotSymbolRule{
		Symbol:              symbol,
		Status:              "TRADING",
		BaseAsset:           baseAsset,
		QuoteAsset:          "USDT",
		BaseAssetPrecision:  8,
		QuoteAssetPrecision: 8,
		SpotTradingAllowed:  true,
		PermissionSets:      [][]string{{"SPOT"}},
		OrderTypes:          []string{"MARKET", "LIMIT"},
	}
}

func validSpotRulesSnapshot(environment domain.Environment, rules ...adapter.SpotSymbolRule) adapter.SpotSymbolRulesSnapshot {
	bySymbol := make(map[string]adapter.SpotSymbolRule, len(rules))
	for _, rule := range rules {
		bySymbol[rule.Symbol] = rule
	}
	return adapter.SpotSymbolRulesSnapshot{
		RulesBySymbol: bySymbol,
		ReadAt:        time.UnixMilli(1784000000000).UTC(),
		Endpoint:      "test://spot/exchangeInfo",
		Environment:   environment,
	}
}

func spotPreflightRequest(required ...*portfoliov1.RequiredSymbol) *portfoliov1.PreflightStrategySessionRequest {
	return &portfoliov1.PreflightStrategySessionRequest{
		UserId:      serviceTestUserID,
		PortfolioId: 11,
		RequiredRoutes: []*portfoliov1.RequiredRoute{{
			Exchange: int32(domain.ExchangeBinance),
			Market:   int32(domain.MarketSpot),
		}},
		RequiredSymbols: required,
	}
}

func requiredSpotTarget(symbol string, orderTypes ...string) *portfoliov1.RequiredSymbol {
	return &portfoliov1.RequiredSymbol{
		Exchange:           int32(domain.ExchangeBinance),
		Market:             int32(domain.MarketSpot),
		Symbol:             symbol,
		OrderTarget:        true,
		RequiredOrderTypes: orderTypes,
	}
}

func requireSpotPreflightIssue(t *testing.T, issues []*portfoliov1.PreflightIssue, symbol, code string) *portfoliov1.PreflightIssue {
	t.Helper()
	for _, issue := range issues {
		if issue.GetCode() == code && issue.GetSymbol() == symbol {
			if issue.GetVenueId() != 22 {
				t.Fatalf("issue %s/%s venue_id=%d, want 22", symbol, code, issue.GetVenueId())
			}
			return issue
		}
	}
	t.Fatalf("issue %s/%s not found: %+v", symbol, code, issues)
	return nil
}

func TestPreflightSpotUsesOneSnapshotAndValidatesEveryTarget(t *testing.T) {
	ethBTC := validSpotRule("ETHBTC", "ETH")
	ethBTC.QuoteAsset = "BTC"
	harness := newSpotPreflightHarness(t, domain.EnvironmentBacktest, config.SpotUSDTFlags{Backtest: true}, validSpotRulesSnapshot(
		domain.EnvironmentBacktest,
		validSpotRule("BTCUSDT", "BTC"),
		ethBTC,
	), nil)

	resp, err := harness.service.PreflightStrategySession(context.Background(), spotPreflightRequest(
		requiredSpotTarget("BTCUSDT", "MARKET"),
		requiredSpotTarget("ETHBTC", "MARKET"),
		requiredSpotTarget("MISSINGUSDT", "LIMIT"),
	))
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetOk() || harness.rules.calls != 1 {
		t.Fatalf("response=%#v rules calls=%d", resp, harness.rules.calls)
	}
	if harness.account.calls != 0 {
		t.Fatalf("Backtest account reader calls=%d, want zero network/account I/O", harness.account.calls)
	}
	wantSymbols := []string{"BTCUSDT", "ETHBTC", "MISSINGUSDT"}
	gotSymbols := append([]string(nil), harness.rules.requests[0].Symbols...)
	sort.Strings(gotSymbols)
	if !reflect.DeepEqual(gotSymbols, wantSymbols) {
		t.Fatalf("batched symbols=%v, want %v", gotSymbols, wantSymbols)
	}
	requireSpotPreflightIssue(t, resp.GetIssues(), "ETHBTC", "SPOT_QUOTE_UNSUPPORTED")
	requireSpotPreflightIssue(t, resp.GetIssues(), "MISSINGUSDT", "SPOT_SYMBOL_MISSING")
}

func TestPreflightSpotCapabilityMatrixRunsBeforeAdapterIO(t *testing.T) {
	tests := []struct {
		name        string
		environment domain.Environment
		flags       config.SpotUSDTFlags
		wantOK      bool
		wantCode    string
	}{
		{name: "all disabled backtest", environment: domain.EnvironmentBacktest, wantCode: capability.CodeSpotCapabilityDisabled},
		{name: "all disabled demo", environment: domain.EnvironmentDemo, wantCode: capability.CodeSpotCapabilityDisabled},
		{name: "backtest only admits backtest", environment: domain.EnvironmentBacktest, flags: config.SpotUSDTFlags{Backtest: true}, wantOK: true},
		{name: "backtest only rejects demo", environment: domain.EnvironmentDemo, flags: config.SpotUSDTFlags{Backtest: true}, wantCode: capability.CodeSpotCapabilityDisabled},
		{name: "demo only admits demo", environment: domain.EnvironmentDemo, flags: config.SpotUSDTFlags{Demo: true}, wantOK: true},
		{name: "demo only rejects backtest", environment: domain.EnvironmentBacktest, flags: config.SpotUSDTFlags{Demo: true}, wantCode: capability.CodeSpotCapabilityDisabled},
		{name: "live remains guarded", environment: domain.EnvironmentLive, flags: config.SpotUSDTFlags{Live: true}, wantCode: capability.CodeSpotLiveRolloutGuard},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			harness := newSpotPreflightHarness(t, tc.environment, tc.flags, validSpotRulesSnapshot(
				tc.environment, validSpotRule("BTCUSDT", "BTC"),
			), nil)
			resp, err := harness.service.PreflightStrategySession(context.Background(), spotPreflightRequest(requiredSpotTarget("BTCUSDT", "MARKET")))
			if err != nil {
				t.Fatal(err)
			}
			if resp.GetOk() != tc.wantOK {
				t.Fatalf("ok=%v issues=%+v, want %v", resp.GetOk(), resp.GetIssues(), tc.wantOK)
			}
			if tc.wantCode != "" {
				requireSpotPreflightIssue(t, resp.GetIssues(), "BTCUSDT", tc.wantCode)
				if harness.rules.calls != 0 || harness.account.calls != 0 {
					t.Fatalf("rejected route performed adapter I/O: rules=%d account=%d", harness.rules.calls, harness.account.calls)
				}
				return
			}
			if harness.rules.calls != 1 {
				t.Fatalf("admitted route rules calls=%d, want 1", harness.rules.calls)
			}
			wantAccountCalls := 0
			if tc.environment == domain.EnvironmentDemo {
				wantAccountCalls = 1
			}
			if harness.account.calls != wantAccountCalls {
				t.Fatalf("account calls=%d, want %d", harness.account.calls, wantAccountCalls)
			}
		})
	}
}

func TestPreflightSpotDebugPackageUsesOfflineCapabilityIndependently(t *testing.T) {
	tests := []struct {
		name     string
		flags    config.SpotUSDTFlags
		wantOK   bool
		wantCode string
	}{
		{
			name:   "offline admits debug facts while backtest is disabled",
			flags:  config.SpotUSDTFlags{Offline: true},
			wantOK: true,
		},
		{
			name:     "backtest does not substitute for offline",
			flags:    config.SpotUSDTFlags{Backtest: true},
			wantCode: capability.CodeSpotCapabilityDisabled,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			harness := newSpotPreflightHarness(
				t,
				domain.EnvironmentBacktest,
				tc.flags,
				validSpotRulesSnapshot(domain.EnvironmentBacktest, validSpotRule("BTCUSDT", "BTC")),
				nil,
			)
			req := spotPreflightRequest(requiredSpotTarget("BTCUSDT", "MARKET"))
			req.DebugPackage = true

			resp, err := harness.service.PreflightStrategySession(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			if resp.GetOk() != tc.wantOK {
				t.Fatalf("ok=%v issues=%+v, want %v", resp.GetOk(), resp.GetIssues(), tc.wantOK)
			}
			if tc.wantCode != "" {
				requireSpotPreflightIssue(t, resp.GetIssues(), "BTCUSDT", tc.wantCode)
				if harness.rules.calls != 0 {
					t.Fatalf("disabled offline debug performed metadata I/O: %d", harness.rules.calls)
				}
				return
			}
			if harness.rules.calls != 1 {
				t.Fatalf("offline debug metadata calls=%d, want 1", harness.rules.calls)
			}
		})
	}
}

func TestPreflightBacktestSpotReturnsImmutableRiskFactsWithoutPersisting(t *testing.T) {
	rule := validSpotRule("BTCUSDT", "BTC")
	rule.Filters = []adapter.SymbolFilter{
		{FilterType: "LOT_SIZE", MinQty: "0.00001000", MaxQty: "9000", StepSize: "0.00001000"},
		{FilterType: "MIN_NOTIONAL", MinNotional: "5", ApplyToMarket: true},
	}
	harness := newSpotPreflightHarness(t, domain.EnvironmentBacktest, config.SpotUSDTFlags{Backtest: true}, validSpotRulesSnapshot(
		domain.EnvironmentBacktest, rule,
	), nil)
	req := spotPreflightRequest(requiredSpotTarget("BTCUSDT", "MARKET"))
	req.SessionId = "session-risk-facts"

	resp, err := harness.service.PreflightStrategySession(context.Background(), req)
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	if !resp.GetOk() || len(resp.GetSpotRiskSnapshots()) != 1 {
		t.Fatalf("response=%+v", resp)
	}
	snapshot := resp.GetSpotRiskSnapshots()[0]
	if snapshot.GetSnapshotId() == "" || snapshot.GetVenueId() != 22 || snapshot.GetSymbol() != "BTCUSDT" || len(snapshot.GetMetadata().GetFilters()) != 2 {
		t.Fatalf("snapshot=%+v", snapshot)
	}
	if len(harness.repo.spotFacts) != 0 {
		t.Fatalf("read-only preflight persisted Spot risk facts = %+v", harness.repo.spotFacts)
	}
	snapshot.Metadata.Filters = nil
	if len(harness.repo.spotFacts) != 0 {
		t.Fatal("mutating wire response created persisted risk facts")
	}
}

func TestPreflightDemoSpotCarriesAuthoritativeReferencePriceToWorker(t *testing.T) {
	harness := newSpotPreflightHarness(t, domain.EnvironmentDemo, config.SpotUSDTFlags{Demo: true}, validSpotRulesSnapshot(
		domain.EnvironmentDemo, validSpotRule("BTCUSDT", "BTC"),
	), nil)
	facts := harness.risk.snapshots["BTCUSDT"]
	facts.OpenOrders = []adapter.SpotOpenOrderFact{{
		Symbol: "BTCUSDT", Side: "BUY", OrigQtyDecimal: "0.01", ExecutedQtyDecimal: "0",
	}}
	harness.risk.snapshots["BTCUSDT"] = facts
	req := spotPreflightRequest(requiredSpotTarget("BTCUSDT", "MARKET"))
	req.SessionId = "session-demo-risk-facts"

	resp, err := harness.service.PreflightStrategySession(context.Background(), req)
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	if !resp.GetOk() || len(resp.GetSpotRiskSnapshots()) != 1 {
		t.Fatalf("response=%+v", resp)
	}
	snapshot := resp.GetSpotRiskSnapshots()[0]
	if got := snapshot.GetReferencePriceDecimal(); got != "50000" {
		t.Fatalf("reference_price_decimal=%q, want authoritative adapter value", got)
	}
	openOrdersField := snapshot.ProtoReflect().Descriptor().Fields().ByName("open_orders")
	if openOrdersField == nil || snapshot.ProtoReflect().Get(openOrdersField).List().Len() != 1 {
		t.Fatalf("open_orders were not carried into the immutable worker snapshot: %+v", snapshot)
	}
	if harness.risk.calls != 1 || len(harness.risk.requests) != 1 || harness.risk.requests[0].Symbol != "BTCUSDT" {
		t.Fatalf("risk-fact requests=%+v, want one BTCUSDT request", harness.risk.requests)
	}
}

func TestPreflightSpotUnavailablePolicyDefaultsFailClosed(t *testing.T) {
	harness := newSpotPreflightHarness(t, domain.EnvironmentBacktest, config.SpotUSDTFlags{Backtest: true}, validSpotRulesSnapshot(
		domain.EnvironmentBacktest, validSpotRule("BTCUSDT", "BTC"),
	), nil)
	harness.service.spotPolicy = nil

	resp, err := harness.service.PreflightStrategySession(context.Background(), spotPreflightRequest(requiredSpotTarget("BTCUSDT", "MARKET")))
	if err != nil {
		t.Fatal(err)
	}
	requireSpotPreflightIssue(t, resp.GetIssues(), "BTCUSDT", capability.CodeSpotCapabilityDisabled)
	if harness.rules.calls != 0 || harness.account.calls != 0 {
		t.Fatalf("unavailable policy performed adapter I/O: rules=%d account=%d", harness.rules.calls, harness.account.calls)
	}
}

func TestPreflightSpotCapabilityRejectionDoesNotMutateSessionRepository(t *testing.T) {
	portfolioID := int64(11)
	repo := newPreflightSessionRepo(domain.Portfolio{
		PortfolioID: portfolioID, UserID: serviceTestUserID, Environment: domain.EnvironmentBacktest, Status: domain.PortfolioStatusActive,
	})
	repo.venues = []domain.Venue{{
		VenueID: 22, UserID: serviceTestUserID, PortfolioID: &portfolioID,
		Environment: domain.EnvironmentBacktest, Exchange: domain.ExchangeBinance, Market: domain.MarketSpot, Status: domain.VenueStatusActive,
	}}
	rules := &countingSpotRulesReader{snapshot: validSpotRulesSnapshot(domain.EnvironmentBacktest, validSpotRule("BTCUSDT", "BTC"))}
	registry := adapter.NewRegistry()
	registry.Register(adapter.ImplementationRoute{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentBacktest, Market: domain.MarketSpot}, preflightFactory{
		spotRulesSnapshotReader: rules,
	})
	svc := NewPortfolioGRPCService(repo, nil, nil, nil, WithExchangeRegistry(registry), WithProductCapabilityPolicy(capability.NewDisabledPolicy()))
	req := spotPreflightRequest(requiredSpotTarget("BTCUSDT", "MARKET"))
	req.SessionId = "must-not-be-created"
	req.StrategyId = 29
	resp, err := svc.PreflightStrategySession(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	requireSpotPreflightIssue(t, resp.GetIssues(), "BTCUSDT", capability.CodeSpotCapabilityDisabled)
	if len(repo.sessions) != 0 {
		t.Fatalf("capability rejection persisted sessions=%+v", repo.sessions)
	}
	if rules.calls != 0 {
		t.Fatalf("capability rejection metadata calls=%d", rules.calls)
	}
}

func TestPreflightSpotCapabilityRejectionPrecedesMissingVenue(t *testing.T) {
	portfolio := domain.Portfolio{
		PortfolioID: 11, UserID: serviceTestUserID, Environment: domain.EnvironmentDemo, Status: domain.PortfolioStatusActive,
	}
	repo := newPreflightSessionRepo(portfolio)
	svc := NewPortfolioGRPCService(repo, nil, nil, nil, WithProductCapabilityPolicy(capability.NewDisabledPolicy()))
	req := spotPreflightRequest(requiredSpotTarget("BTCUSDT", "MARKET"))
	req.SessionId = "must-not-be-created-without-venue"
	resp, err := svc.PreflightStrategySession(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	issue := findPreflightIssue(resp.GetIssues(), capability.CodeSpotCapabilityDisabled)
	if issue == nil || issue.GetSymbol() != "BTCUSDT" {
		t.Fatalf("capability issue=%+v all=%+v", issue, resp.GetIssues())
	}
	if findPreflightIssue(resp.GetIssues(), "VENUE_MISSING") != nil {
		t.Fatalf("missing venue won before capability: %+v", resp.GetIssues())
	}
	if len(repo.sessions) != 0 {
		t.Fatalf("capability rejection persisted sessions=%+v", repo.sessions)
	}
}

func TestPreflightSpotValidatesMetadataAccountAndOfficialPermissionSets(t *testing.T) {
	tests := []struct {
		name       string
		mutateRule func(*adapter.SpotSymbolRule)
		account    adapter.SpotAccountCapability
		orderTypes []string
		wantCode   string
	}{
		{
			name: "one permission alternative is enough",
			mutateRule: func(rule *adapter.SpotSymbolRule) {
				rule.PermissionSets = [][]string{{"SPOT", "MARGIN"}}
			},
			account:    adapter.SpotAccountCapability{CanTrade: true, AccountType: "SPOT", Permissions: []string{"MARGIN"}},
			orderTypes: []string{"MARKET"},
		},
		{
			name: "every outer permission set is required",
			mutateRule: func(rule *adapter.SpotSymbolRule) {
				rule.PermissionSets = [][]string{{"SPOT"}, {"TRD_GRP_004", "TRD_GRP_005"}}
			},
			account:    adapter.SpotAccountCapability{CanTrade: true, AccountType: "SPOT", Permissions: []string{"SPOT", "TRD_GRP_005"}},
			orderTypes: []string{"MARKET"},
		},
		{
			name: "missing one outer permission set fails",
			mutateRule: func(rule *adapter.SpotSymbolRule) {
				rule.PermissionSets = [][]string{{"SPOT"}, {"TRD_GRP_004", "TRD_GRP_005"}}
			},
			account:    adapter.SpotAccountCapability{CanTrade: true, AccountType: "SPOT", Permissions: []string{"SPOT"}},
			orderTypes: []string{"MARKET"},
			wantCode:   "SPOT_ACCOUNT_PERMISSION",
		},
		{
			name:       "account trading disabled",
			account:    adapter.SpotAccountCapability{CanTrade: false, AccountType: "SPOT", Permissions: []string{"SPOT"}},
			orderTypes: []string{"MARKET"},
			wantCode:   "SPOT_TRADING_DISABLED",
		},
		{
			name:       "symbol status",
			mutateRule: func(rule *adapter.SpotSymbolRule) { rule.Status = "BREAK" },
			account:    adapter.SpotAccountCapability{CanTrade: true, AccountType: "SPOT", Permissions: []string{"SPOT"}},
			orderTypes: []string{"MARKET"},
			wantCode:   "SPOT_SYMBOL_NOT_TRADING",
		},
		{
			name:       "spot trading disabled",
			mutateRule: func(rule *adapter.SpotSymbolRule) { rule.SpotTradingAllowed = false },
			account:    adapter.SpotAccountCapability{CanTrade: true, AccountType: "SPOT", Permissions: []string{"SPOT"}},
			orderTypes: []string{"MARKET"},
			wantCode:   "SPOT_TRADING_DISABLED",
		},
		{
			name:       "quote unsupported",
			mutateRule: func(rule *adapter.SpotSymbolRule) { rule.QuoteAsset = "BTC" },
			account:    adapter.SpotAccountCapability{CanTrade: true, AccountType: "SPOT", Permissions: []string{"SPOT"}},
			orderTypes: []string{"MARKET"},
			wantCode:   "SPOT_QUOTE_UNSUPPORTED",
		},
		{
			name:       "required order type unsupported",
			mutateRule: func(rule *adapter.SpotSymbolRule) { rule.OrderTypes = []string{"MARKET"} },
			account:    adapter.SpotAccountCapability{CanTrade: true, AccountType: "SPOT", Permissions: []string{"SPOT"}},
			orderTypes: []string{"MARKET", "LIMIT"},
			wantCode:   "SPOT_ORDER_TYPE_UNSUPPORTED",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rule := validSpotRule("BTCUSDT", "BTC")
			if tc.mutateRule != nil {
				tc.mutateRule(&rule)
			}
			harness := newSpotPreflightHarness(t, domain.EnvironmentDemo, config.SpotUSDTFlags{Demo: true}, validSpotRulesSnapshot(
				domain.EnvironmentDemo, rule,
			), &tc.account)
			resp, err := harness.service.PreflightStrategySession(context.Background(), spotPreflightRequest(requiredSpotTarget("BTCUSDT", tc.orderTypes...)))
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantCode == "" {
				if !resp.GetOk() {
					t.Fatalf("issues=%+v, want admission", resp.GetIssues())
				}
				return
			}
			issue := requireSpotPreflightIssue(t, resp.GetIssues(), "BTCUSDT", tc.wantCode)
			if tc.wantCode == "SPOT_ACCOUNT_PERMISSION" && (issue.GetSource() != "preflight" || issue.GetRetryable()) {
				t.Fatalf("deterministic permission issue source/retryable=%q/%v, want preflight/false", issue.GetSource(), issue.GetRetryable())
			}
		})
	}
}

func TestPreflightSpotMetadataUnavailableIsStructured(t *testing.T) {
	harness := newSpotPreflightHarness(t, domain.EnvironmentDemo, config.SpotUSDTFlags{Demo: true}, validSpotRulesSnapshot(
		domain.EnvironmentDemo, validSpotRule("BTCUSDT", "BTC"),
	), nil)
	harness.rules.err = errors.New("exchangeInfo timeout")
	resp, err := harness.service.PreflightStrategySession(context.Background(), spotPreflightRequest(requiredSpotTarget("BTCUSDT", "MARKET")))
	if err != nil {
		t.Fatal(err)
	}
	issue := requireSpotPreflightIssue(t, resp.GetIssues(), "BTCUSDT", "SPOT_METADATA_UNAVAILABLE")
	if issue.GetSource() != "adapter" || !issue.GetRetryable() {
		t.Fatalf("metadata adapter issue source/retryable=%q/%v, want adapter/true", issue.GetSource(), issue.GetRetryable())
	}
}

func TestPreflightSpotUnavailableCredentialValidatorIsRetryableAdapterFailure(t *testing.T) {
	harness := newSpotPreflightHarness(t, domain.EnvironmentDemo, config.SpotUSDTFlags{Demo: true}, validSpotRulesSnapshot(
		domain.EnvironmentDemo, validSpotRule("BTCUSDT", "BTC"),
	), nil)
	registry := adapter.NewRegistry()
	registry.Register(adapter.ImplementationRoute{
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
	}, preflightFactory{
		portfolioSnapshotReader: harness.account,
		spotRulesSnapshotReader: harness.rules,
	})
	harness.service.registry = registry

	resp, err := harness.service.PreflightStrategySession(context.Background(), spotPreflightRequest(requiredSpotTarget("BTCUSDT", "MARKET")))
	if err != nil {
		t.Fatal(err)
	}
	issue := requireSpotPreflightIssue(t, resp.GetIssues(), "BTCUSDT", "SPOT_ACCOUNT_PERMISSION")
	if issue.GetSource() != "adapter" || !issue.GetRetryable() {
		t.Fatalf("validator-unavailable issue source/retryable=%q/%v, want adapter/true", issue.GetSource(), issue.GetRetryable())
	}
}

func TestPreflightSpotMissingSymbolKeepsValidatingPartialSnapshot(t *testing.T) {
	btc := validSpotRule("BTCUSDT", "BTC")
	btc.QuoteAsset = "BTC"
	harness := newSpotPreflightHarness(t, domain.EnvironmentBacktest, config.SpotUSDTFlags{Backtest: true}, validSpotRulesSnapshot(
		domain.EnvironmentBacktest, btc,
	), nil)
	harness.rules.err = adapter.SpotMetadataError{
		Code: adapter.CodeSpotSymbolMissing, Symbols: []string{"ETHUSDT"}, Message: "missing ETHUSDT",
	}
	resp, err := harness.service.PreflightStrategySession(context.Background(), spotPreflightRequest(
		requiredSpotTarget("BTCUSDT", "MARKET"),
		requiredSpotTarget("ETHUSDT", "MARKET"),
	))
	if err != nil {
		t.Fatal(err)
	}
	requireSpotPreflightIssue(t, resp.GetIssues(), "BTCUSDT", "SPOT_QUOTE_UNSUPPORTED")
	requireSpotPreflightIssue(t, resp.GetIssues(), "ETHUSDT", "SPOT_SYMBOL_MISSING")
	if findPreflightIssue(resp.GetIssues(), "SPOT_METADATA_UNAVAILABLE") != nil {
		t.Fatalf("typed missing symbol became batch metadata failure: %+v", resp.GetIssues())
	}
}

func TestPreflightFailedSessionPersistsVenueAndFilterIdentity(t *testing.T) {
	portfolio := domain.Portfolio{
		PortfolioID: 11, UserID: serviceTestUserID, Environment: domain.EnvironmentDemo, Status: domain.PortfolioStatusActive,
	}
	repo := newPreflightSessionRepo(portfolio)
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)
	err := svc.savePreflightFailedSession(context.Background(), &portfoliov1.PreflightStrategySessionRequest{
		UserId: serviceTestUserID, PortfolioId: portfolio.PortfolioID, SessionId: "spot-preflight-detail", StrategyId: 29,
	}, portfolio, []*portfoliov1.PreflightIssue{{
		Code: "SPOT_LOT_SIZE", Message: "quantity violates step size", VenueId: 22,
		Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot), Symbol: "BTCUSDT", FilterType: "LOT_SIZE",
	}})
	if err != nil {
		t.Fatal(err)
	}
	detail := repo.sessions["spot-preflight-detail"].ErrorDetailJSON
	for _, want := range []string{`"venue_id":22`, `"filter_type":"LOT_SIZE"`} {
		if !strings.Contains(detail, want) {
			t.Fatalf("error detail=%s, want %s", detail, want)
		}
	}
}

func TestPreflightSameSymbolSpotAndFuturesStayRouteIsolated(t *testing.T) {
	portfolioID := int64(11)
	creds, err := credential.NewManager("12345678901234567890123456789012", "test-v1")
	if err != nil {
		t.Fatal(err)
	}
	encrypted, err := creds.Encrypt(`{"api_key":"key","api_secret":"secret"}`)
	if err != nil {
		t.Fatal(err)
	}
	repo := &stubRepo{
		portfolio: domain.Portfolio{PortfolioID: portfolioID, UserID: serviceTestUserID, Environment: domain.EnvironmentDemo, Status: domain.PortfolioStatusActive},
		venues: []domain.Venue{
			{VenueID: 22, UserID: serviceTestUserID, PortfolioID: &portfolioID, Environment: domain.EnvironmentDemo, Exchange: domain.ExchangeBinance, Market: domain.MarketSpot, Status: domain.VenueStatusActive, CredentialInfo: encrypted},
			{VenueID: 23, UserID: serviceTestUserID, PortfolioID: &portfolioID, Environment: domain.EnvironmentDemo, Exchange: domain.ExchangeBinance, Market: domain.MarketPerpetualFutures, Status: domain.VenueStatusActive, CredentialInfo: encrypted},
		},
	}
	spotRules := &countingSpotRulesReader{snapshot: validSpotRulesSnapshot(domain.EnvironmentDemo, validSpotRule("BTCUSDT", "BTC"))}
	spotRisk := &countingSpotRiskFactsReader{snapshots: map[string]adapter.SpotRiskFactsSnapshot{
		"BTCUSDT": {
			Rule: validSpotRule("BTCUSDT", "BTC"), ReferencePriceDecimal: "50000",
			ReadAt: time.UnixMilli(1784000000000).UTC(),
		},
	}}
	account := &countingPortfolioSnapshotReader{snapshot: adapter.PortfolioSnapshot{SpotAccount: &adapter.SpotAccountCapability{CanTrade: true, AccountType: "SPOT", Permissions: []string{"SPOT"}}}}
	futuresRules := &countingLegacyRulesReader{rules: adapter.SymbolRules{Symbols: []adapter.SymbolRule{{Symbol: "BTCUSDT"}}}}
	registry := adapter.NewRegistry()
	registry.Register(adapter.ImplementationRoute{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}, preflightFactory{
		credentialValidator: preflightCredentialValidator{}, portfolioSnapshotReader: account,
		spotRulesSnapshotReader: spotRules, spotRiskFactsReader: spotRisk,
	})
	registry.Register(adapter.ImplementationRoute{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}, preflightFactory{
		symbolRulesReader: futuresRules,
	})
	svc := NewPortfolioGRPCService(repo, nil, nil, nil, WithCredentialManager(creds), WithExchangeRegistry(registry), WithProductCapabilityPolicy(capability.NewPolicy(config.SpotUSDTFlags{Demo: true})))
	resp, err := svc.PreflightStrategySession(context.Background(), &portfoliov1.PreflightStrategySessionRequest{
		UserId: serviceTestUserID, PortfolioId: portfolioID,
		RequiredRoutes: []*portfoliov1.RequiredRoute{
			{Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot)},
			{Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketPerpetualFutures), RequiredPositionMode: "one_way"},
		},
		RequiredSymbols: []*portfoliov1.RequiredSymbol{
			requiredSpotTarget("BTCUSDT", "MARKET"),
			{Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketPerpetualFutures), Symbol: "BTCUSDT"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !resp.GetOk() {
		t.Fatalf("issues=%+v", resp.GetIssues())
	}
	if spotRules.calls != 1 || spotRisk.calls != 1 || futuresRules.calls != 1 || account.calls != 1 {
		t.Fatalf("calls spot=%d risk=%d futures=%d account=%d, want 1/1/1/1", spotRules.calls, spotRisk.calls, futuresRules.calls, account.calls)
	}
}

func TestPortfolioSnapshotUsesOneSpotMetadataSnapshotAndAttachesIt(t *testing.T) {
	harness := newSpotPreflightHarness(t, domain.EnvironmentDemo, config.SpotUSDTFlags{Demo: true}, validSpotRulesSnapshot(
		domain.EnvironmentDemo,
		validSpotRule("BTCUSDT", "BTC"),
		validSpotRule("ETHUSDT", "ETH"),
	), nil)
	resp, err := harness.service.GetPortfolioSnapshot(context.Background(), &portfoliov1.GetPortfolioSnapshotRequest{
		UserId:      serviceTestUserID,
		PortfolioId: 11,
		RequiredSymbols: []*portfoliov1.RequiredSymbol{
			{Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot), Symbol: "ETHUSDT"},
			{Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot), Symbol: "BTCUSDT"},
			{Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot), Symbol: "BTCUSDT"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if harness.rules.calls != 1 || harness.account.calls != 1 {
		t.Fatalf("rules/account calls=%d/%d, want 1/1", harness.rules.calls, harness.account.calls)
	}
	venues := resp.GetSnapshot().GetVenues()
	if len(venues) != 1 || len(venues[0].GetSpotSymbols()) != 2 {
		t.Fatalf("venues=%+v", venues)
	}
	gotSymbols := []string{venues[0].GetSpotSymbols()[0].GetSymbol(), venues[0].GetSpotSymbols()[1].GetSymbol()}
	if !reflect.DeepEqual(gotSymbols, []string{"BTCUSDT", "ETHUSDT"}) {
		t.Fatalf("Spot metadata symbols=%v", gotSymbols)
	}
	for _, metadata := range venues[0].GetSpotSymbols() {
		if metadata.GetSnapshotTimeMs() != 1784000000000 {
			t.Fatalf("metadata snapshot time=%d", metadata.GetSnapshotTimeMs())
		}
	}
	wantRequestSymbols := []string{"BTCUSDT", "ETHUSDT"}
	gotRequestSymbols := append([]string(nil), harness.rules.requests[0].Symbols...)
	sort.Strings(gotRequestSymbols)
	if !reflect.DeepEqual(gotRequestSymbols, wantRequestSymbols) {
		t.Fatalf("metadata request=%v, want %v", gotRequestSymbols, wantRequestSymbols)
	}
}

func TestPortfolioSnapshotWithBinanceFactoryUsesOneMetadataSnapshot(t *testing.T) {
	var mu sync.Mutex
	calls := make(map[string]int)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls[r.URL.Path]++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v3/account":
			_, _ = w.Write([]byte(`{"canTrade":true,"accountType":"SPOT","permissions":["SPOT"],"balances":[{"asset":"USDT","free":"100.00000000","locked":"0.00000000"},{"asset":"BTC","free":"0.10000000","locked":"0.00000000"}]}`))
		case "/api/v3/exchangeInfo":
			_, _ = w.Write([]byte(`{"symbols":[{"symbol":"BTCUSDT","status":"TRADING","baseAsset":"BTC","baseAssetPrecision":8,"quoteAsset":"USDT","quoteAssetPrecision":8,"orderTypes":["LIMIT","MARKET"],"isSpotTradingAllowed":true,"permissions":[],"permissionSets":[["SPOT"]],"filters":[]}]}`))
		case "/api/v3/ticker/price":
			_, _ = w.Write([]byte(`{"symbol":"BTCUSDT","price":"50000.00000000"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	portfolioID := int64(11)
	creds, err := credential.NewManager("12345678901234567890123456789012", "test-v1")
	if err != nil {
		t.Fatal(err)
	}
	encrypted, err := creds.Encrypt(`{"api_secret":"spot-secret"}`)
	if err != nil {
		t.Fatal(err)
	}
	route := adapter.Route{
		VenueID: 22, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
	}
	repo := &stubRepo{
		portfolio: domain.Portfolio{PortfolioID: portfolioID, UserID: serviceTestUserID, Environment: domain.EnvironmentDemo, Status: domain.PortfolioStatusActive},
		venues: []domain.Venue{{
			VenueID: route.VenueID, UserID: serviceTestUserID, PortfolioID: &portfolioID,
			Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
			Status: domain.VenueStatusActive, APIKey: "spot-key", CredentialInfo: encrypted,
		}},
	}
	registry := adapter.NewRegistry()
	registry.Register(route.Implementation(), binance.NewFactoryWithEndpoints(route, nil, binance.Endpoints{RESTBaseURL: server.URL}))
	svc := NewPortfolioGRPCService(repo, nil, nil, nil, WithCredentialManager(creds), WithExchangeRegistry(registry))

	resp, err := svc.GetPortfolioSnapshot(context.Background(), &portfoliov1.GetPortfolioSnapshotRequest{
		UserId: serviceTestUserID, PortfolioId: portfolioID,
		RequiredSymbols: []*portfoliov1.RequiredSymbol{{
			Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot), Symbol: "BTCUSDT",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	venues := resp.GetSnapshot().GetVenues()
	if len(venues) != 1 || len(venues[0].GetSpotSymbols()) != 1 || venues[0].GetSpotSymbols()[0].GetSymbol() != "BTCUSDT" {
		t.Fatalf("Spot metadata=%+v", venues)
	}
	if venues[0].GetTotalValue() != 5100 {
		t.Fatalf("total value=%v, want 5100", venues[0].GetTotalValue())
	}
	mu.Lock()
	defer mu.Unlock()
	for _, path := range []string{"/api/v3/account", "/api/v3/exchangeInfo", "/api/v3/ticker/price"} {
		if calls[path] != 1 {
			t.Fatalf("%s calls=%d, want 1 (all calls=%v)", path, calls[path], calls)
		}
	}
}

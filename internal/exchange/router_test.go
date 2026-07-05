package exchange

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/hushine-tech/core-service/internal/domain"
)

// --- fakeFetcher: in-memory OnlineInfoFetcher for router tests ---

type fakeFetcher struct {
	fetched      domain.Portfolio
	calls        int
	returnErr    error
	requireCreds bool
	fixedTotal   float64
}

func (f *fakeFetcher) FetchOnlinePortfolioInfo(_ context.Context, portfolio domain.Portfolio) (domain.OnlinePortfolioInfo, error) {
	f.fetched = portfolio
	f.calls++
	if f.returnErr != nil {
		return domain.OnlinePortfolioInfo{}, f.returnErr
	}
	if f.requireCreds && (portfolio.APIKey == "" || portfolio.APISecret == "") {
		return domain.OnlinePortfolioInfo{}, fmt.Errorf("missing credentials")
	}
	return domain.OnlinePortfolioInfo{
		PortfolioID:  portfolio.PortfolioID,
		TotalValue: f.fixedTotal,
	}, nil
}

// ResolveTarget unit tests --------------------------------------------------

func TestResolveTarget_Backtest(t *testing.T) {
	target, err := ResolveTarget(domain.EnvironmentBacktest)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if target.Provider != ProviderLocal || target.Environment != EnvNone {
		t.Fatalf("unexpected target: %+v", target)
	}
}

func TestResolveTarget_BinanceLive(t *testing.T) {
	target, err := ResolveTarget(domain.EnvironmentLive)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if target.Provider != ProviderBinance || target.Environment != EnvLive {
		t.Fatalf("unexpected target: %+v", target)
	}
}

func TestResolveTarget_BinanceTestnet(t *testing.T) {
	target, err := ResolveTarget(domain.EnvironmentDemo)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if target.Provider != ProviderBinance || target.Environment != EnvDemo {
		t.Fatalf("unexpected target: %+v", target)
	}
}

func TestResolveTarget_UnsupportedFailsExplicitly(t *testing.T) {
	_, err := ResolveTarget(domain.Environment(99))
	if err == nil {
		t.Fatal("expected error for unsupported environment")
	}
	if !strings.Contains(err.Error(), "unsupported") {
		t.Fatalf("expected unsupported-environment error, got %v", err)
	}
}

// AdapterRouter unit tests --------------------------------------------------

func TestRouter_Backtest_ReadsFromDBAndSetsEnvironment(t *testing.T) {
	getFromDB := func(_ context.Context, portfolioID int64) (domain.OnlinePortfolioInfo, error) {
		return domain.OnlinePortfolioInfo{
			PortfolioID:  portfolioID,
			TotalValue: 12345,
			// Environment intentionally left as zero; router must stamp backtest.
		}, nil
	}
	r := NewAdapterRouter(nil, getFromDB)
	info, err := r.GetOnlineInfo(context.Background(), domain.Portfolio{
		PortfolioID:   7,
		Environment: domain.EnvironmentBacktest,
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if info.Environment != domain.EnvironmentBacktest {
		t.Fatalf("expected backtest environment stamped, got %d", info.Environment)
	}
	if info.TotalValue != 12345 {
		t.Fatalf("expected DB value passthrough, got %v", info.TotalValue)
	}
}

func TestRouter_BinanceTestnet_UsesPortfolioCredentials(t *testing.T) {
	fake := &fakeFetcher{requireCreds: true, fixedTotal: 9999}
	r := NewAdapterRouter(
		map[ExchangeTarget]OnlineInfoFetcher{
			{Provider: ProviderBinance, Environment: EnvDemo}: fake,
		},
		nil,
	)
	info, err := r.GetOnlineInfo(context.Background(), domain.Portfolio{
		PortfolioID:   42,
		Environment: domain.EnvironmentDemo,
		APIKey:      "acct-key",
		APISecret:   "acct-secret",
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if fake.calls != 1 {
		t.Fatalf("expected 1 fetch call, got %d", fake.calls)
	}
	if fake.fetched.APIKey != "acct-key" || fake.fetched.APISecret != "acct-secret" {
		t.Fatalf("adapter did not receive per-portfolio credentials: %+v", fake.fetched)
	}
	if info.Environment != domain.EnvironmentDemo {
		t.Fatalf("expected demo environment stamped, got %d", info.Environment)
	}
	if info.TotalValue != 9999 {
		t.Fatalf("expected fake value passthrough, got %v", info.TotalValue)
	}
}

func TestRouter_BinanceLive_AdapterNotConfiguredFailsExplicitly(t *testing.T) {
	// only demo registered
	r := NewAdapterRouter(
		map[ExchangeTarget]OnlineInfoFetcher{
			{Provider: ProviderBinance, Environment: EnvDemo}: &fakeFetcher{},
		},
		nil,
	)
	_, err := r.GetOnlineInfo(context.Background(), domain.Portfolio{
		PortfolioID:   1,
		Environment: domain.EnvironmentLive,
		APIKey:      "x",
		APISecret:   "y",
	})
	if err == nil {
		t.Fatal("expected error when live adapter is missing")
	}
	if !strings.Contains(err.Error(), "adapter not configured") {
		t.Fatalf("expected adapter-not-configured error, got %v", err)
	}
}

func TestRouter_UnsupportedEnvironmentDoesNotFallback(t *testing.T) {
	r := NewAdapterRouter(
		map[ExchangeTarget]OnlineInfoFetcher{
			{Provider: ProviderBinance, Environment: EnvLive}: &fakeFetcher{},
		},
		func(_ context.Context, id int64) (domain.OnlinePortfolioInfo, error) {
			t.Fatalf("backtest fallback must NOT be called for unsupported environment")
			return domain.OnlinePortfolioInfo{}, nil
		},
	)
	_, err := r.GetOnlineInfo(context.Background(), domain.Portfolio{
		PortfolioID:   1,
		Environment: domain.Environment(99),
	})
	if err == nil {
		t.Fatal("expected error for unsupported environment")
	}
}

func TestRouter_AdapterErrorBubblesWithContext(t *testing.T) {
	cause := errors.New("binance 500")
	r := NewAdapterRouter(
		map[ExchangeTarget]OnlineInfoFetcher{
			{Provider: ProviderBinance, Environment: EnvDemo}: &fakeFetcher{returnErr: cause},
		},
		nil,
	)
	_, err := r.GetOnlineInfo(context.Background(), domain.Portfolio{
		PortfolioID:   1,
		Environment: domain.EnvironmentDemo,
		APIKey:      "k",
		APISecret:   "s",
	})
	if err == nil {
		t.Fatal("expected bubbled error")
	}
	if !strings.Contains(err.Error(), "binance 500") {
		t.Fatalf("expected underlying cause in error chain, got %v", err)
	}
	if !strings.Contains(err.Error(), "demo") {
		t.Fatalf("expected provider/env in error context, got %v", err)
	}
}

func TestRouter_MissingCredentialsReportedByAdapter(t *testing.T) {
	// fake enforces credential presence; router passes portfolio through.
	fake := &fakeFetcher{requireCreds: true}
	r := NewAdapterRouter(
		map[ExchangeTarget]OnlineInfoFetcher{
			{Provider: ProviderBinance, Environment: EnvDemo}: fake,
		},
		nil,
	)
	_, err := r.GetOnlineInfo(context.Background(), domain.Portfolio{
		PortfolioID:   1,
		Environment: domain.EnvironmentDemo,
		// APIKey / APISecret left empty
	})
	if err == nil {
		t.Fatal("expected credential error")
	}
	if !strings.Contains(err.Error(), "missing credentials") {
		t.Fatalf("expected missing-credentials error, got %v", err)
	}
}

package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
)

func TestRegisterExchangeFactoriesFundingFactAcceptsBoundVenue(t *testing.T) {
	registry := exchangeadapter.NewRegistry()
	registerExchangeFactories(registry, nil)
	t.Cleanup(func() { _ = registry.Close() })
	// A canceled request cannot make an external call. It must pass route
	// validation first: production factories are shared, not built per Venue.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, env := range []domain.Environment{domain.EnvironmentDemo, domain.EnvironmentLive} {
		for _, venueID := range []int64{4845, 4846} {
			route := exchangeadapter.Route{VenueID: venueID, Exchange: domain.ExchangeBinance,
				Environment: env, Market: domain.MarketPerpetualFutures}
			reader, err := registry.FundingFactReader(route)
			if err != nil {
				t.Fatalf("FundingFactReader(%+v): %v", route, err)
			}
			_, err = reader.ReadFundingFact(ctx, exchangeadapter.FundingFactRequest{
				Route: route, Symbol: "ZECUSDT", FundingTime: time.UnixMilli(1710000000000).UTC(),
			})
			if !errors.Is(err, context.Canceled) {
				t.Errorf("Funding fact route %+v: got %v, want canceled request after route validation", route, err)
			}
		}
	}
}

func TestRegisterExchangeFactoriesIncludesBinanceSpotOrderRoutes(t *testing.T) {
	registry := exchangeadapter.NewRegistry()

	registerExchangeFactories(registry, nil)

	for _, env := range []domain.Environment{domain.EnvironmentBacktest, domain.EnvironmentDemo} {
		route := exchangeadapter.Route{
			VenueID:     101,
			Exchange:    domain.ExchangeBinance,
			Environment: env,
			Market:      domain.MarketSpot,
		}
		executor, err := registry.OrderExecutor(route)
		if err != nil {
			t.Fatalf("OrderExecutor(%+v) error = %v", route, err)
		}
		if executor == nil {
			t.Fatalf("OrderExecutor(%+v) = nil", route)
		}

		reader, err := registry.PortfolioSnapshotReader(route)
		if err != nil {
			t.Fatalf("PortfolioSnapshotReader(%+v) error = %v", route, err)
		}
		if reader == nil {
			t.Fatalf("PortfolioSnapshotReader(%+v) = nil", route)
		}

		provider, err := registry.OrderCapabilityProvider(route)
		if err != nil {
			t.Fatalf("OrderCapabilityProvider(%+v) error = %v", route, err)
		}
		capability, err := provider.OrderCapability(t.Context(), exchangeadapter.ParsedCredential{})
		if err != nil {
			t.Fatalf("OrderCapability(%+v) error = %v", route, err)
		}
		if capability.Market != domain.MarketSpot {
			t.Fatalf("Market = %v, want spot", capability.Market)
		}
	}
}

func TestRegistryRejectsLiveSpotButKeepsLiveFutures(t *testing.T) {
	registry := exchangeadapter.NewRegistry()
	registerExchangeFactories(registry, nil)

	liveSpot := exchangeadapter.Route{
		VenueID: 101, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentLive, Market: domain.MarketSpot,
	}
	if _, err := registry.PortfolioSnapshotReader(liveSpot); !errors.Is(err, exchangeadapter.ErrRouteUnsupported) {
		t.Fatalf("live Spot error = %v, want route unsupported", err)
	}
	if _, err := registry.SpotSymbolRulesSnapshotReader(liveSpot); !errors.Is(err, exchangeadapter.ErrRouteUnsupported) {
		t.Fatalf("live Spot metadata error = %v, want route unsupported", err)
	}

	liveFutures := exchangeadapter.Route{
		VenueID: 102, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentLive, Market: domain.MarketPerpetualFutures,
	}
	if _, err := registry.PortfolioSnapshotReader(liveFutures); err != nil {
		t.Fatalf("live Futures route unavailable: %v", err)
	}
}

func TestRegisterExchangeFactoriesBacktestSymbolRulesEchoRequestedSymbol(t *testing.T) {
	registry := exchangeadapter.NewRegistry()
	registerExchangeFactories(registry, nil)

	rules, err := orderrisk.NewAdapterSymbolRulesReader(registry).ReadSymbolRules(t.Context(), orderrisk.SnapshotRequest{
		RouteKey: orderrisk.RouteKey{
			Exchange:    int32(domain.ExchangeBinance),
			Environment: int32(domain.EnvironmentBacktest),
			Market:      int32(domain.MarketPerpetualFutures),
		},
		Symbol: "ETHUSDT",
	})
	if err != nil {
		t.Fatalf("ReadSymbolRules(backtest) error = %v", err)
	}
	if len(rules) != 1 || rules[0].Symbol != "ETHUSDT" {
		t.Fatalf("rules = %+v, want local backtest rule for ETHUSDT", rules)
	}
	if rules[0].StepSize != 0 || rules[0].TickSize != 0 || rules[0].MinNotional != 0 {
		t.Fatalf("rules = %+v, want symbol existence only without synthetic exchange constraints", rules[0])
	}
}

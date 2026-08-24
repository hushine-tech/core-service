package executor

import (
	"context"
	"testing"

	"github.com/hushine-tech/core-service/internal/domain"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

type capturePortfolioSnapshotReader struct {
	req exchangeadapter.PortfolioSnapshotRequest
}

func (r *capturePortfolioSnapshotReader) ReadPortfolioSnapshot(_ context.Context, req exchangeadapter.PortfolioSnapshotRequest) (exchangeadapter.PortfolioSnapshot, error) {
	r.req = req
	return exchangeadapter.PortfolioSnapshot{OnlineInfo: &domain.OnlinePortfolioInfo{
		PortfolioID: req.PortfolioID,
		Spot:        domain.SpotWallet{Assets: []domain.SpotAsset{{Asset: "USDT", FreeDecimal: "10.00000000", LockedDecimal: "0.00000000"}}},
	}}, nil
}

func TestAdapterRecoveryClientRejectsMetaFromAnotherVenue(t *testing.T) {
	route := exchangeadapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}
	client := NewAdapterRecoveryClient(exchangeadapter.NewRegistry(), streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 10, VenueID: 21, UserID: 30,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "new-venue-key", APISecret: "new-venue-secret", CredentialJSON: `{"api_secret":"new-venue-secret"}`,
	}})

	_, _, _, err := client.resolve(context.Background(), lifecycle.OpenOrder{
		PortfolioID: 10, VenueID: 20, UserID: 30, Environment: int32(route.Environment),
		Exchange: int32(route.Exchange), Market: int32(route.Market), Symbol: "BTCUSDT",
	})
	if err == nil {
		t.Fatal("historical Venue order accepted credentials from the current Venue")
	}
}

func TestAdapterRecoveryClientReadsAuthoritativeSpotAccountOnExactRoute(t *testing.T) {
	reader := &capturePortfolioSnapshotReader{}
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}
	registry.Register(route.Implementation(), streamManagerFactory{snapshotReader: reader})
	client := NewAdapterRecoveryClient(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 10, VenueID: 20, UserID: 30,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret", CredentialJSON: `{"api_secret":"secret"}`,
	}})

	snapshot, err := client.ReadPortfolioSnapshot(context.Background(), 10, 20, route.Exchange, route.Environment, route.Market)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.OnlineInfo == nil || snapshot.OnlineInfo.PortfolioID != 10 {
		t.Fatalf("snapshot = %+v", snapshot)
	}
	if reader.req.PortfolioID != 10 || reader.req.VenueID != 20 || reader.req.UserID != 30 ||
		reader.req.Exchange != route.Exchange || reader.req.Environment != route.Environment || reader.req.Market != route.Market ||
		reader.req.Credential.Metadata["api_key"] != "key" {
		t.Fatalf("authoritative account request = %+v", reader.req)
	}
}

func TestAdapterRecoveryClientForwardsFuturesVenueModesToSnapshotReader(t *testing.T) {
	reader := &capturePortfolioSnapshotReader{}
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}
	registry.Register(route.Implementation(), streamManagerFactory{snapshotReader: reader})
	client := NewAdapterRecoveryClient(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 10, VenueID: 20, UserID: 30,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		MarginMode: "cross", PositionMode: "one_way",
		APIKey: "key", APISecret: "secret", CredentialJSON: `{"api_secret":"secret"}`,
	}})

	_, err := client.ReadPortfolioSnapshot(
		context.Background(),
		10,
		20,
		route.Exchange,
		route.Environment,
		route.Market,
	)
	if err != nil {
		t.Fatal(err)
	}
	if reader.req.MarginMode != "cross" || reader.req.PositionMode != "one_way" {
		t.Fatalf(
			"snapshot request modes = %q/%q, want cross/one_way",
			reader.req.MarginMode,
			reader.req.PositionMode,
		)
	}
}

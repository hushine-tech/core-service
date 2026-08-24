package risk

import (
	"context"
	"strings"
	"testing"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

type riskTestSessionReader struct {
	session domain.StrategySession
}

type riskTestWalletReader struct {
	info domain.OnlinePortfolioInfo
}

func (r riskTestWalletReader) GetVenueWalletState(context.Context, int64, int64) (domain.OnlinePortfolioInfo, error) {
	return r.info, nil
}

func (r riskTestSessionReader) GetSession(_ context.Context, _ string, _ int64) (domain.StrategySession, error) {
	return r.session, nil
}

type riskTestFactory struct {
	symbolRules adapter.SymbolRulesReader
}

func (f riskTestFactory) CredentialValidator() (adapter.CredentialValidator, error) {
	return nil, adapter.CapabilityUnsupported("credential_validator")
}

func (f riskTestFactory) PortfolioSnapshotReader() (adapter.PortfolioSnapshotReader, error) {
	return nil, adapter.CapabilityUnsupported("portfolio_snapshot_reader")
}

func (f riskTestFactory) SymbolRulesReader() (adapter.SymbolRulesReader, error) {
	return f.symbolRules, nil
}

func (f riskTestFactory) OrderExecutor() (adapter.OrderExecutor, error) {
	return nil, adapter.CapabilityUnsupported("order_executor")
}

func (f riskTestFactory) OrderCapabilityProvider() (adapter.OrderCapabilityProvider, error) {
	return nil, adapter.CapabilityUnsupported("order_capability_provider")
}

func (f riskTestFactory) OrderStateReader() (adapter.OrderStateReader, error) {
	return nil, adapter.CapabilityUnsupported("order_state_reader")
}

func (f riskTestFactory) OrderCanceller() (adapter.OrderCanceller, error) {
	return nil, adapter.CapabilityUnsupported("order_canceller")
}

type riskTestSymbolRulesReader struct {
	lastReq adapter.SymbolRulesRequest
}

func (r *riskTestSymbolRulesReader) ReadSymbolRules(_ context.Context, req adapter.SymbolRulesRequest) (adapter.SymbolRules, error) {
	r.lastReq = req
	return adapter.SymbolRules{Symbols: []adapter.SymbolRule{{
		Symbol:      "ETHUSDT",
		MinQty:      0.001,
		StepSize:    0.001,
		MinNotional: 100,
		TickSize:    0.01,
	}}}, nil
}

func TestAdapterSymbolRulesReaderMapsExchangeRules(t *testing.T) {
	registry := adapter.NewRegistry()
	route := adapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}
	reader := &riskTestSymbolRulesReader{}
	registry.Register(route.Implementation(), riskTestFactory{symbolRules: reader})

	rules, err := NewAdapterSymbolRulesReader(registry).ReadSymbolRules(context.Background(), SnapshotRequest{
		RouteKey: RouteKey{
			Exchange:    int32(domain.ExchangeBinance),
			Environment: int32(domain.EnvironmentDemo),
			Market:      int32(domain.MarketPerpetualFutures),
		},
		Symbol: "ethusdt",
	})
	if err != nil {
		t.Fatalf("ReadSymbolRules() error = %v", err)
	}
	if len(reader.lastReq.Symbols) != 1 || reader.lastReq.Symbols[0] != "ETHUSDT" {
		t.Fatalf("symbols = %+v, want ETHUSDT", reader.lastReq.Symbols)
	}
	if len(rules) != 1 {
		t.Fatalf("rules = %+v, want one symbol rule", rules)
	}
	got := rules[0]
	if got.Symbol != "ETHUSDT" || got.MinQty != 0.001 || got.MinNotional != 100 || got.StepSize != 0.001 || got.TickSize != 0.01 {
		t.Fatalf("mapped rule = %+v, want exchange symbol filters", got)
	}
	if got.ConfiguredLeverage != 0 {
		t.Fatalf("configured leverage = %g, want symbol rules reader not to invent leverage", got.ConfiguredLeverage)
	}
}

func TestVenueWalletSnapshotReaderUsesCanonicalExactSpotBalances(t *testing.T) {
	reader := NewVenueWalletSnapshotReader(riskTestWalletReader{info: domain.OnlinePortfolioInfo{
		Spot: domain.SpotWallet{Assets: []domain.SpotAsset{{
			Asset: "BTC", FreeDecimal: "0.25", LockedDecimal: "0.01",
		}}},
	}})
	snapshot, err := reader.ReadSnapshot(context.Background(), SnapshotRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Balances) != 1 || snapshot.Balances[0].Asset != "BTC" ||
		snapshot.Balances[0].AvailableDecimal != "0.25" || snapshot.Balances[0].LockedDecimal != "0.01" ||
		snapshot.Balances[0].Available != 0.25 || snapshot.Balances[0].Locked != 0.01 {
		t.Fatalf("exact Spot risk balance = %+v", snapshot.Balances)
	}

	reader = NewVenueWalletSnapshotReader(riskTestWalletReader{info: domain.OnlinePortfolioInfo{
		Spot: domain.SpotWallet{Assets: []domain.SpotAsset{{
			Asset: "BTC", FreeDecimal: "invalid", LockedDecimal: "0",
		}}},
	}})
	if _, err := reader.ReadSnapshot(context.Background(), SnapshotRequest{}); err == nil {
		t.Fatal("invalid exact Spot risk balance was silently accepted")
	}
}

func TestStrategySessionConfigReaderSelectsConfirmedTargetLeverage(t *testing.T) {
	baseSession := domain.StrategySession{
		SessionID: "session-1", PortfolioID: 1, UserID: 77, Environment: domain.EnvironmentDemo,
		TargetLeverageFacts: []domain.SessionTargetLeverageFact{
			{SessionID: "session-1", VenueID: 10, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures, Symbol: "BTCUSDT", EffectiveLeverage: 5, ConfirmedLeverage: 5},
			{SessionID: "session-1", VenueID: 10, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures, Symbol: "ETHUSDT", EffectiveLeverage: 10, ConfirmedLeverage: 7},
		},
	}
	baseRequest := SessionConfigRequest{
		RouteKey: RouteKey{
			PortfolioID: 1, VenueID: 10, UserID: 77,
			Environment: int32(domain.EnvironmentDemo), Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketPerpetualFutures),
		},
		SessionID: "session-1", Symbol: " ethusdt ",
	}

	t.Run("mixed targets use normalized symbol and confirmed value", func(t *testing.T) {
		got, err := NewStrategySessionConfigReader(riskTestSessionReader{session: baseSession}).ReadSessionConfig(context.Background(), baseRequest)
		if err != nil {
			t.Fatalf("ReadSessionConfig() error = %v", err)
		}
		if got.Leverage != 7 {
			t.Fatalf("leverage = %g, want confirmed ETH leverage 7", got.Leverage)
		}
	})

	tests := []struct {
		name    string
		mutate  func(*domain.StrategySession, *SessionConfigRequest)
		wantErr string
	}{
		{name: "missing target", mutate: func(_ *domain.StrategySession, req *SessionConfigRequest) { req.Symbol = "SOLUSDT" }, wantErr: "no confirmed leverage fact"},
		{name: "wrong route", mutate: func(_ *domain.StrategySession, req *SessionConfigRequest) { req.VenueID = 11 }, wantErr: "no confirmed leverage fact"},
		{name: "ambiguous target", mutate: func(session *domain.StrategySession, _ *SessionConfigRequest) {
			session.TargetLeverageFacts = append(session.TargetLeverageFacts, session.TargetLeverageFacts[1])
		}, wantErr: "ambiguous confirmed leverage facts"},
		{name: "invalid confirmed leverage", mutate: func(session *domain.StrategySession, _ *SessionConfigRequest) {
			session.TargetLeverageFacts[1].ConfirmedLeverage = 0
		}, wantErr: "invalid confirmed leverage"},
		{name: "wrong Session owner", mutate: func(session *domain.StrategySession, _ *SessionConfigRequest) { session.UserID = 88 }, wantErr: "does not match request ownership"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			session := baseSession
			session.TargetLeverageFacts = append([]domain.SessionTargetLeverageFact(nil), baseSession.TargetLeverageFacts...)
			req := baseRequest
			test.mutate(&session, &req)
			_, err := NewStrategySessionConfigReader(riskTestSessionReader{session: session}).ReadSessionConfig(context.Background(), req)
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("ReadSessionConfig() error = %v, want containing %q", err, test.wantErr)
			}
		})
	}
}

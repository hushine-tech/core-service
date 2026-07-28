package risk

import (
	"context"
	"testing"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

func TestSpotRiskUsesMetadataAssetsAndExactFilters(t *testing.T) {
	tests := []struct {
		name     string
		mutate   func(*ReviewRequest, *Snapshot, *SpotRiskFacts)
		wantCode string
	}{
		{name: "limit accepted"},
		{name: "price tick", mutate: func(req *ReviewRequest, _ *Snapshot, _ *SpotRiskFacts) {
			setSpotPrice(req, "50000.005")
		}, wantCode: "SPOT_PRICE_FILTER"},
		{name: "lot step", mutate: func(req *ReviewRequest, _ *Snapshot, _ *SpotRiskFacts) {
			setSpotQty(req, "0.000205")
		}, wantCode: "SPOT_LOT_SIZE"},
		{name: "market lot takes precedence", mutate: func(req *ReviewRequest, _ *Snapshot, facts *SpotRiskFacts) {
			req.OrderType = "MARKET"
			req.TimeInForce = ""
			req.Price = nil
			req.PriceDecimal = nil
			setSpotQty(req, "0.0002")
			facts.Metadata.Filters = append(facts.Metadata.Filters, adapter.SymbolFilter{FilterType: "MARKET_LOT_SIZE", MinQty: "0.001", MaxQty: "100", StepSize: "0.001"})
		}, wantCode: "SPOT_MARKET_LOT_SIZE"},
		{name: "market lot zero bounds falls back to lot", mutate: func(req *ReviewRequest, _ *Snapshot, facts *SpotRiskFacts) {
			req.OrderType = "MARKET"
			req.TimeInForce = ""
			req.Price = nil
			req.PriceDecimal = nil
			facts.Metadata.Filters = append(facts.Metadata.Filters, adapter.SymbolFilter{FilterType: "MARKET_LOT_SIZE", MinQty: "0", MaxQty: "0.00000000", StepSize: "0"})
		}},
		{name: "min notional", mutate: func(req *ReviewRequest, _ *Snapshot, _ *SpotRiskFacts) {
			setSpotQty(req, "0.00001")
		}, wantCode: "SPOT_MIN_NOTIONAL"},
		{name: "disabled zero price bounds", mutate: func(_ *ReviewRequest, _ *Snapshot, facts *SpotRiskFacts) {
			facts.Metadata.Filters[0].MinPrice = "0"
			facts.Metadata.Filters[0].MaxPrice = "0"
		}},
		{name: "buy insufficient usdt", mutate: func(_ *ReviewRequest, snapshot *Snapshot, _ *SpotRiskFacts) {
			snapshot.Balances = []Balance{{Asset: "USDT", AvailableDecimal: "9.99"}}
		}, wantCode: "INSUFFICIENT_QUOTE_BALANCE"},
		{name: "non usdt quote rejected", mutate: func(req *ReviewRequest, snapshot *Snapshot, facts *SpotRiskFacts) {
			req.Symbol = "BTCUSDC"
			facts.Metadata.Symbol = "BTCUSDC"
			facts.Metadata.QuoteAsset = "USDC"
			snapshot.Balances = []Balance{{Asset: "USDC", AvailableDecimal: "100.00"}}
		}, wantCode: "SPOT_QUOTE_UNSUPPORTED"},
		{name: "sell uses base metadata", mutate: func(req *ReviewRequest, snapshot *Snapshot, _ *SpotRiskFacts) {
			req.Side = "SELL"
			snapshot.Balances = []Balance{{Asset: "BTC", AvailableDecimal: "0.0002"}, {Asset: "BTCUSDT", AvailableDecimal: "999"}}
		}},
		{name: "pseudo symbol balance cannot satisfy base", mutate: func(req *ReviewRequest, snapshot *Snapshot, _ *SpotRiskFacts) {
			req.Side = "SELL"
			snapshot.Balances = []Balance{{Asset: "BTCUSDT", AvailableDecimal: "999"}}
		}, wantCode: "INSUFFICIENT_UNLOCKED_QTY"},
		{name: "base precision", mutate: func(req *ReviewRequest, _ *Snapshot, facts *SpotRiskFacts) {
			facts.Metadata.BaseAssetPrecision = 4
			setSpotQty(req, "0.00021")
		}, wantCode: "SPOT_ASSET_PRECISION"},
		{name: "unknown applicable filter", mutate: func(_ *ReviewRequest, _ *Snapshot, facts *SpotRiskFacts) {
			facts.Metadata.Filters = append(facts.Metadata.Filters, adapter.SymbolFilter{FilterType: "FUTURE_MAGIC_FILTER", RawJSON: `{}`})
		}, wantCode: "SPOT_FILTER_UNSUPPORTED:FUTURE_MAGIC_FILTER"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req, snapshot, facts := validSpotRiskCase()
			if tc.mutate != nil {
				tc.mutate(&req, &snapshot, &facts)
			}
			req.SpotFacts = &facts
			gate := NewDefaultGate(DefaultGateConfig{
				CapabilityReader: staticCapabilityReader{capability: spotCapability()},
				SnapshotReader:   staticSnapshotReader{snapshot: snapshot},
			})
			decision, err := gate.Review(context.Background(), req)
			if err != nil {
				t.Fatalf("Review: %v", err)
			}
			if tc.wantCode == "" {
				if decision.Status != DecisionAllow {
					t.Fatalf("decision=%+v", decision)
				}
				return
			}
			if decision.Status != DecisionReject || decision.ReasonCode != tc.wantCode {
				t.Fatalf("decision=%+v, want %s", decision, tc.wantCode)
			}
		})
	}
}

func TestSpotRiskAdvancedExactFilters(t *testing.T) {
	tests := []struct {
		name     string
		mutate   func(*ReviewRequest, *Snapshot, *SpotRiskFacts)
		wantCode string
	}{
		{name: "percent price accepted", mutate: func(_ *ReviewRequest, _ *Snapshot, facts *SpotRiskFacts) {
			facts.Metadata.Filters = append(facts.Metadata.Filters, adapter.SymbolFilter{FilterType: "PERCENT_PRICE", MultiplierDown: "0.8", MultiplierUp: "1.2"})
		}},
		{name: "percent price rejected", mutate: func(req *ReviewRequest, _ *Snapshot, facts *SpotRiskFacts) {
			facts.Metadata.Filters = append(facts.Metadata.Filters, adapter.SymbolFilter{FilterType: "PERCENT_PRICE", MultiplierDown: "0.99", MultiplierUp: "1.01"})
			setSpotPrice(req, "60000")
		}, wantCode: "SPOT_PERCENT_PRICE"},
		{name: "side percent buy rejected", mutate: func(req *ReviewRequest, _ *Snapshot, facts *SpotRiskFacts) {
			facts.Metadata.Filters = append(facts.Metadata.Filters, adapter.SymbolFilter{FilterType: "PERCENT_PRICE_BY_SIDE", BidMultiplierDown: "0.99", BidMultiplierUp: "1.01", AskMultiplierDown: "0.5", AskMultiplierUp: "2"})
			setSpotPrice(req, "60000")
		}, wantCode: "SPOT_PERCENT_PRICE_BY_SIDE"},
		{name: "max position includes locked and open buys", mutate: func(req *ReviewRequest, snapshot *Snapshot, facts *SpotRiskFacts) {
			setSpotQty(req, "0.2")
			snapshot.Balances = []Balance{{Asset: "BTC", AvailableDecimal: "0.4", LockedDecimal: "0.1"}, {Asset: "USDT", AvailableDecimal: "100000"}}
			facts.OpenOrders = []SpotOpenOrder{{Symbol: "BTCUSDT", Side: "BUY", OrigQtyDecimal: "0.4", ExecutedQtyDecimal: "0.1"}}
			facts.Metadata.Filters = append(facts.Metadata.Filters, adapter.SymbolFilter{FilterType: "MAX_POSITION", MaxPosition: "0.99"})
		}, wantCode: "SPOT_MAX_POSITION"},
		{name: "base max asset", mutate: func(req *ReviewRequest, _ *Snapshot, facts *SpotRiskFacts) {
			setSpotQty(req, "0.3")
			facts.AssetFilters = append(facts.AssetFilters, adapter.AssetFilter{FilterType: "MAX_ASSET", Asset: "BTC", Limit: "0.2"})
		}, wantCode: "SPOT_MAX_ASSET"},
		{name: "quote max asset", mutate: func(_ *ReviewRequest, _ *Snapshot, facts *SpotRiskFacts) {
			facts.AssetFilters = append(facts.AssetFilters, adapter.AssetFilter{FilterType: "MAX_ASSET", Asset: "USDT", Limit: "9.99"})
		}, wantCode: "SPOT_MAX_ASSET"},
		{name: "symbol order count", mutate: func(_ *ReviewRequest, _ *Snapshot, facts *SpotRiskFacts) {
			facts.OpenOrders = []SpotOpenOrder{{Symbol: "BTCUSDT", Side: "SELL", OrigQtyDecimal: "1", ExecutedQtyDecimal: "0"}}
			facts.SymbolFilters = append(facts.SymbolFilters, adapter.SymbolFilter{FilterType: "MAX_NUM_ORDERS", MaxNumOrders: 1})
		}, wantCode: "SPOT_MAX_NUM_ORDERS"},
		{name: "exchange order count", mutate: func(_ *ReviewRequest, _ *Snapshot, facts *SpotRiskFacts) {
			facts.OpenOrders = []SpotOpenOrder{{Symbol: "ETHUSDT", Side: "SELL", OrigQtyDecimal: "1", ExecutedQtyDecimal: "0"}}
			facts.ExchangeFilters = append(facts.ExchangeFilters, adapter.SymbolFilter{FilterType: "EXCHANGE_MAX_NUM_ORDERS", MaxNumOrders: 1})
		}, wantCode: "SPOT_MAX_NUM_ORDERS"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req, snapshot, facts := validSpotRiskCase()
			tc.mutate(&req, &snapshot, &facts)
			req.SpotFacts = &facts
			decision, err := NewDefaultGate(DefaultGateConfig{
				CapabilityReader: staticCapabilityReader{capability: spotCapability()},
				SnapshotReader:   staticSnapshotReader{snapshot: snapshot},
			}).Review(context.Background(), req)
			if err != nil {
				t.Fatalf("Review: %v", err)
			}
			if tc.wantCode == "" && decision.Status != DecisionAllow {
				t.Fatalf("decision=%+v", decision)
			}
			if tc.wantCode != "" && decision.ReasonCode != tc.wantCode {
				t.Fatalf("decision=%+v, want %s", decision, tc.wantCode)
			}
		})
	}
}

func validSpotRiskCase() (ReviewRequest, Snapshot, SpotRiskFacts) {
	qty := 0.0002
	price := 50000.0
	priceDecimal := "50000.00"
	req := ReviewRequest{
		PortfolioID: 1, VenueID: 10, UserID: 77,
		Environment: int32(domain.EnvironmentDemo), Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot),
		Symbol: "BTCUSDT", Side: "BUY", Qty: qty, QtyDecimal: "0.00020000", Price: &price, PriceDecimal: &priceDecimal,
		MarkPrice: 50000, MarkPriceDecimal: "50000", OrderType: "LIMIT", TimeInForce: "GTC",
	}
	snapshot := Snapshot{Balances: []Balance{{Asset: "USDT", AvailableDecimal: "10.00000000"}}}
	facts := SpotRiskFacts{
		Metadata: adapter.SpotSymbolRule{
			Symbol: "BTCUSDT", Status: "TRADING", BaseAsset: "BTC", QuoteAsset: "USDT",
			BaseAssetPrecision: 8, QuoteAssetPrecision: 8, SpotTradingAllowed: true,
			OrderTypes: []string{"LIMIT", "MARKET"}, PermissionSets: [][]string{{"SPOT"}},
			Filters: []adapter.SymbolFilter{
				{FilterType: "PRICE_FILTER", MinPrice: "0.01", MaxPrice: "1000000", TickSize: "0.01"},
				{FilterType: "LOT_SIZE", MinQty: "0.00001", MaxQty: "9000", StepSize: "0.00001"},
				{FilterType: "MIN_NOTIONAL", MinNotional: "5", ApplyToMarket: true, AvgPriceMins: 5},
			},
		},
		ReferencePriceDecimal: "50000",
	}
	return req, snapshot, facts
}

func setSpotQty(req *ReviewRequest, value string) {
	_, display, err := NormalizeAuthoritativeDecimal(value, true, 0, false)
	if err != nil {
		panic(err)
	}
	req.QtyDecimal = value
	req.Qty = display
}

func setSpotPrice(req *ReviewRequest, value string) {
	_, display, err := NormalizeAuthoritativeDecimal(value, true, 0, false)
	if err != nil {
		panic(err)
	}
	req.PriceDecimal = &value
	req.Price = &display
}

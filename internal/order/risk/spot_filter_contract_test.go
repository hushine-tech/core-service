package risk

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	filtercontract "github.com/hushine-tech/core-service/internal/order/risk/contract"
)

func TestSpotFilterContractV1(t *testing.T) {
	payload, err := os.ReadFile("testdata/spot_filter_contract_v1.json")
	if err != nil {
		t.Fatalf("read contract: %v", err)
	}
	var document filtercontract.Document
	if err := json.Unmarshal(payload, &document); err != nil {
		t.Fatalf("decode contract: %v", err)
	}
	if document.SchemaVersion != filtercontract.SchemaVersion || len(document.Cases) == 0 {
		t.Fatalf("invalid contract header: version=%q cases=%d", document.SchemaVersion, len(document.Cases))
	}

	for _, vector := range document.Cases {
		vector := vector
		t.Run(vector.Name, func(t *testing.T) {
			req, normalizeCode, err := contractReviewRequest(vector)
			if err != nil {
				t.Fatalf("normalize vector: %v", err)
			}
			if normalizeCode != "" {
				if normalizeCode != vector.ExpectedCode {
					t.Fatalf("normalization code=%q, want %q", normalizeCode, vector.ExpectedCode)
				}
				return
			}

			facts := contractRiskFacts(vector.Facts)
			req.SpotFacts = &facts
			decision, err := NewDefaultGate(DefaultGateConfig{
				CapabilityReader: staticCapabilityReader{capability: spotCapability()},
				SnapshotReader:   staticSnapshotReader{snapshot: contractSnapshot(vector.Balances)},
			}).Review(context.Background(), req)
			if err != nil {
				t.Fatalf("Review: %v", err)
			}
			if vector.ExpectedCode == "" {
				if decision.Status != DecisionAllow {
					t.Fatalf("decision=%+v, want ALLOW", decision)
				}
				return
			}
			if decision.Status != DecisionReject || decision.ReasonCode != vector.ExpectedCode {
				t.Fatalf("decision=%+v, want code %q", decision, vector.ExpectedCode)
			}
		})
	}
}

func contractReviewRequest(vector filtercontract.Case) (ReviewRequest, string, error) {
	qty, qtyDisplay, err := NormalizeAuthoritativeDecimal(vector.Request.QtyDecimal, true, 0, false)
	if err != nil {
		if errors.Is(err, ErrDecimalOutOfRange) {
			return ReviewRequest{}, "ORDER_DECIMAL_OUT_OF_RANGE", nil
		}
		return ReviewRequest{}, "", err
	}
	var price *float64
	var priceDecimal *string
	if vector.Request.PriceDecimal != nil {
		normalized, display, normalizeErr := NormalizeAuthoritativeDecimal(*vector.Request.PriceDecimal, true, 0, false)
		if normalizeErr != nil {
			if errors.Is(normalizeErr, ErrDecimalOutOfRange) {
				return ReviewRequest{}, "ORDER_DECIMAL_OUT_OF_RANGE", nil
			}
			return ReviewRequest{}, "", normalizeErr
		}
		price = &display
		priceDecimal = &normalized
	}
	return ReviewRequest{
		PortfolioID:  1,
		VenueID:      10,
		UserID:       77,
		Environment:  int32(domain.EnvironmentBacktest),
		Exchange:     int32(domain.ExchangeBinance),
		Market:       int32(domain.MarketSpot),
		Symbol:       vector.Request.Symbol,
		Side:         vector.Request.Side,
		OrderType:    vector.Request.OrderType,
		Qty:          qtyDisplay,
		QtyDecimal:   qty,
		Price:        price,
		PriceDecimal: priceDecimal,
		ReduceOnly:   vector.Request.ReduceOnly,
	}, "", nil
}

func contractSnapshot(balances []filtercontract.Balance) Snapshot {
	out := Snapshot{Balances: make([]Balance, 0, len(balances))}
	for _, balance := range balances {
		out.Balances = append(out.Balances, Balance{
			Asset:            balance.Asset,
			AvailableDecimal: balance.AvailableDecimal,
			LockedDecimal:    balance.LockedDecimal,
		})
	}
	return out
}

func contractRiskFacts(value filtercontract.Facts) SpotRiskFacts {
	return SpotRiskFacts{
		Metadata: adapter.SpotSymbolRule{
			Symbol:              value.Metadata.Symbol,
			Status:              value.Metadata.Status,
			BaseAsset:           value.Metadata.BaseAsset,
			QuoteAsset:          value.Metadata.QuoteAsset,
			BaseAssetPrecision:  value.Metadata.BaseAssetPrecision,
			QuoteAssetPrecision: value.Metadata.QuoteAssetPrecision,
			SpotTradingAllowed:  value.Metadata.SpotTradingAllowed,
			PermissionSets:      value.Metadata.PermissionSets,
			OrderTypes:          value.Metadata.OrderTypes,
			Filters:             contractFilters(value.Metadata.Filters),
		},
		ExchangeFilters:       contractFilters(value.ExchangeFilters),
		SymbolFilters:         contractFilters(value.SymbolFilters),
		AssetFilters:          contractAssetFilters(value.AssetFilters),
		ReferencePriceDecimal: value.ReferencePriceDecimal,
		OpenOrders:            contractOpenOrders(value.OpenOrders),
	}
}

func contractFilters(filters []filtercontract.Filter) []adapter.SymbolFilter {
	out := make([]adapter.SymbolFilter, 0, len(filters))
	for _, filter := range filters {
		out = append(out, adapter.SymbolFilter{
			FilterType: filter.FilterType,
			MinPrice:   filter.MinPrice, MaxPrice: filter.MaxPrice, TickSize: filter.TickSize,
			MinQty: filter.MinQty, MaxQty: filter.MaxQty, StepSize: filter.StepSize,
			MinNotional: filter.MinNotional, MaxNotional: filter.MaxNotional,
			MultiplierUp: filter.MultiplierUp, MultiplierDown: filter.MultiplierDown,
			BidMultiplierUp: filter.BidMultiplierUp, BidMultiplierDown: filter.BidMultiplierDown,
			AskMultiplierUp: filter.AskMultiplierUp, AskMultiplierDown: filter.AskMultiplierDown,
			ApplyToMarket: filter.ApplyToMarket, ApplyMinToMarket: filter.ApplyMinToMarket, ApplyMaxToMarket: filter.ApplyMaxToMarket,
			AvgPriceMins: filter.AvgPriceMins, Limit: filter.Limit, MaxPosition: filter.MaxPosition,
			MaxNumOrders: filter.MaxNumOrders, MaxNumAlgoOrders: filter.MaxNumAlgoOrders,
			MaxNumIcebergOrders: filter.MaxNumIcebergOrders, MaxNumOrderAmends: filter.MaxNumOrderAmends,
			MaxNumOrderLists: filter.MaxNumOrderLists, RawJSON: filter.RawJSON,
		})
	}
	return out
}

func contractAssetFilters(filters []filtercontract.AssetFilter) []adapter.AssetFilter {
	out := make([]adapter.AssetFilter, 0, len(filters))
	for _, filter := range filters {
		out = append(out, adapter.AssetFilter{FilterType: filter.FilterType, Asset: filter.Asset, Limit: filter.Limit})
	}
	return out
}

func contractOpenOrders(orders []filtercontract.OpenOrder) []SpotOpenOrder {
	out := make([]SpotOpenOrder, 0, len(orders))
	for _, order := range orders {
		out = append(out, SpotOpenOrder{
			Symbol: order.Symbol, Side: order.Side,
			OrigQtyDecimal: order.OrigQtyDecimal, ExecutedQtyDecimal: order.ExecutedQtyDecimal,
		})
	}
	return out
}

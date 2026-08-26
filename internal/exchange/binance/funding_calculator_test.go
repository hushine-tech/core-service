package binance

import (
	"context"
	"strings"
	"testing"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

func TestFundingSettlementCalculatorOneWayLongUsesExactUSDMFormula(t *testing.T) {
	calculator := fundingCalculatorForTest(t, domain.EnvironmentBacktest)
	result, err := calculator.CalculateFundingSettlement(context.Background(), fundingRequestForTest("ONE_WAY", []adapter.FundingPositionLeg{
		{Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "2"},
	}))
	if err != nil {
		t.Fatalf("CalculateFundingSettlement: %v", err)
	}
	if len(result.Legs) != 1 || result.Legs[0].CalculatedAmountDecimal != "-0.02" || result.Legs[0].AppliedAmountDecimal != "-0.02" {
		t.Fatalf("legs = %#v, want exact -0.02 calculation and application", result.Legs)
	}
	if result.CalculatedAmountDecimal != "-0.02" || result.AppliedAmountDecimal != "-0.02" || result.ReconciliationDeltaDecimal != "0" {
		t.Fatalf("totals = %#v", result)
	}
	if result.CalculatorVersion != "binance-usdm-linear-v1" {
		t.Fatalf("calculator version = %q", result.CalculatorVersion)
	}
}

func TestFundingSettlementCalculatorHedgeCalculatesEachSignedLeg(t *testing.T) {
	calculator := fundingCalculatorForTest(t, domain.EnvironmentBacktest)
	result, err := calculator.CalculateFundingSettlement(context.Background(), fundingRequestForTest("HEDGE", []adapter.FundingPositionLeg{
		{Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: "cross", SignedQtyDecimal: "2"},
		{Symbol: "BTCUSDT", PositionSide: "SHORT", MarginMode: "cross", SignedQtyDecimal: "-1.5"},
	}))
	if err != nil {
		t.Fatalf("CalculateFundingSettlement: %v", err)
	}
	if len(result.Legs) != 2 || result.Legs[0].CalculatedAmountDecimal != "-0.02" || result.Legs[1].CalculatedAmountDecimal != "0.015" {
		t.Fatalf("legs = %#v, want LONG=-0.02 SHORT=0.015", result.Legs)
	}
	if result.CalculatedAmountDecimal != "-0.005" || result.AppliedAmountDecimal != "-0.005" {
		t.Fatalf("totals = %#v, want exact -0.005", result)
	}
}

func TestFundingSettlementCalculatorAssignsActualResidualToGreatestAbsoluteLeg(t *testing.T) {
	calculator := fundingCalculatorForTest(t, domain.EnvironmentLive)
	actual := "-0.00500001"
	req := fundingRequestForTest("HEDGE", []adapter.FundingPositionLeg{
		{Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: "cross", SignedQtyDecimal: "2"},
		{Symbol: "BTCUSDT", PositionSide: "SHORT", MarginMode: "cross", SignedQtyDecimal: "-1.5"},
	})
	req.ActualAmountDecimal = &actual
	result, err := calculator.CalculateFundingSettlement(context.Background(), req)
	if err != nil {
		t.Fatalf("CalculateFundingSettlement: %v", err)
	}
	if result.Legs[0].AppliedAmountDecimal != "-0.02000001" || result.Legs[1].AppliedAmountDecimal != "0.015" {
		t.Fatalf("applied legs = %#v, want residual -0.00000001 assigned to LONG", result.Legs)
	}
	if result.CalculatedAmountDecimal != "-0.005" || result.AppliedAmountDecimal != "-0.00500001" || result.ReconciliationDeltaDecimal != "-0.00000001" {
		t.Fatalf("totals = %#v", result)
	}
}

func TestFundingSettlementCalculatorResidualTieBreaksBySymbolThenSide(t *testing.T) {
	calculator := fundingCalculatorForTest(t, domain.EnvironmentLive)
	actual := "0.00000001"
	req := fundingRequestForTest("HEDGE", []adapter.FundingPositionLeg{
		{Symbol: "ZECUSDT", PositionSide: "SHORT", MarginMode: "isolated", SignedQtyDecimal: "-1"},
		{Symbol: "ADAUSDT", PositionSide: "LONG", MarginMode: "cross", SignedQtyDecimal: "1"},
	})
	req.ActualAmountDecimal = &actual
	result, err := calculator.CalculateFundingSettlement(context.Background(), req)
	if err != nil {
		t.Fatalf("CalculateFundingSettlement: %v", err)
	}
	bySymbol := make(map[string]adapter.FundingSettlementLeg, len(result.Legs))
	for _, leg := range result.Legs {
		bySymbol[leg.Symbol] = leg
	}
	if bySymbol["ADAUSDT"].AppliedAmountDecimal != "-0.00999999" || bySymbol["ZECUSDT"].AppliedAmountDecimal != "0.01" {
		t.Fatalf("applied legs = %#v, want residual assigned to ADAUSDT/LONG", result.Legs)
	}
}

func TestFundingSettlementCalculatorResidualTieBreaksBySideForSameSymbol(t *testing.T) {
	calculator := fundingCalculatorForTest(t, domain.EnvironmentLive)
	actual := "0.00000001"
	req := fundingRequestForTest("HEDGE", []adapter.FundingPositionLeg{
		{Symbol: "BTCUSDT", PositionSide: "SHORT", MarginMode: "cross", SignedQtyDecimal: "-1"},
		{Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: "cross", SignedQtyDecimal: "1"},
	})
	req.ActualAmountDecimal = &actual
	result, err := calculator.CalculateFundingSettlement(context.Background(), req)
	if err != nil {
		t.Fatalf("CalculateFundingSettlement: %v", err)
	}
	bySide := make(map[string]adapter.FundingSettlementLeg, len(result.Legs))
	for _, leg := range result.Legs {
		bySide[leg.PositionSide] = leg
	}
	if bySide["LONG"].AppliedAmountDecimal != "-0.00999999" || bySide["SHORT"].AppliedAmountDecimal != "0.01" {
		t.Fatalf("applied legs = %#v, want same-symbol residual assigned to LONG", result.Legs)
	}
}

func TestFundingSettlementCalculatorPreservesZeroAndMarginMode(t *testing.T) {
	calculator := fundingCalculatorForTest(t, domain.EnvironmentBacktest)
	result, err := calculator.CalculateFundingSettlement(context.Background(), fundingRequestForTest("HEDGE", []adapter.FundingPositionLeg{
		{Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: "cross", SignedQtyDecimal: "0"},
		{Symbol: "ETHUSDT", PositionSide: "SHORT", MarginMode: "isolated", SignedQtyDecimal: "-1"},
	}))
	if err != nil {
		t.Fatalf("CalculateFundingSettlement: %v", err)
	}
	if len(result.Legs) != 2 || result.Legs[0].CalculatedAmountDecimal != "0" || result.Legs[0].MarginMode != "cross" || result.Legs[1].MarginMode != "isolated" {
		t.Fatalf("legs = %#v, want zero leg with retained cross/isolated attribution", result.Legs)
	}
}

func TestFundingSettlementCalculatorRejectsInvalidContracts(t *testing.T) {
	validRoute := fundingRequestForTest("HEDGE", []adapter.FundingPositionLeg{
		{Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: "cross", SignedQtyDecimal: "1"},
		{Symbol: "BTCUSDT", PositionSide: "SHORT", MarginMode: "cross", SignedQtyDecimal: "-1"},
	})
	tests := []struct {
		name   string
		mutate func(*adapter.FundingSettlementRequest)
	}{
		{name: "duplicate side", mutate: func(req *adapter.FundingSettlementRequest) { req.PositionLegs[1].PositionSide = "LONG" }},
		{name: "invalid decimal", mutate: func(req *adapter.FundingSettlementRequest) { req.FundingRateDecimal = "1/3" }},
		{name: "Spot route", mutate: func(req *adapter.FundingSettlementRequest) { req.Route.Market = domain.MarketSpot }},
		{name: "non-USDT settlement", mutate: func(req *adapter.FundingSettlementRequest) { req.SettlementAsset = "USDC" }},
		{name: "wrong signed LONG quantity", mutate: func(req *adapter.FundingSettlementRequest) { req.PositionLegs[0].SignedQtyDecimal = "-1" }},
		{name: "wrong signed SHORT quantity", mutate: func(req *adapter.FundingSettlementRequest) { req.PositionLegs[1].SignedQtyDecimal = "1" }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := validRoute
			req.PositionLegs = append([]adapter.FundingPositionLeg(nil), validRoute.PositionLegs...)
			tc.mutate(&req)
			calculator := fundingCalculatorForTest(t, domain.EnvironmentBacktest)
			if result, err := calculator.CalculateFundingSettlement(context.Background(), req); err == nil {
				t.Fatalf("result = %#v, want invalid contract rejection", result)
			}
		})
	}
}

func TestFundingSettlementCalculatorNeverUsesExponentOrFloatPrecision(t *testing.T) {
	calculator := fundingCalculatorForTest(t, domain.EnvironmentBacktest)
	req := fundingRequestForTest("ONE_WAY", []adapter.FundingPositionLeg{
		{Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "isolated", SignedQtyDecimal: "9007199254740993"},
	})
	req.MarkPriceDecimal = "0.00000001"
	req.FundingRateDecimal = "0.00000001"
	result, err := calculator.CalculateFundingSettlement(context.Background(), req)
	if err != nil {
		t.Fatalf("CalculateFundingSettlement: %v", err)
	}
	if result.CalculatedAmountDecimal != "-0.9007199254740993" {
		t.Fatalf("calculated total = %q, want exact value beyond float64 integer precision", result.CalculatedAmountDecimal)
	}
	for _, value := range []string{result.CalculatedAmountDecimal, result.AppliedAmountDecimal, result.ReconciliationDeltaDecimal} {
		if strings.ContainsAny(value, "eE/") {
			t.Fatalf("non-canonical decimal output %q", value)
		}
	}
}

func fundingCalculatorForTest(t *testing.T, environment domain.Environment) adapter.FundingSettlementCalculator {
	t.Helper()
	route := adapter.Route{VenueID: 7, Exchange: domain.ExchangeBinance, Environment: environment, Market: domain.MarketPerpetualFutures}
	factory := NewFactory(route, nil)
	if environment == domain.EnvironmentBacktest {
		factory = NewBacktestFactory(route)
	}
	calculator, err := factory.FundingSettlementCalculator()
	if err != nil {
		t.Fatalf("FundingSettlementCalculator: %v", err)
	}
	return calculator
}

func fundingRequestForTest(positionMode string, legs []adapter.FundingPositionLeg) adapter.FundingSettlementRequest {
	return adapter.FundingSettlementRequest{
		Route:              adapter.Route{VenueID: 7, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentBacktest, Market: domain.MarketPerpetualFutures},
		FundingRateDecimal: "0.0001",
		MarkPriceDecimal:   "100",
		SettlementAsset:    "USDT",
		PositionMode:       positionMode,
		PositionLegs:       legs,
	}
}

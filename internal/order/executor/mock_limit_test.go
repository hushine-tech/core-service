package executor

import (
	"context"
	"testing"

	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

func TestMockLimitBuyFillsWhenMarkTouchesPrice(t *testing.T) {
	result, err := NewMockExecutor().Execute(context.Background(), OrderRequest{
		PortfolioID:      1,
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		OrderType:        "LIMIT",
		TimeInForce:      "GTC",
		QtyDecimal:       "0.2",
		PriceDecimal:     stringPtr("3000"),
		MarkPriceDecimal: "2999",
	}, portfoliometa.Meta{VenueID: 10, DefaultFeeRate: 0.001})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if result.Status != "FILLED" || result.AvgPriceDecimal != "3000" || len(result.Fills) != 1 {
		t.Fatalf("result = %+v, want filled limit", result)
	}
}

func TestMockLimitRemainsOpenWhenMarkDoesNotTouchPrice(t *testing.T) {
	result, err := NewMockExecutor().Execute(context.Background(), OrderRequest{
		PortfolioID:      1,
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		OrderType:        "LIMIT",
		TimeInForce:      "GTC",
		QtyDecimal:       "0.2",
		PriceDecimal:     stringPtr("3000"),
		MarkPriceDecimal: "3001",
	}, portfoliometa.Meta{VenueID: 10, DefaultFeeRate: 0.001})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if result.Status != "NEW" || result.ExecutedQtyDecimal != "0" || result.RemainingQtyDecimal != "0.2" {
		t.Fatalf("result = %+v, want open limit", result)
	}
}

func stringPtr(value string) *string {
	return &value
}

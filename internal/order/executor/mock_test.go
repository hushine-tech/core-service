package executor

import (
	"context"
	"testing"

	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

var testMeta = portfoliometa.Meta{
	PortfolioID:    1,
	Environment:    environmentBacktest,
	Exchange:       exchangeBinance,
	Market:         marketPerpetualFutures,
	DefaultFeeRate: 0.0004,
	SlippageBps:    5.0,
}

func TestMockExecutor_BUY_slippage(t *testing.T) {
	e := NewMockExecutor()
	req := OrderRequest{Symbol: "BTCUSDT", Side: "BUY", QtyDecimal: "0.1", MarkPriceDecimal: "50000"}
	res, err := e.Execute(context.Background(), req, testMeta)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != "FILLED" {
		t.Errorf("status: got %q", res.Status)
	}
	if res.AvgPriceDecimal != "50025" {
		t.Errorf("avg_price_decimal: got %s, want 50025", res.AvgPriceDecimal)
	}
}

func TestMockExecutor_SELL_slippage(t *testing.T) {
	e := NewMockExecutor()
	req := OrderRequest{Symbol: "BTCUSDT", Side: "SELL", QtyDecimal: "0.1", MarkPriceDecimal: "50000"}
	res, _ := e.Execute(context.Background(), req, testMeta)
	if res.AvgPriceDecimal != "49975" {
		t.Errorf("avg_price_decimal: got %s, want 49975", res.AvgPriceDecimal)
	}
}

func TestMockExecutor_zeroSlippage(t *testing.T) {
	e := NewMockExecutor()
	meta := testMeta
	meta.SlippageBps = 0
	req := OrderRequest{Symbol: "BTCUSDT", Side: "BUY", QtyDecimal: "1", MarkPriceDecimal: "30000"}
	res, _ := e.Execute(context.Background(), req, meta)
	if res.AvgPriceDecimal != "30000" {
		t.Errorf("avg_price_decimal with zero slippage: got %s", res.AvgPriceDecimal)
	}
}

func TestMockExecutor_fee(t *testing.T) {
	e := NewMockExecutor()
	// qty=0.1, fill_price=50025 (50000*1.0005), fee_rate=0.0004
	req := OrderRequest{Symbol: "BTCUSDT", Side: "BUY", QtyDecimal: "0.1", MarkPriceDecimal: "50000"}
	res, _ := e.Execute(context.Background(), req, testMeta)
	if len(res.Fills) != 1 || res.Fills[0].FeeDecimal != "2.001" {
		t.Errorf("fee: got %+v, want 2.001", res.Fills)
	}
}

func TestMockExecutor_limitPrice(t *testing.T) {
	e := NewMockExecutor()
	price := "49000"
	req := OrderRequest{Symbol: "BTCUSDT", Side: "BUY", QtyDecimal: "1", MarkPriceDecimal: "50000", PriceDecimal: &price}
	res, _ := e.Execute(context.Background(), req, testMeta)
	if res.AvgPriceDecimal != "49024.5" {
		t.Errorf("avg_price_decimal with limit: got %s, want 49024.5", res.AvgPriceDecimal)
	}
}

func TestMockExecutor_orderIDUnique(t *testing.T) {
	e := NewMockExecutor()
	req := OrderRequest{Symbol: "BTCUSDT", Side: "BUY", QtyDecimal: "1", MarkPriceDecimal: "50000"}
	r1, _ := e.Execute(context.Background(), req, testMeta)
	r2, _ := e.Execute(context.Background(), req, testMeta)
	if r1.ExchangeOrderID == r2.ExchangeOrderID {
		t.Error("exchange_order_id should be unique per order")
	}
}

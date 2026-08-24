package repository

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/config"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
)

func TestSpotRiskFactRepositoryImmutableExactRoundTrip(t *testing.T) {
	if strings.TrimSpace(os.Getenv("ORDER_DATABASE_HOST")) == "" {
		t.Skip("canonical ORDER_DATABASE_* fields are required for Spot risk fact round-trip acceptance")
	}
	cfg := config.Default()
	_ = cfg.ApplyEnvOverrides()
	dsn := cfg.OrderDatabase.DSN()
	repo, err := NewTimescaleRepository(dsn, nil)
	if err != nil {
		t.Fatalf("canonical order database is unavailable: %v", err)
	}
	t.Cleanup(func() { _ = repo.db.Close() })

	suffix := time.Now().UnixNano()
	record := orderrisk.StoredSpotRiskFact{
		SnapshotID:  fmt.Sprintf("spot-risk-fact-immutable-%d", suffix),
		SessionID:   fmt.Sprintf("spot-risk-session-immutable-%d", suffix),
		PortfolioID: 910000000001,
		VenueID:     910000000002,
		UserID:      910000000003,
		Exchange:    1,
		Environment: 0,
		Market:      1,
		Symbol:      "BTCUSDT",
		CapturedAt:  time.Date(2026, 7, 18, 12, 34, 56, 123456000, time.UTC),
		Facts: orderrisk.SpotRiskFacts{
			SnapshotID: fmt.Sprintf("spot-risk-fact-immutable-%d", suffix),
			CapturedAt: time.Date(2026, 7, 18, 12, 34, 56, 123456000, time.UTC),
			Metadata: adapter.SpotSymbolRule{
				Symbol: "BTCUSDT", Status: "TRADING", BaseAsset: "BTC", QuoteAsset: "USDT",
				BaseAssetPrecision: 18, QuoteAssetPrecision: 18, SpotTradingAllowed: true,
				PermissionSets: [][]string{{"SPOT"}}, OrderTypes: []string{"LIMIT", "MARKET"},
				Filters: []adapter.SymbolFilter{{
					FilterType: "LOT_SIZE", MinQty: "0.000000000000000001",
					MaxQty: "99999999999999999999.999999999999999999", StepSize: "0.000000000000000001",
				}},
			},
			ReferencePriceDecimal: "9007199254740993.00000000",
			AveragePriceDecimal:   "0.00000001",
			AveragePriceMins:      5,
			AssetFilters:          []adapter.AssetFilter{{FilterType: "MAX_ASSET", Asset: "USDT", Limit: "99999999999999999999.999999999999999999"}},
		},
	}
	ctx := context.Background()
	_, _ = repo.db.ExecContext(ctx, `DELETE FROM spot_session_risk_facts WHERE snapshot_id=$1`, record.SnapshotID)
	t.Cleanup(func() {
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM spot_session_risk_facts WHERE snapshot_id=$1`, record.SnapshotID)
	})

	if err := repo.SaveSpotRiskFact(ctx, record); err != nil {
		t.Fatalf("SaveSpotRiskFact: %v", err)
	}
	conflict := record
	conflict.Facts.ReferencePriceDecimal = "1"
	if err := repo.SaveSpotRiskFact(ctx, conflict); err != nil {
		t.Fatalf("idempotent SaveSpotRiskFact: %v", err)
	}

	got, err := repo.LoadSpotRiskFact(ctx, record.SnapshotID)
	if err != nil {
		t.Fatalf("LoadSpotRiskFact: %v", err)
	}
	if !reflect.DeepEqual(got, record) {
		t.Fatalf("round trip mismatch\n got: %#v\nwant: %#v", got, record)
	}
}

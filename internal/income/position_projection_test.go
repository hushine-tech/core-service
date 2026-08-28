package income

import (
	"context"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
)

func TestPositionProjectionRecoversOneWayFromExactSnapshotAndOutOfOrderFills(t *testing.T) {
	t0 := time.Unix(100, 0).UTC()
	projector := NewPositionProjector()
	err := projector.Recover(context.Background(), ProjectionSeed{
		SessionID: "session-1", VenueID: 9, SnapshotAt: t0, PositionMode: "one_way", MarginMode: "cross",
		Positions: []domain.FuturesPosition{{
			Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross",
			PositionQty: 1, SignedQtyDecimal: "1.000000000000000001",
		}},
		Fills: []lifecycle.Event{
			projectionFill("trade-2", "BTCUSDT", "SELL", 0, "0.25", t0.Add(2*time.Minute), "fill"),
			projectionFill("trade-1", "BTCUSDT", "BUY", 0, "0.5", t0.Add(time.Minute), "fill"),
			projectionFill("trade-1", "BTCUSDT", "BUY", 0, "0.5", t0.Add(time.Minute), "fill"),
		},
	})
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	legs, err := projector.LegsAt(context.Background(), "session-1", 9, "BTCUSDT", t0.Add(90*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(legs) != 1 || legs[0].PositionSide != "BOTH" || legs[0].SignedQtyDecimal != "1.500000000000000001" {
		t.Fatalf("midpoint legs = %+v", legs)
	}
	legs, err = projector.LegsAt(context.Background(), "session-1", 9, "BTCUSDT", t0.Add(3*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if legs[0].SignedQtyDecimal != "1.250000000000000001" {
		t.Fatalf("final quantity = %q", legs[0].SignedQtyDecimal)
	}
}

func TestPositionProjectionKeepsHedgeLegsSymbolsAndMarginAttribution(t *testing.T) {
	t0 := time.Unix(200, 0).UTC()
	projector := NewPositionProjector()
	if err := projector.Recover(context.Background(), ProjectionSeed{
		SessionID: "hedge", VenueID: 10, SnapshotAt: t0, PositionMode: "hedge", MarginMode: "cross",
		Positions: []domain.FuturesPosition{
			{Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: "cross", SignedQtyDecimal: "2"},
			{Symbol: "BTCUSDT", PositionSide: "SHORT", MarginMode: "cross", SignedQtyDecimal: "-1.5"},
			{Symbol: "ETHUSDT", PositionSide: "LONG", MarginMode: "isolated", SignedQtyDecimal: "3"},
		},
		Fills: []lifecycle.Event{
			projectionFill("liquidation-1", "BTCUSDT", "SELL", 1, "0.25", t0.Add(time.Minute), "liquidation"),
			projectionFill("adl-1", "BTCUSDT", "BUY", 2, "0.5", t0.Add(2*time.Minute), "liquidation"),
		},
	}); err != nil {
		t.Fatal(err)
	}
	legs, err := projector.LegsAt(context.Background(), "hedge", 10, "BTCUSDT", t0.Add(3*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if len(legs) != 2 || legs[0].PositionSide != "LONG" || legs[0].SignedQtyDecimal != "1.75" ||
		legs[1].PositionSide != "SHORT" || legs[1].SignedQtyDecimal != "-1" || legs[1].MarginMode != "cross" {
		t.Fatalf("hedge legs = %+v", legs)
	}
	eth, err := projector.LegsAt(context.Background(), "hedge", 10, "ETHUSDT", t0.Add(3*time.Minute))
	if err != nil || len(eth) != 1 || eth[0].MarginMode != "isolated" || eth[0].SignedQtyDecimal != "3" {
		t.Fatalf("ETH isolated legs=%+v err=%v", eth, err)
	}
}

func TestPositionProjectionKeepsHedgeIsolatedLegsSeparate(t *testing.T) {
	t0 := time.Unix(225, 0).UTC()
	projector := NewPositionProjector()
	if err := projector.Recover(context.Background(), ProjectionSeed{
		SessionID: "hedge-isolated", VenueID: 12, SnapshotAt: t0, PositionMode: "hedge", MarginMode: "isolated",
		Positions: []domain.FuturesPosition{
			{Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: "isolated", SignedQtyDecimal: "2"},
			{Symbol: "BTCUSDT", PositionSide: "SHORT", MarginMode: "isolated", SignedQtyDecimal: "-1"},
		},
		Fills: []lifecycle.Event{
			projectionFill("isolated-long", "BTCUSDT", "BUY", portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_LONG, "1", t0.Add(time.Minute), "fill"),
			projectionFill("isolated-short", "BTCUSDT", "SELL", portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_SHORT, "2", t0.Add(2*time.Minute), "fill"),
		},
	}); err != nil {
		t.Fatal(err)
	}
	legs, err := projector.LegsAt(context.Background(), "hedge-isolated", 12, "BTCUSDT", t0.Add(3*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if len(legs) != 2 || legs[0].PositionSide != "LONG" || legs[0].MarginMode != "isolated" || legs[0].SignedQtyDecimal != "3" ||
		legs[1].PositionSide != "SHORT" || legs[1].MarginMode != "isolated" || legs[1].SignedQtyDecimal != "-3" {
		t.Fatalf("isolated hedge legs were netted or misattributed: %+v", legs)
	}
}

func TestPositionProjectionTradingModeMatrixKeepsBTCETHAndZECIndependent(t *testing.T) {
	t0 := time.Unix(240, 0).UTC()
	for _, tc := range []struct {
		name         string
		positionMode string
		marginMode   string
	}{
		{name: "one-way-cross", positionMode: "one_way", marginMode: "cross"},
		{name: "one-way-isolated", positionMode: "one_way", marginMode: "isolated"},
		{name: "hedge-cross", positionMode: "hedge", marginMode: "cross"},
		{name: "hedge-isolated", positionMode: "hedge", marginMode: "isolated"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			symbolCases := []struct {
				symbol                          string
				initialLong, initialShort, fill string
				wantOneWay, wantLong, wantShort string
			}{
				{symbol: "BTCUSDT", initialLong: "1", initialShort: "-0.5", fill: "0.25", wantOneWay: "1.25", wantLong: "1", wantShort: "-0.75"},
				{symbol: "ETHUSDT", initialLong: "2", initialShort: "-1", fill: "0.5", wantOneWay: "2.5", wantLong: "2", wantShort: "-1.5"},
				{symbol: "ZECUSDT", initialLong: "3", initialShort: "-1.5", fill: "0.75", wantOneWay: "3.75", wantLong: "3", wantShort: "-2.25"},
			}
			positions := make([]domain.FuturesPosition, 0, 6)
			fills := make([]lifecycle.Event, 0, 3)
			for index, symbolCase := range symbolCases {
				if tc.positionMode == "one_way" {
					positions = append(positions, domain.FuturesPosition{
						Symbol: symbolCase.symbol, PositionSide: "BOTH", MarginMode: tc.marginMode, SignedQtyDecimal: symbolCase.initialLong,
					})
					fills = append(fills, projectionFill(
						"one-way-"+symbolCase.symbol, symbolCase.symbol, "BUY", 0, symbolCase.fill, t0.Add(time.Duration(index+1)*time.Second), "fill",
					))
					continue
				}
				positions = append(positions,
					domain.FuturesPosition{Symbol: symbolCase.symbol, PositionSide: "LONG", MarginMode: tc.marginMode, SignedQtyDecimal: symbolCase.initialLong},
					domain.FuturesPosition{Symbol: symbolCase.symbol, PositionSide: "SHORT", MarginMode: tc.marginMode, SignedQtyDecimal: symbolCase.initialShort},
				)
				fills = append(fills, projectionFill(
					"hedge-"+symbolCase.symbol, symbolCase.symbol, "SELL", portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_SHORT,
					symbolCase.fill, t0.Add(time.Duration(index+1)*time.Second), "fill",
				))
			}

			projector := NewPositionProjector()
			if err := projector.Recover(context.Background(), ProjectionSeed{
				SessionID: tc.name, VenueID: 13, SnapshotAt: t0,
				PositionMode: tc.positionMode, MarginMode: tc.marginMode,
				Positions: positions, Fills: fills,
			}); err != nil {
				t.Fatal(err)
			}
			for _, symbolCase := range symbolCases {
				legs, err := projector.LegsAt(context.Background(), tc.name, 13, symbolCase.symbol, t0.Add(5*time.Second))
				if err != nil {
					t.Fatalf("%s: %v", symbolCase.symbol, err)
				}
				if tc.positionMode == "one_way" {
					if len(legs) != 1 || legs[0].PositionSide != "BOTH" || legs[0].MarginMode != tc.marginMode || legs[0].SignedQtyDecimal != symbolCase.wantOneWay {
						t.Fatalf("%s one-way legs = %+v", symbolCase.symbol, legs)
					}
					continue
				}
				if len(legs) != 2 || legs[0].PositionSide != "LONG" || legs[0].SignedQtyDecimal != symbolCase.wantLong ||
					legs[1].PositionSide != "SHORT" || legs[1].SignedQtyDecimal != symbolCase.wantShort ||
					legs[0].MarginMode != tc.marginMode || legs[1].MarginMode != tc.marginMode {
					t.Fatalf("%s hedge legs = %+v", symbolCase.symbol, legs)
				}
			}
		})
	}
}

func TestPositionProjectionFillDedupeUsesCanonicalCompositeIdentity(t *testing.T) {
	t0 := time.Unix(250, 0).UTC()
	btcFirst := projectionFill("shared-trade", "BTCUSDT", "BUY", 0, "1", t0.Add(time.Second), "fill")
	btcFirst.ExchangeOrderID = "btc-order-1"
	btcFirst.FillDelta.ExchangeOrderID = "btc-order-1"
	ethSameTrade := projectionFill("shared-trade", "ETHUSDT", "BUY", 0, "2", t0.Add(2*time.Second), "fill")
	ethSameTrade.ExchangeOrderID = "eth-order-1"
	ethSameTrade.FillDelta.ExchangeOrderID = "eth-order-1"
	btcOtherOrder := projectionFill("shared-trade", "BTCUSDT", "BUY", 0, "3", t0.Add(3*time.Second), "fill")
	btcOtherOrder.ExchangeOrderID = "btc-order-2"
	btcOtherOrder.FillDelta.ExchangeOrderID = "btc-order-2"
	projector := NewPositionProjector()
	if err := projector.Recover(context.Background(), ProjectionSeed{
		SessionID: "composite", VenueID: 10, SnapshotAt: t0, PositionMode: "one_way", MarginMode: "cross",
		Positions: []domain.FuturesPosition{
			{Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "0"},
			{Symbol: "ETHUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "0"},
		},
		Fills: []lifecycle.Event{btcFirst, ethSameTrade, btcOtherOrder},
	}); err != nil {
		t.Fatal(err)
	}
	btc, err := projector.LegsAt(context.Background(), "composite", 10, "BTCUSDT", t0.Add(4*time.Second))
	if err != nil || len(btc) != 1 || btc[0].SignedQtyDecimal != "4" {
		t.Fatalf("BTC composite fills=%+v err=%v", btc, err)
	}
	eth, err := projector.LegsAt(context.Background(), "composite", 10, "ETHUSDT", t0.Add(4*time.Second))
	if err != nil || len(eth) != 1 || eth[0].SignedQtyDecimal != "2" {
		t.Fatalf("ETH composite fills=%+v err=%v", eth, err)
	}
}

func TestPositionProjectionUsesAccountUpdateAsAuthoritativeCheckpoint(t *testing.T) {
	t0 := time.Unix(300, 0).UTC()
	projector := NewPositionProjector()
	if err := projector.Recover(context.Background(), ProjectionSeed{
		SessionID: "checkpoint", VenueID: 11, SnapshotAt: t0, PositionMode: "one_way", MarginMode: "cross",
		Positions: []domain.FuturesPosition{{Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "1"}},
		Fills:     []lifecycle.Event{projectionFill("pre-checkpoint", "BTCUSDT", "BUY", 0, "0.5", t0.Add(time.Minute), "fill")},
	}); err != nil {
		t.Fatal(err)
	}
	checkpointAt := t0.Add(2 * time.Minute)
	if err := projector.ApplyAccountEvent(context.Background(), "checkpoint", 11, adapter.UserDataEvent{
		Kind: adapter.UserDataEventAccountUpdate, TransactionTime: checkpointAt,
		Account: &adapter.UserDataAccountEvent{Reason: "order", Positions: []adapter.AccountPositionChange{{
			Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "1.75",
		}}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := projector.ApplyFill(context.Background(), "checkpoint", 11,
		projectionFill("post-checkpoint", "BTCUSDT", "SELL", 0, "0.25", checkpointAt.Add(time.Minute), "fill")); err != nil {
		t.Fatal(err)
	}
	legs, err := projector.LegsAt(context.Background(), "checkpoint", 11, "BTCUSDT", checkpointAt.Add(2*time.Minute))
	if err != nil || len(legs) != 1 || legs[0].SignedQtyDecimal != "1.5" {
		t.Fatalf("checkpoint legs=%+v err=%v", legs, err)
	}
}

func TestPositionProjectionFailsClosedOnInexactOrAmbiguousFacts(t *testing.T) {
	t0 := time.Unix(400, 0).UTC()
	tests := []struct {
		name string
		seed ProjectionSeed
	}{
		{
			name: "float-only starting position",
			seed: ProjectionSeed{SessionID: "s", VenueID: 1, SnapshotAt: t0, PositionMode: "one_way", MarginMode: "cross",
				Positions: []domain.FuturesPosition{{Symbol: "BTCUSDT", PositionSide: "BOTH", PositionQty: 0.1, MarginMode: "cross"}}},
		},
		{
			name: "duplicate position key",
			seed: ProjectionSeed{SessionID: "s", VenueID: 1, SnapshotAt: t0, PositionMode: "one_way", MarginMode: "cross",
				Positions: []domain.FuturesPosition{
					{Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "1"},
					{Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "2"},
				}},
		},
		{
			name: "Hedge leg sign mismatch",
			seed: ProjectionSeed{SessionID: "s", VenueID: 1, SnapshotAt: t0, PositionMode: "hedge", MarginMode: "cross",
				Positions: []domain.FuturesPosition{{Symbol: "BTCUSDT", PositionSide: "SHORT", MarginMode: "cross", SignedQtyDecimal: "1"}}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := NewPositionProjector().Recover(context.Background(), tc.seed); err == nil {
				t.Fatal("invalid projection seed was accepted")
			}
		})
	}
}

type projectionRecoverySnapshotReader struct {
	snapshot domain.OnlinePortfolioInfo
}

func (r projectionRecoverySnapshotReader) FundingProjectionSnapshot(context.Context, ReconciliationCandidate) (domain.OnlinePortfolioInfo, error) {
	return r.snapshot, nil
}

type projectionRecoveryFillReader struct {
	events []lifecycle.Event
}

func (r projectionRecoveryFillReader) ListLifecycleEvents(_ context.Context, _ string, afterEventID int64, limit int) ([]lifecycle.Event, error) {
	out := make([]lifecycle.Event, 0, limit)
	for _, event := range r.events {
		if event.EventID > afterEventID && len(out) < limit {
			out = append(out, event)
		}
	}
	return out, nil
}

func TestPositionProjectionRecoveryUsesCanonicalSessionStartingSnapshotAndExactLaterFills(t *testing.T) {
	t0 := time.Unix(500, 0).UTC()
	projector := NewPositionProjector()
	recovery := NewPositionProjectionRecovery(projector, projectionRecoverySnapshotReader{snapshot: domain.OnlinePortfolioInfo{
		UpdatedAt: t0,
		Futures: domain.FuturesWallet{Positions: []domain.FuturesPosition{{
			VenueID: 91, Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "1.000000000000000001",
		}}},
	}}, projectionRecoveryFillReader{events: []lifecycle.Event{
		{EventID: 1, SessionID: "recover", VenueID: 91, OccurredAt: t0.Add(-time.Second), ExchangeTradeID: "old", Side: "BUY", FillDelta: lifecycle.FillDelta{ExchangeTradeID: "old", Symbol: "BTCUSDT", QtyDecimal: "9"}},
		{EventID: 2, SessionID: "recover", VenueID: 91, OccurredAt: t0.Add(time.Second), ExchangeTradeID: "new", Side: "SELL", FillDelta: lifecycle.FillDelta{ExchangeTradeID: "new", Symbol: "BTCUSDT", QtyDecimal: "0.25"}},
	}})
	err := recovery.RecoverFundingProjection(context.Background(), ReconciliationCandidate{
		SessionID: "recover", UserID: 7, Route: adapter.Route{VenueID: 91},
		PositionMode: int16(domain.PositionModeOneWay), MarginMode: int16(domain.MarginModeCross),
	})
	if err != nil {
		t.Fatal(err)
	}
	legs, err := projector.LegsAt(context.Background(), "recover", 91, "BTCUSDT", t0.Add(2*time.Second))
	if err != nil || len(legs) != 1 || legs[0].SignedQtyDecimal != "0.750000000000000001" {
		t.Fatalf("recovered legs=%+v err=%v", legs, err)
	}
}

func TestPositionProjectionRecoverySelectsExactVenueFromTwoFuturesVenues(t *testing.T) {
	t0 := time.Unix(550, 0).UTC()
	snapshot := domain.OnlinePortfolioInfo{UpdatedAt: t0, Futures: domain.FuturesWallet{Positions: []domain.FuturesPosition{
		{VenueID: 91, Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "1"},
		{VenueID: 92, Symbol: "ETHUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "9"},
	}}}
	projector := NewPositionProjector()
	recovery := NewPositionProjectionRecovery(projector, projectionRecoverySnapshotReader{snapshot: snapshot}, projectionRecoveryFillReader{})
	if err := recovery.RecoverFundingProjection(context.Background(), ReconciliationCandidate{
		SessionID: "two-venues", Route: adapter.Route{VenueID: 91},
		PositionMode: int16(domain.PositionModeOneWay), MarginMode: int16(domain.MarginModeCross),
	}); err != nil {
		t.Fatal(err)
	}
	legs, err := projector.LegsAt(context.Background(), "two-venues", 91, "BTCUSDT", t0)
	if err != nil || len(legs) != 1 || legs[0].SignedQtyDecimal != "1" {
		t.Fatalf("venue 91 legs=%+v err=%v", legs, err)
	}
	if _, err := projector.LegsAt(context.Background(), "two-venues", 91, "ETHUSDT", t0); err == nil {
		t.Fatal("venue 91 recovery included venue 92 position")
	}
	if err := recovery.RecoverFundingProjection(context.Background(), ReconciliationCandidate{
		SessionID: "two-venues", Route: adapter.Route{VenueID: 92},
		PositionMode: int16(domain.PositionModeOneWay), MarginMode: int16(domain.MarginModeCross),
	}); err != nil {
		t.Fatal(err)
	}
	legs, err = projector.LegsAt(context.Background(), "two-venues", 92, "ETHUSDT", t0)
	if err != nil || len(legs) != 1 || legs[0].SignedQtyDecimal != "9" {
		t.Fatalf("venue 92 legs=%+v err=%v", legs, err)
	}
	if _, err := projector.LegsAt(context.Background(), "two-venues", 92, "BTCUSDT", t0); err == nil {
		t.Fatal("venue 92 recovery included venue 91 position")
	}
}

func TestPositionProjectionRecoveryFailsClosedOnMissingVenueAttribution(t *testing.T) {
	t0 := time.Unix(560, 0).UTC()
	recovery := NewPositionProjectionRecovery(NewPositionProjector(), projectionRecoverySnapshotReader{snapshot: domain.OnlinePortfolioInfo{
		UpdatedAt: t0,
		Futures: domain.FuturesWallet{Positions: []domain.FuturesPosition{{
			Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "1",
		}}},
	}}, projectionRecoveryFillReader{})
	if err := recovery.RecoverFundingProjection(context.Background(), ReconciliationCandidate{
		SessionID: "missing-venue", Route: adapter.Route{VenueID: 91},
		PositionMode: int16(domain.PositionModeOneWay), MarginMode: int16(domain.MarginModeCross),
	}); err == nil {
		t.Fatal("recovery accepted a position without Venue attribution")
	}
}

func TestPositionProjectionRecoveryFailsClosedOnAmbiguousVenuePosition(t *testing.T) {
	t0 := time.Unix(570, 0).UTC()
	recovery := NewPositionProjectionRecovery(NewPositionProjector(), projectionRecoverySnapshotReader{snapshot: domain.OnlinePortfolioInfo{
		UpdatedAt: t0,
		Futures: domain.FuturesWallet{Positions: []domain.FuturesPosition{
			{VenueID: 91, Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "1"},
			{VenueID: 91, Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "2"},
		}},
	}}, projectionRecoveryFillReader{})
	if err := recovery.RecoverFundingProjection(context.Background(), ReconciliationCandidate{
		SessionID: "ambiguous-venue", Route: adapter.Route{VenueID: 91},
		PositionMode: int16(domain.PositionModeOneWay), MarginMode: int16(domain.MarginModeCross),
	}); err == nil {
		t.Fatal("recovery accepted ambiguous positions for one Venue")
	}
}

func TestPositionProjectionReadDoesNotBlockFollowingExactFill(t *testing.T) {
	t0 := time.Unix(600, 0).UTC()
	projector := NewPositionProjector()
	if err := projector.Recover(context.Background(), ProjectionSeed{
		SessionID: "lock", VenueID: 92, SnapshotAt: t0, PositionMode: "one_way", MarginMode: "cross",
		Positions: []domain.FuturesPosition{{Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "1"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := projector.LegsAt(context.Background(), "lock", 92, "BTCUSDT", t0); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- projector.ApplyFill(context.Background(), "lock", 92,
			projectionFill("after-read", "BTCUSDT", "BUY", 0, "0.1", t0.Add(time.Second), "fill"))
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("projection read left the write lock blocked")
	}
}

func projectionFill(tradeID, symbol, side string, positionSide portfoliov1.FuturesPositionSide, qty string, at time.Time, eventType string) lifecycle.Event {
	return lifecycle.Event{
		SessionID: "unused", VenueID: 1, EventType: eventType, Side: side, PositionSide: positionSide,
		ExchangeTradeID: tradeID, OccurredAt: at,
		FillDelta: lifecycle.FillDelta{ExchangeTradeID: tradeID, Symbol: symbol, QtyDecimal: qty, TradeTime: at},
	}
}

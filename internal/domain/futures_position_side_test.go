package domain

import (
	"testing"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
)

func TestFuturesPositionSideStrictMappings(t *testing.T) {
	for _, tc := range []struct {
		side  portfoliov1.FuturesPositionSide
		label string
		db    int16
	}{
		{portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_BOTH, "BOTH", 0},
		{portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_LONG, "LONG", 1},
		{portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_SHORT, "SHORT", 2},
	} {
		label, err := FuturesPositionSideLabel(tc.side)
		if err != nil || label != tc.label {
			t.Errorf("FuturesPositionSideLabel(%d) = %q, %v; want %q, nil", tc.side, label, err, tc.label)
		}
		if got, err := FuturesPositionSideFromLabel(tc.label); err != nil || got != tc.side {
			t.Errorf("FuturesPositionSideFromLabel(%q) = %d, %v; want %d, nil", tc.label, got, err, tc.side)
		}
		if got, err := FuturesPositionSideToSmallInt(tc.side); err != nil || got != tc.db {
			t.Errorf("FuturesPositionSideToSmallInt(%d) = %d, %v; want %d, nil", tc.side, got, err, tc.db)
		}
		if got, err := FuturesPositionSideFromSmallInt(tc.db); err != nil || got != tc.side {
			t.Errorf("FuturesPositionSideFromSmallInt(%d) = %d, %v; want %d, nil", tc.db, got, err, tc.side)
		}
	}

	for _, side := range []portfoliov1.FuturesPositionSide{3, -1} {
		if _, err := FuturesPositionSideLabel(side); err == nil {
			t.Errorf("FuturesPositionSideLabel(%d) accepted unknown enum", side)
		}
		if _, err := FuturesPositionSideToSmallInt(side); err == nil {
			t.Errorf("FuturesPositionSideToSmallInt(%d) accepted unknown enum", side)
		}
	}
	for _, label := range []string{"", "both", " BOTH", "FUTURES_POSITION_SIDE_BOTH"} {
		if _, err := FuturesPositionSideFromLabel(label); err == nil {
			t.Errorf("FuturesPositionSideFromLabel(%q) accepted noncanonical label", label)
		}
	}
	for _, value := range []int16{-1, 3} {
		if _, err := FuturesPositionSideFromSmallInt(value); err == nil {
			t.Errorf("FuturesPositionSideFromSmallInt(%d) accepted unknown database value", value)
		}
	}
}

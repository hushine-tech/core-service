package domain

import (
	"fmt"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
)

// FuturesPositionSideLabel returns the protocol's short, transport-safe label.
// It deliberately does not use enum.String(), whose generated value includes
// the proto constant prefix rather than the public contract label.
func FuturesPositionSideLabel(side portfoliov1.FuturesPositionSide) (string, error) {
	switch side {
	case portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_BOTH:
		return "BOTH", nil
	case portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_LONG:
		return "LONG", nil
	case portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_SHORT:
		return "SHORT", nil
	default:
		return "", fmt.Errorf("unsupported futures position side: %d", side)
	}
}

func FuturesPositionSideFromLabel(label string) (portfoliov1.FuturesPositionSide, error) {
	switch label {
	case "BOTH":
		return portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_BOTH, nil
	case "LONG":
		return portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_LONG, nil
	case "SHORT":
		return portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_SHORT, nil
	default:
		return 0, fmt.Errorf("unsupported futures position side label: %q", label)
	}
}

func FuturesPositionSideToSmallInt(side portfoliov1.FuturesPositionSide) (int16, error) {
	switch side {
	case portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_BOTH:
		return 0, nil
	case portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_LONG:
		return 1, nil
	case portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_SHORT:
		return 2, nil
	default:
		return 0, fmt.Errorf("unsupported futures position side: %d", side)
	}
}

func FuturesPositionSideFromSmallInt(value int16) (portfoliov1.FuturesPositionSide, error) {
	switch value {
	case 0:
		return portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_BOTH, nil
	case 1:
		return portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_LONG, nil
	case 2:
		return portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_SHORT, nil
	default:
		return 0, fmt.Errorf("unsupported futures position side database value: %d", value)
	}
}

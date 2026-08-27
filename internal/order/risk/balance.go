package risk

import (
	"fmt"
	"math"
	"strings"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/domain"
)

func validateFuturesBalance(req ReviewRequest, snapshot Snapshot) Violation {
	qty, qtyOK := decimalFloat(req.QtyDecimal)
	if !qtyOK || qty <= 0 {
		return Violation{Code: "ORDER_DECIMAL_OUT_OF_RANGE", Message: "quantity must be a positive unsigned decimal"}
	}
	metadata, ok := futuresMetadata(snapshot, req.Symbol)
	if !ok || metadata.ConfiguredLeverage <= 0 {
		return Violation{Code: "RISK_METADATA_MISSING", Message: "futures risk metadata is missing"}
	}
	if violation := validateSymbolRules(req, metadata); violation.Code != "" {
		return violation
	}
	if req.ReduceOnly {
		return validateFuturesReduceOnly(req, snapshot)
	}
	notional := orderNotional(req)
	if notional <= 0 {
		return Violation{Code: "PRICE_REQUIRED_FOR_RISK", Message: "positive price or mark_price is required for futures risk check"}
	}
	requiredMargin := notional / metadata.ConfiguredLeverage
	if snapshot.AvailableBalance+riskEpsilon < requiredMargin {
		return Violation{
			Code:    "INSUFFICIENT_AVAILABLE_BALANCE",
			Message: fmt.Sprintf("available_balance %g is below required_margin %g", snapshot.AvailableBalance, requiredMargin),
		}
	}
	return Violation{}
}

func validateFuturesReduceOnly(req ReviewRequest, snapshot Snapshot) Violation {
	position, ok := futuresPosition(snapshot, req.Symbol, req.PositionSide)
	if !ok || math.Abs(position.Qty) <= riskEpsilon {
		return Violation{Code: "REDUCE_ONLY_POSITION_MISSING", Message: "reduce_only requires an existing position"}
	}
	qty, qtyOK := decimalFloat(req.QtyDecimal)
	if !qtyOK {
		return Violation{Code: "ORDER_DECIMAL_OUT_OF_RANGE", Message: "quantity must be a positive unsigned decimal"}
	}
	qty = math.Abs(qty)
	if strings.EqualFold(req.Side, "SELL") {
		if position.Qty <= 0 {
			return Violation{Code: "REDUCE_ONLY_POSITION_MISMATCH", Message: "reduce_only SELL requires a long position"}
		}
	} else if strings.EqualFold(req.Side, "BUY") {
		if position.Qty >= 0 {
			return Violation{Code: "REDUCE_ONLY_POSITION_MISMATCH", Message: "reduce_only BUY requires a short position"}
		}
	}
	if qty > math.Abs(position.Qty)+riskEpsilon {
		return Violation{
			Code:    "REDUCE_ONLY_QTY_EXCEEDS_POSITION",
			Message: fmt.Sprintf("reduce_only qty %g exceeds position qty %g", qty, math.Abs(position.Qty)),
		}
	}
	return Violation{}
}

func futuresMetadata(snapshot Snapshot, symbol string) (FuturesRiskMetadata, bool) {
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	for _, item := range snapshot.FuturesRiskMetadata {
		if strings.ToUpper(strings.TrimSpace(item.Symbol)) == symbol {
			return item, true
		}
	}
	return FuturesRiskMetadata{}, false
}

func futuresPosition(snapshot Snapshot, symbol string, positionSide portfoliov1.FuturesPositionSide) (Position, bool) {
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	wantSide, err := domain.FuturesPositionSideLabel(positionSide)
	if err != nil {
		return Position{}, false
	}
	for _, item := range snapshot.Positions {
		if strings.ToUpper(strings.TrimSpace(item.Symbol)) != symbol {
			continue
		}
		itemSide := strings.ToUpper(strings.TrimSpace(item.PositionSide))
		if itemSide == "" {
			itemSide = "BOTH"
		}
		if itemSide == wantSide {
			return item, true
		}
	}
	return Position{}, false
}

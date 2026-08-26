package binance

import (
	"context"
	"fmt"
	"math/big"
	"strings"
	"unicode"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

const binanceUSDMLinearCalculatorVersion = "binance-usdm-linear-v1"

type fundingSettlementCalculator struct{}

func (fundingSettlementCalculator) CalculateFundingSettlement(ctx context.Context, req adapter.FundingSettlementRequest) (adapter.FundingSettlementResult, error) {
	if err := ctx.Err(); err != nil {
		return adapter.FundingSettlementResult{}, err
	}
	if err := validateFundingRoute(req.Route); err != nil {
		return adapter.FundingSettlementResult{}, err
	}
	if !strings.EqualFold(strings.TrimSpace(req.SettlementAsset), "USDT") {
		return adapter.FundingSettlementResult{}, fmt.Errorf("binance USD-M funding settlement requires USDT settlement asset")
	}
	markPrice, err := parseSignedExactDecimal(req.MarkPriceDecimal, "mark price")
	if err != nil || markPrice.Sign() <= 0 {
		return adapter.FundingSettlementResult{}, fmt.Errorf("invalid mark price")
	}
	fundingRate, err := parseSignedExactDecimal(req.FundingRateDecimal, "funding rate")
	if err != nil {
		return adapter.FundingSettlementResult{}, err
	}

	positionMode := normalizeFundingToken(req.PositionMode)
	if positionMode != "ONE_WAY" && positionMode != "HEDGE" {
		return adapter.FundingSettlementResult{}, fmt.Errorf("unsupported position mode %q", req.PositionMode)
	}
	if len(req.PositionLegs) == 0 {
		return adapter.FundingSettlementResult{}, fmt.Errorf("funding settlement requires at least one position leg")
	}

	result := adapter.FundingSettlementResult{
		Legs:              make([]adapter.FundingSettlementLeg, 0, len(req.PositionLegs)),
		CalculatorVersion: binanceUSDMLinearCalculatorVersion,
	}
	calculatedTotal := new(big.Rat)
	calculated := make([]*big.Rat, 0, len(req.PositionLegs))
	seen := make(map[string]struct{}, len(req.PositionLegs))
	for _, input := range req.PositionLegs {
		symbol := strings.ToUpper(strings.TrimSpace(input.Symbol))
		if symbol == "" || !strings.HasSuffix(symbol, "USDT") {
			return adapter.FundingSettlementResult{}, fmt.Errorf("binance USD-M funding leg requires USDT-linear symbol")
		}
		positionSide := normalizeFundingToken(input.PositionSide)
		if positionMode == "ONE_WAY" && positionSide != "BOTH" {
			return adapter.FundingSettlementResult{}, fmt.Errorf("ONE_WAY funding leg requires BOTH position side")
		}
		if positionMode == "HEDGE" && positionSide != "LONG" && positionSide != "SHORT" {
			return adapter.FundingSettlementResult{}, fmt.Errorf("HEDGE funding leg requires LONG or SHORT position side")
		}
		key := symbol + "\x00" + positionSide
		if _, ok := seen[key]; ok {
			return adapter.FundingSettlementResult{}, fmt.Errorf("duplicate funding position side %s for %s", positionSide, symbol)
		}
		seen[key] = struct{}{}
		marginMode := strings.TrimSpace(input.MarginMode)
		switch strings.ToLower(marginMode) {
		case "cross", "isolated":
		default:
			return adapter.FundingSettlementResult{}, fmt.Errorf("unsupported funding margin mode %q", input.MarginMode)
		}
		quantity, err := parseSignedExactDecimal(input.SignedQtyDecimal, "signed quantity")
		if err != nil {
			return adapter.FundingSettlementResult{}, err
		}
		if positionMode == "HEDGE" && ((positionSide == "LONG" && quantity.Sign() < 0) || (positionSide == "SHORT" && quantity.Sign() > 0)) {
			return adapter.FundingSettlementResult{}, fmt.Errorf("signed quantity does not match %s position side", positionSide)
		}
		amount := new(big.Rat).Mul(quantity, markPrice)
		amount.Mul(amount, fundingRate)
		amount.Neg(amount)
		amountText, err := terminatingDecimalText(amount, "calculated funding amount")
		if err != nil {
			return adapter.FundingSettlementResult{}, err
		}
		quantityText, err := terminatingDecimalText(quantity, "signed quantity")
		if err != nil {
			return adapter.FundingSettlementResult{}, err
		}
		calculated = append(calculated, amount)
		calculatedTotal.Add(calculatedTotal, amount)
		result.Legs = append(result.Legs, adapter.FundingSettlementLeg{
			Symbol:                  symbol,
			PositionSide:            positionSide,
			MarginMode:              marginMode,
			SignedQtyDecimal:        quantityText,
			CalculatedAmountDecimal: amountText,
			AppliedAmountDecimal:    amountText,
		})
	}

	result.CalculatedAmountDecimal, err = terminatingDecimalText(calculatedTotal, "calculated funding total")
	if err != nil {
		return adapter.FundingSettlementResult{}, err
	}
	appliedTotal := new(big.Rat).Set(calculatedTotal)
	delta := new(big.Rat)
	if req.ActualAmountDecimal != nil {
		actual, parseErr := parseSignedExactDecimal(*req.ActualAmountDecimal, "actual funding amount")
		if parseErr != nil {
			return adapter.FundingSettlementResult{}, parseErr
		}
		delta.Sub(actual, calculatedTotal)
		winner := fundingResidualWinner(result.Legs, calculated)
		applied := new(big.Rat).Add(calculated[winner], delta)
		result.Legs[winner].AppliedAmountDecimal, err = terminatingDecimalText(applied, "applied funding leg amount")
		if err != nil {
			return adapter.FundingSettlementResult{}, err
		}
		appliedTotal.Set(actual)
	}
	result.AppliedAmountDecimal, err = terminatingDecimalText(appliedTotal, "applied funding total")
	if err != nil {
		return adapter.FundingSettlementResult{}, err
	}
	result.ReconciliationDeltaDecimal, err = terminatingDecimalText(delta, "funding reconciliation delta")
	if err != nil {
		return adapter.FundingSettlementResult{}, err
	}
	return result, nil
}

func validateFundingRoute(route adapter.Route) error {
	if route.Exchange != domain.ExchangeBinance || route.Market != domain.MarketPerpetualFutures {
		return adapter.RouteUnsupported(route)
	}
	switch route.Environment {
	case domain.EnvironmentBacktest, domain.EnvironmentDemo, domain.EnvironmentLive:
		return nil
	default:
		return adapter.RouteUnsupported(route)
	}
}

func fundingResidualWinner(legs []adapter.FundingSettlementLeg, amounts []*big.Rat) int {
	winner := 0
	winnerAbs := new(big.Rat).Abs(amounts[0])
	for i := 1; i < len(amounts); i++ {
		candidateAbs := new(big.Rat).Abs(amounts[i])
		comparison := candidateAbs.Cmp(winnerAbs)
		if comparison > 0 || comparison == 0 && fundingLegKey(legs[i]) < fundingLegKey(legs[winner]) {
			winner = i
			winnerAbs = candidateAbs
		}
	}
	return winner
}

func fundingLegKey(leg adapter.FundingSettlementLeg) string {
	return leg.Symbol + "\x00" + leg.PositionSide
}

func normalizeFundingToken(value string) string {
	value = strings.ToUpper(strings.TrimSpace(value))
	value = strings.ReplaceAll(value, "-", "_")
	value = strings.ReplaceAll(value, " ", "_")
	return value
}

func parseSignedExactDecimal(raw, field string) (*big.Rat, error) {
	text := strings.TrimSpace(raw)
	if text == "" {
		return nil, fmt.Errorf("invalid %s: empty decimal", field)
	}
	digits := 0
	dots := 0
	for index, r := range text {
		switch {
		case r == '-' && index == 0:
		case r == '.':
			dots++
		case unicode.IsDigit(r) && r <= unicode.MaxASCII:
			digits++
		default:
			return nil, fmt.Errorf("invalid %s: %q is not a decimal", field, raw)
		}
	}
	if digits == 0 || dots > 1 {
		return nil, fmt.Errorf("invalid %s: %q is not a decimal", field, raw)
	}
	value, ok := new(big.Rat).SetString(text)
	if !ok {
		return nil, fmt.Errorf("invalid %s: %q is not a decimal", field, raw)
	}
	return value, nil
}

func terminatingDecimalText(value *big.Rat, field string) (string, error) {
	if value == nil {
		return "", fmt.Errorf("invalid %s", field)
	}
	numerator := new(big.Int).Set(value.Num())
	denominator := new(big.Int).Set(value.Denom())
	two := big.NewInt(2)
	five := big.NewInt(5)
	one := big.NewInt(1)
	twos := 0
	fives := 0
	for new(big.Int).Mod(denominator, two).Sign() == 0 {
		denominator.Quo(denominator, two)
		twos++
	}
	for new(big.Int).Mod(denominator, five).Sign() == 0 {
		denominator.Quo(denominator, five)
		fives++
	}
	if denominator.Cmp(one) != 0 {
		return "", fmt.Errorf("invalid %s: non-terminating decimal", field)
	}
	scale := twos
	if fives > scale {
		scale = fives
	}
	if twos < scale {
		numerator.Mul(numerator, new(big.Int).Exp(two, big.NewInt(int64(scale-twos)), nil))
	}
	if fives < scale {
		numerator.Mul(numerator, new(big.Int).Exp(five, big.NewInt(int64(scale-fives)), nil))
	}
	return formatSignedScaledInteger(numerator, scale), nil
}

func formatSignedScaledInteger(value *big.Int, scale int) string {
	if value.Sign() == 0 {
		return "0"
	}
	negative := value.Sign() < 0
	digits := new(big.Int).Abs(value).String()
	if scale > 0 {
		if len(digits) <= scale {
			digits = strings.Repeat("0", scale-len(digits)+1) + digits
		}
		point := len(digits) - scale
		digits = strings.TrimRight(digits[:point]+"."+digits[point:], "0")
		digits = strings.TrimRight(digits, ".")
	}
	if negative {
		return "-" + digits
	}
	return digits
}

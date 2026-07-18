package spotclose

import (
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"

	"github.com/hushine-tech/core-service/gen/orderv1"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

// Backtest has no exchange account to reread after a close. Its authoritative
// final view is rebuilt from the freshly persisted Venue wallet plus the
// durable, audited order fills. These helpers fail closed on any route,
// identity, precision, or balance mismatch.
func validateBacktestCloseOrder(req Request, candidate closeCandidate, plan TargetPlan, order *orderv1.ExchangeOrderEntry) error {
	if order.GetPortfolioId() != 0 && order.GetPortfolioId() != req.PortfolioID ||
		order.GetVenueId() != 0 && order.GetVenueId() != candidate.resolved.Target.VenueID ||
		order.GetEnvironment() != 0 && domain.Environment(order.GetEnvironment()) != domain.EnvironmentBacktest ||
		order.GetExchange() != 0 && domain.Exchange(order.GetExchange()) != candidate.resolved.Target.Exchange ||
		order.GetMarket() != 0 && domain.Market(order.GetMarket()) != candidate.resolved.Target.Market ||
		order.GetSessionId() != "" && order.GetSessionId() != req.SessionID ||
		normalizeSymbol(order.GetSymbol()) != candidate.resolved.Target.Symbol ||
		!strings.EqualFold(strings.TrimSpace(order.GetSide()), "SELL") {
		return fmt.Errorf("%s durable close order route does not match the fenced target", candidate.resolved.Target.Symbol)
	}
	if plan.OrderID != "" && order.GetOrderId() != plan.OrderID {
		return fmt.Errorf("%s durable close order identity changed", candidate.resolved.Target.Symbol)
	}
	return nil
}

func exactBacktestCloseFill(
	req Request,
	candidate closeCandidate,
	order *orderv1.ExchangeOrderEntry,
	fill *orderv1.OrderFillEntry,
) (*big.Rat, *big.Rat, *big.Rat, string, string, error) {
	if fill == nil {
		return nil, nil, nil, "", "", errors.New("durable Backtest Spot fill is nil")
	}
	tradeID := strings.TrimSpace(fill.GetExchangeTradeId())
	if tradeID == "" {
		return nil, nil, nil, "", "", fmt.Errorf("%s durable fill has no exchange trade identity", candidate.resolved.Target.Symbol)
	}
	if fill.GetOrderId() != "" && fill.GetOrderId() != order.GetOrderId() ||
		fill.GetExchangeOrderId() != "" && fill.GetExchangeOrderId() != order.GetExchangeOrderId() ||
		fill.GetPortfolioId() != 0 && fill.GetPortfolioId() != req.PortfolioID ||
		fill.GetVenueId() != 0 && fill.GetVenueId() != candidate.resolved.Target.VenueID ||
		fill.GetEnvironment() != 0 && domain.Environment(fill.GetEnvironment()) != domain.EnvironmentBacktest ||
		fill.GetExchange() != 0 && domain.Exchange(fill.GetExchange()) != candidate.resolved.Target.Exchange ||
		fill.GetMarket() != 0 && domain.Market(fill.GetMarket()) != candidate.resolved.Target.Market ||
		fill.GetSessionId() != "" && fill.GetSessionId() != req.SessionID ||
		normalizeSymbol(fill.GetSymbol()) != candidate.resolved.Target.Symbol ||
		!strings.EqualFold(strings.TrimSpace(fill.GetSide()), "SELL") {
		return nil, nil, nil, "", "", fmt.Errorf("%s durable fill route does not match the fenced target", candidate.resolved.Target.Symbol)
	}
	qtyRaw := strings.TrimSpace(fill.GetQtyDecimal())
	if qtyRaw == "" {
		qtyRaw = strconv.FormatFloat(fill.GetQty(), 'f', -1, 64)
	}
	qty, err := parseUnsignedDecimal(qtyRaw)
	if err != nil || qty.Sign() <= 0 {
		return nil, nil, nil, "", "", fmt.Errorf("%s durable fill has invalid quantity", candidate.resolved.Target.Symbol)
	}
	quoteRaw := strings.TrimSpace(fill.GetQuoteQtyDecimal())
	var quote *big.Rat
	if quoteRaw != "" {
		quote, err = parseUnsignedDecimal(quoteRaw)
	} else {
		priceRaw := strings.TrimSpace(fill.GetFillPriceDecimal())
		if priceRaw == "" {
			priceRaw = strconv.FormatFloat(fill.GetFillPrice(), 'f', -1, 64)
		}
		price, priceErr := parseUnsignedDecimal(priceRaw)
		if priceErr != nil || price.Sign() <= 0 {
			return nil, nil, nil, "", "", fmt.Errorf("%s durable fill has no exact quote or price", candidate.resolved.Target.Symbol)
		}
		quote = new(big.Rat).Mul(qty, price)
	}
	if err != nil || quote.Sign() <= 0 {
		return nil, nil, nil, "", "", fmt.Errorf("%s durable fill has invalid quote quantity", candidate.resolved.Target.Symbol)
	}
	feeRaw := strings.TrimSpace(fill.GetFeeDecimal())
	if feeRaw == "" {
		feeRaw = strconv.FormatFloat(fill.GetFee(), 'f', -1, 64)
	}
	fee, feeErr := parseUnsignedDecimal(feeRaw)
	if feeErr != nil {
		return nil, nil, nil, "", "", fmt.Errorf("%s durable fill has invalid fee", candidate.resolved.Target.Symbol)
	}
	feeAsset := normalizeAsset(fill.GetFeeAsset())
	if feeAsset == "" {
		feeAsset = normalizeAsset(candidate.rule.QuoteAsset)
	}
	return qty, quote, fee, feeAsset, tradeID, nil
}

func adjustSnapshotAvailable(snapshot *adapter.PortfolioSnapshot, asset string, delta *big.Rat) error {
	asset = normalizeAsset(asset)
	index := -1
	for current := range snapshot.Balances {
		if normalizeAsset(snapshot.Balances[current].Asset) == asset {
			index = current
			break
		}
	}
	if index < 0 {
		if delta.Sign() < 0 {
			return fmt.Errorf("durable Backtest fill debits missing %s balance", asset)
		}
		snapshot.Balances = append(snapshot.Balances, adapter.BalanceEntry{Asset: asset, AvailableDecimal: "0", LockedDecimal: "0"})
		index = len(snapshot.Balances) - 1
	}
	balance := &snapshot.Balances[index]
	freeRaw := strings.TrimSpace(balance.AvailableDecimal)
	if freeRaw == "" {
		freeRaw = strconv.FormatFloat(balance.AvailableBalance, 'f', -1, 64)
	}
	free, err := parseUnsignedDecimal(freeRaw)
	if err != nil {
		return fmt.Errorf("invalid persisted %s available balance", asset)
	}
	next := new(big.Rat).Add(free, delta)
	if next.Sign() < 0 {
		return fmt.Errorf("durable Backtest fill overdraws %s balance", asset)
	}
	lockedRaw := strings.TrimSpace(balance.LockedDecimal)
	if lockedRaw == "" {
		lockedRaw = strconv.FormatFloat(balance.Locked, 'f', -1, 64)
	}
	locked, err := parseUnsignedDecimal(lockedRaw)
	if err != nil {
		return fmt.Errorf("invalid persisted %s locked balance", asset)
	}
	availableText, err := finiteDecimalText(next)
	if err != nil {
		return fmt.Errorf("format final %s available balance: %w", asset, err)
	}
	wallet := new(big.Rat).Add(next, locked)
	walletText, err := finiteDecimalText(wallet)
	if err != nil {
		return fmt.Errorf("format final %s wallet balance: %w", asset, err)
	}
	availableDisplay, _ := next.Float64()
	walletDisplay, _ := wallet.Float64()
	balance.Asset = asset
	balance.AvailableDecimal = availableText
	balance.WalletDecimal = walletText
	balance.AvailableBalance = availableDisplay
	balance.WalletBalance = walletDisplay
	if asset == "USDT" {
		balance.ValueUSDT = walletDisplay
	}
	return nil
}

func finiteDecimalText(value *big.Rat) (string, error) {
	if value == nil {
		return "", errors.New("decimal is nil")
	}
	if value.Sign() == 0 {
		return "0", nil
	}
	denominator := new(big.Int).Set(value.Denom())
	two := big.NewInt(2)
	five := big.NewInt(5)
	remainder := new(big.Int)
	twos, fives := 0, 0
	for {
		quotient, _ := new(big.Int).QuoRem(denominator, two, remainder)
		if remainder.Sign() != 0 {
			break
		}
		denominator = quotient
		twos++
	}
	for {
		quotient, _ := new(big.Int).QuoRem(denominator, five, remainder)
		if remainder.Sign() != 0 {
			break
		}
		denominator = quotient
		fives++
	}
	if denominator.Cmp(big.NewInt(1)) != 0 {
		return "", errors.New("decimal has a non-terminating representation")
	}
	scale := twos
	if fives > scale {
		scale = fives
	}
	text := value.FloatString(scale)
	if strings.Contains(text, ".") {
		text = strings.TrimRight(strings.TrimRight(text, "0"), ".")
	}
	if text == "-0" || text == "" {
		return "0", nil
	}
	return text, nil
}

func leaseKeyForTargetPlan(plan TargetPlan) LeaseKey {
	return LeaseKey{
		VenueID: plan.Target.VenueID, Exchange: plan.Target.Exchange,
		Market: plan.Target.Market, BaseAsset: normalizeAsset(plan.BaseAsset),
	}
}

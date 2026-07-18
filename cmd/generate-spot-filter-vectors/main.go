package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	filtercontract "github.com/hushine-tech/core-service/internal/order/risk/contract"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("generate-spot-filter-vectors", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	outPath := flags.String("out", "", "write the canonical contract to an absolute path")
	checkPath := flags.String("check", "", "check an absolute path against the canonical contract")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || (*outPath == "") == (*checkPath == "") {
		return errors.New("exactly one of -out or -check is required")
	}
	path := *outPath
	if path == "" {
		path = *checkPath
	}
	if !filepath.IsAbs(path) {
		return fmt.Errorf("contract path must be absolute: %s", path)
	}

	canonical, err := canonicalContractJSON()
	if err != nil {
		return err
	}
	if *outPath != "" {
		if err := os.WriteFile(path, canonical, 0o644); err != nil {
			return fmt.Errorf("write contract: %w", err)
		}
		return nil
	}

	current, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read contract: %w", err)
	}
	if !bytes.Equal(current, canonical) {
		return fmt.Errorf("Spot filter contract is stale: regenerate %s", path)
	}
	return nil
}

func canonicalContractJSON() ([]byte, error) {
	payload, err := json.MarshalIndent(canonicalContract(), "", "  ")
	if err != nil {
		return nil, fmt.Errorf("encode contract: %w", err)
	}
	return append(payload, '\n'), nil
}

func canonicalContract() filtercontract.Document {
	base := baseContractCase()
	cases := []filtercontract.Case{base}

	market := cloneCase(base)
	market.Name = "market_accept"
	market.Request.OrderType = "MARKET"
	market.Request.PriceDecimal = nil
	cases = append(cases, market)

	priceTick := cloneCase(base)
	priceTick.Name = "limit_price_tick_reject"
	priceTick.Request.PriceDecimal = stringPointer("50000.005")
	priceTick.ExpectedCode = "SPOT_PRICE_FILTER"
	cases = append(cases, priceTick)

	quantityStep := cloneCase(base)
	quantityStep.Name = "limit_quantity_step_reject"
	quantityStep.Request.QtyDecimal = "0.000205"
	quantityStep.ExpectedCode = "SPOT_LOT_SIZE"
	cases = append(cases, quantityStep)

	marketLot := cloneCase(market)
	marketLot.Name = "market_lot_size_precedence_reject"
	marketLot.Facts.Metadata.Filters = append(marketLot.Facts.Metadata.Filters, filtercontract.Filter{
		FilterType: "MARKET_LOT_SIZE", MinQty: "0.001", MaxQty: "100", StepSize: "0.001",
	})
	marketLot.ExpectedCode = "SPOT_MARKET_LOT_SIZE"
	cases = append(cases, marketLot)

	marketLotFallback := cloneCase(market)
	marketLotFallback.Name = "market_lot_size_zero_bounds_fallback_accept"
	marketLotFallback.Facts.Metadata.Filters = append(marketLotFallback.Facts.Metadata.Filters, filtercontract.Filter{
		FilterType: "MARKET_LOT_SIZE", MinQty: "0", MaxQty: "0", StepSize: "0",
	})
	cases = append(cases, marketLotFallback)

	minNotional := cloneCase(market)
	minNotional.Name = "market_min_notional_reject"
	minNotional.Request.QtyDecimal = "0.00001"
	minNotional.ExpectedCode = "SPOT_MIN_NOTIONAL"
	cases = append(cases, minNotional)

	minNotionalDisabled := cloneCase(minNotional)
	minNotionalDisabled.Name = "market_min_notional_flag_disabled_accept"
	minNotionalDisabled.ExpectedCode = ""
	minNotionalDisabled.Facts.Metadata.Filters[2].ApplyToMarket = false
	cases = append(cases, minNotionalDisabled)

	maxNotional := cloneCase(base)
	maxNotional.Name = "limit_max_notional_reject"
	maxNotional.Facts.Metadata.Filters = append(maxNotional.Facts.Metadata.Filters, filtercontract.Filter{
		FilterType: "NOTIONAL", MinNotional: "0", MaxNotional: "9.99",
	})
	maxNotional.ExpectedCode = "SPOT_NOTIONAL"
	cases = append(cases, maxNotional)

	percentPrice := cloneCase(base)
	percentPrice.Name = "percent_price_reject"
	percentPrice.Request.PriceDecimal = stringPointer("60000")
	percentPrice.Facts.Metadata.Filters = append(percentPrice.Facts.Metadata.Filters, filtercontract.Filter{
		FilterType: "PERCENT_PRICE", MultiplierDown: "0.99", MultiplierUp: "1.01",
	})
	percentPrice.ExpectedCode = "SPOT_PERCENT_PRICE"
	cases = append(cases, percentPrice)

	percentBySide := cloneCase(percentPrice)
	percentBySide.Name = "percent_price_by_side_buy_reject"
	percentBySide.Facts.Metadata.Filters[len(percentBySide.Facts.Metadata.Filters)-1] = filtercontract.Filter{
		FilterType:        "PERCENT_PRICE_BY_SIDE",
		BidMultiplierDown: "0.99", BidMultiplierUp: "1.01",
		AskMultiplierDown: "0.50", AskMultiplierUp: "2.00",
	}
	percentBySide.ExpectedCode = "SPOT_PERCENT_PRICE_BY_SIDE"
	cases = append(cases, percentBySide)

	maxPosition := cloneCase(base)
	maxPosition.Name = "max_position_includes_locked_and_open_buys"
	maxPosition.Request.QtyDecimal = "0.2"
	maxPosition.Balances = []filtercontract.Balance{
		{Asset: "BTC", AvailableDecimal: "0.4", LockedDecimal: "0.1"},
		{Asset: "USDT", AvailableDecimal: "100000", LockedDecimal: "0"},
	}
	maxPosition.Facts.OpenOrders = []filtercontract.OpenOrder{{
		Symbol: "BTCUSDT", Side: "BUY", OrigQtyDecimal: "0.4", ExecutedQtyDecimal: "0.1",
	}}
	maxPosition.Facts.Metadata.Filters = append(maxPosition.Facts.Metadata.Filters, filtercontract.Filter{
		FilterType: "MAX_POSITION", MaxPosition: "0.99",
	})
	maxPosition.ExpectedCode = "SPOT_MAX_POSITION"
	cases = append(cases, maxPosition)

	baseMaxAsset := cloneCase(base)
	baseMaxAsset.Name = "base_max_asset_reject"
	baseMaxAsset.Request.QtyDecimal = "0.3"
	baseMaxAsset.Facts.AssetFilters = []filtercontract.AssetFilter{{FilterType: "MAX_ASSET", Asset: "BTC", Limit: "0.2"}}
	baseMaxAsset.ExpectedCode = "SPOT_MAX_ASSET"
	cases = append(cases, baseMaxAsset)

	quoteMaxAsset := cloneCase(base)
	quoteMaxAsset.Name = "quote_max_asset_reject"
	quoteMaxAsset.Facts.AssetFilters = []filtercontract.AssetFilter{{FilterType: "MAX_ASSET", Asset: "USDT", Limit: "9.99"}}
	quoteMaxAsset.ExpectedCode = "SPOT_MAX_ASSET"
	cases = append(cases, quoteMaxAsset)

	symbolCount := cloneCase(base)
	symbolCount.Name = "symbol_order_count_reject"
	symbolCount.Facts.OpenOrders = []filtercontract.OpenOrder{{Symbol: "BTCUSDT", Side: "SELL", OrigQtyDecimal: "1", ExecutedQtyDecimal: "0"}}
	symbolCount.Facts.SymbolFilters = []filtercontract.Filter{{FilterType: "MAX_NUM_ORDERS", MaxNumOrders: 1}}
	symbolCount.ExpectedCode = "SPOT_MAX_NUM_ORDERS"
	cases = append(cases, symbolCount)

	exchangeCount := cloneCase(base)
	exchangeCount.Name = "exchange_order_count_reject"
	exchangeCount.Facts.OpenOrders = []filtercontract.OpenOrder{{Symbol: "ETHUSDT", Side: "SELL", OrigQtyDecimal: "1", ExecutedQtyDecimal: "0"}}
	exchangeCount.Facts.ExchangeFilters = []filtercontract.Filter{{FilterType: "EXCHANGE_MAX_NUM_ORDERS", MaxNumOrders: 1}}
	exchangeCount.ExpectedCode = "SPOT_MAX_NUM_ORDERS"
	cases = append(cases, exchangeCount)

	unknownFilter := cloneCase(base)
	unknownFilter.Name = "unknown_applicable_filter_reject"
	unknownFilter.Facts.Metadata.Filters = append(unknownFilter.Facts.Metadata.Filters, filtercontract.Filter{FilterType: "FUTURE_MAGIC_FILTER", RawJSON: `{}`})
	unknownFilter.ExpectedCode = "SPOT_FILTER_UNSUPPORTED:FUTURE_MAGIC_FILTER"
	cases = append(cases, unknownFilter)

	zeroBounds := cloneCase(base)
	zeroBounds.Name = "zero_price_bounds_and_tick_disabled_accept"
	zeroBounds.Request.PriceDecimal = stringPointer("50000.005")
	zeroBounds.Facts.Metadata.Filters[0].MinPrice = "0"
	zeroBounds.Facts.Metadata.Filters[0].MaxPrice = "0"
	zeroBounds.Facts.Metadata.Filters[0].TickSize = "0"
	cases = append(cases, zeroBounds)

	insufficientQuote := cloneCase(base)
	insufficientQuote.Name = "insufficient_quote_balance_reject"
	insufficientQuote.Balances = []filtercontract.Balance{{Asset: "USDT", AvailableDecimal: "9.99", LockedDecimal: "0"}}
	insufficientQuote.ExpectedCode = "INSUFFICIENT_QUOTE_BALANCE"
	cases = append(cases, insufficientQuote)

	insufficientBase := cloneCase(base)
	insufficientBase.Name = "metadata_base_asset_required_reject"
	insufficientBase.Request.Side = "SELL"
	insufficientBase.Balances = []filtercontract.Balance{{Asset: "BTCUSDT", AvailableDecimal: "999", LockedDecimal: "0"}}
	insufficientBase.ExpectedCode = "INSUFFICIENT_UNLOCKED_QTY"
	cases = append(cases, insufficientBase)

	precisionMax := precisionBoundaryCase()
	cases = append(cases, precisionMax)

	integerOverflow := cloneCase(precisionMax)
	integerOverflow.Name = "numeric_38_18_integer_overflow_reject"
	integerOverflow.Request.QtyDecimal = "100000000000000000000.000000000000000000"
	integerOverflow.ExpectedCode = "ORDER_DECIMAL_OUT_OF_RANGE"
	cases = append(cases, integerOverflow)

	scaleOverflow := cloneCase(base)
	scaleOverflow.Name = "numeric_38_18_scale_overflow_reject"
	scaleOverflow.Request.QtyDecimal = "0.0000000000000000001"
	scaleOverflow.ExpectedCode = "ORDER_DECIMAL_OUT_OF_RANGE"
	cases = append(cases, scaleOverflow)

	assetPrecision := cloneCase(base)
	assetPrecision.Name = "base_asset_precision_reject"
	assetPrecision.Request.QtyDecimal = "0.000000001"
	assetPrecision.ExpectedCode = "SPOT_ASSET_PRECISION"
	cases = append(cases, assetPrecision)

	return filtercontract.Document{SchemaVersion: filtercontract.SchemaVersion, Cases: cases}
}

func baseContractCase() filtercontract.Case {
	return filtercontract.Case{
		Name: "limit_accept",
		Request: filtercontract.Request{
			Symbol: "BTCUSDT", Side: "BUY", OrderType: "LIMIT", QtyDecimal: "0.00020000", PriceDecimal: stringPointer("50000.00"),
		},
		Balances: []filtercontract.Balance{
			{Asset: "BTC", AvailableDecimal: "1", LockedDecimal: "0"},
			{Asset: "USDT", AvailableDecimal: "100000", LockedDecimal: "0"},
		},
		Facts: filtercontract.Facts{
			Metadata: filtercontract.Metadata{
				Symbol: "BTCUSDT", Status: "TRADING", BaseAsset: "BTC", QuoteAsset: "USDT",
				BaseAssetPrecision: 8, QuoteAssetPrecision: 8, SpotTradingAllowed: true,
				PermissionSets: [][]string{{"SPOT"}}, OrderTypes: []string{"LIMIT", "MARKET"},
				Filters: []filtercontract.Filter{
					{FilterType: "PRICE_FILTER", MinPrice: "0.01", MaxPrice: "1000000", TickSize: "0.01"},
					{FilterType: "LOT_SIZE", MinQty: "0.00001", MaxQty: "9000", StepSize: "0.00001"},
					{FilterType: "MIN_NOTIONAL", MinNotional: "5", ApplyToMarket: true, AvgPriceMins: 5},
				},
			},
			ReferencePriceDecimal: "50000",
		},
	}
}

func precisionBoundaryCase() filtercontract.Case {
	qty := "99999999999999999999.999999999999999999"
	return filtercontract.Case{
		Name: "numeric_38_18_max_accept",
		Request: filtercontract.Request{
			Symbol: "BTCUSDT", Side: "BUY", OrderType: "LIMIT", QtyDecimal: qty, PriceDecimal: stringPointer("1.000000000000000000"),
		},
		Balances: []filtercontract.Balance{{Asset: "USDT", AvailableDecimal: qty, LockedDecimal: "0"}},
		Facts: filtercontract.Facts{
			Metadata: filtercontract.Metadata{
				Symbol: "BTCUSDT", Status: "TRADING", BaseAsset: "BTC", QuoteAsset: "USDT",
				BaseAssetPrecision: 18, QuoteAssetPrecision: 18, SpotTradingAllowed: true,
				PermissionSets: [][]string{{"SPOT"}}, OrderTypes: []string{"LIMIT", "MARKET"},
				Filters: []filtercontract.Filter{
					{FilterType: "PRICE_FILTER", MinPrice: "0", MaxPrice: "0", TickSize: "0.000000000000000001"},
					{FilterType: "LOT_SIZE", MinQty: "0", MaxQty: "0", StepSize: "0.000000000000000001"},
					{FilterType: "MIN_NOTIONAL", MinNotional: "0", ApplyToMarket: true},
				},
			},
			ReferencePriceDecimal: "1",
		},
	}
}

func cloneCase(value filtercontract.Case) filtercontract.Case {
	payload, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	var clone filtercontract.Case
	if err := json.Unmarshal(payload, &clone); err != nil {
		panic(err)
	}
	return clone
}

func stringPointer(value string) *string {
	return &value
}

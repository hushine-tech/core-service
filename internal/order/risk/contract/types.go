package contract

const SchemaVersion = "spot_filter_contract_v1"

type Document struct {
	SchemaVersion string `json:"schema_version"`
	Cases         []Case `json:"cases"`
}

type Case struct {
	Name         string    `json:"name"`
	Request      Request   `json:"request"`
	Balances     []Balance `json:"balances"`
	Facts        Facts     `json:"facts"`
	ExpectedCode string    `json:"expected_code"`
}

type Request struct {
	Symbol       string  `json:"symbol"`
	Side         string  `json:"side"`
	OrderType    string  `json:"order_type"`
	QtyDecimal   string  `json:"qty_decimal"`
	PriceDecimal *string `json:"price_decimal,omitempty"`
	ReduceOnly   bool    `json:"reduce_only,omitempty"`
}

type Balance struct {
	Asset            string `json:"asset"`
	AvailableDecimal string `json:"available_decimal"`
	LockedDecimal    string `json:"locked_decimal"`
}

type Facts struct {
	Metadata              Metadata      `json:"metadata"`
	ExchangeFilters       []Filter      `json:"exchange_filters,omitempty"`
	SymbolFilters         []Filter      `json:"symbol_filters,omitempty"`
	AssetFilters          []AssetFilter `json:"asset_filters,omitempty"`
	ReferencePriceDecimal string        `json:"reference_price_decimal"`
	OpenOrders            []OpenOrder   `json:"open_orders,omitempty"`
}

type Metadata struct {
	Symbol              string     `json:"symbol"`
	Status              string     `json:"status"`
	BaseAsset           string     `json:"base_asset"`
	QuoteAsset          string     `json:"quote_asset"`
	BaseAssetPrecision  int32      `json:"base_asset_precision"`
	QuoteAssetPrecision int32      `json:"quote_asset_precision"`
	SpotTradingAllowed  bool       `json:"spot_trading_allowed"`
	PermissionSets      [][]string `json:"permission_sets"`
	OrderTypes          []string   `json:"order_types"`
	Filters             []Filter   `json:"filters"`
}

type Filter struct {
	FilterType          string `json:"filter_type"`
	MinPrice            string `json:"min_price,omitempty"`
	MaxPrice            string `json:"max_price,omitempty"`
	TickSize            string `json:"tick_size,omitempty"`
	MinQty              string `json:"min_qty,omitempty"`
	MaxQty              string `json:"max_qty,omitempty"`
	StepSize            string `json:"step_size,omitempty"`
	MinNotional         string `json:"min_notional,omitempty"`
	MaxNotional         string `json:"max_notional,omitempty"`
	MultiplierUp        string `json:"multiplier_up,omitempty"`
	MultiplierDown      string `json:"multiplier_down,omitempty"`
	BidMultiplierUp     string `json:"bid_multiplier_up,omitempty"`
	BidMultiplierDown   string `json:"bid_multiplier_down,omitempty"`
	AskMultiplierUp     string `json:"ask_multiplier_up,omitempty"`
	AskMultiplierDown   string `json:"ask_multiplier_down,omitempty"`
	ApplyToMarket       bool   `json:"apply_to_market,omitempty"`
	ApplyMinToMarket    bool   `json:"apply_min_to_market,omitempty"`
	ApplyMaxToMarket    bool   `json:"apply_max_to_market,omitempty"`
	AvgPriceMins        int32  `json:"avg_price_mins,omitempty"`
	Limit               int64  `json:"limit,omitempty"`
	MaxPosition         string `json:"max_position,omitempty"`
	MaxNumOrders        int64  `json:"max_num_orders,omitempty"`
	MaxNumAlgoOrders    int64  `json:"max_num_algo_orders,omitempty"`
	MaxNumIcebergOrders int64  `json:"max_num_iceberg_orders,omitempty"`
	MaxNumOrderAmends   int64  `json:"max_num_order_amends,omitempty"`
	MaxNumOrderLists    int64  `json:"max_num_order_lists,omitempty"`
	RawJSON             string `json:"raw_json,omitempty"`
}

type AssetFilter struct {
	FilterType string `json:"filter_type"`
	Asset      string `json:"asset"`
	Limit      string `json:"limit"`
}

type OpenOrder struct {
	Symbol             string `json:"symbol"`
	Side               string `json:"side"`
	OrigQtyDecimal     string `json:"orig_qty_decimal"`
	ExecutedQtyDecimal string `json:"executed_qty_decimal"`
}

package executor

import (
	"context"
	"fmt"

	"github.com/hushine-tech/core-service/internal/domain"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

type RecoveryMetaGetter interface {
	Get(ctx context.Context, portfolioID int64, exchange int32, market int32) (portfoliometa.Meta, error)
}

type venueScopedRecoveryMetaGetter interface {
	GetForVenue(ctx context.Context, portfolioID, venueID int64, exchange, environment, market int32) (portfoliometa.Meta, error)
}

type AdapterRecoveryClient struct {
	router     *AdapterRouter
	metaGetter RecoveryMetaGetter
}

func NewAdapterRecoveryClient(registry *exchangeadapter.Registry, metaGetter RecoveryMetaGetter) *AdapterRecoveryClient {
	return &AdapterRecoveryClient{
		router:     NewAdapterRouter(registry),
		metaGetter: metaGetter,
	}
}

func (c *AdapterRecoveryClient) ReadPortfolioSnapshot(ctx context.Context, portfolioID, venueID int64, exchange domain.Exchange, environment domain.Environment, market domain.Market) (exchangeadapter.PortfolioSnapshot, error) {
	meta, err := resolveRecoveryMeta(ctx, c.metaGetter, portfolioID, venueID, int32(exchange), int32(environment), int32(market))
	if err != nil {
		return exchangeadapter.PortfolioSnapshot{}, err
	}
	route := routeFromMeta(meta)
	if route.Exchange != exchange || route.Environment != environment || route.Market != market || route.VenueID != venueID {
		return exchangeadapter.PortfolioSnapshot{}, fmt.Errorf("authoritative snapshot route does not match requested portfolio route")
	}
	credential, err := c.router.parseCredential(ctx, route, meta)
	if err != nil {
		return exchangeadapter.PortfolioSnapshot{}, err
	}
	reader, err := c.router.registry.PortfolioSnapshotReader(route)
	if err != nil {
		return exchangeadapter.PortfolioSnapshot{}, err
	}
	return reader.ReadPortfolioSnapshot(ctx, exchangeadapter.PortfolioSnapshotRequest{
		UserID: meta.UserID, PortfolioID: portfolioID, VenueID: venueID,
		Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
		MarginMode: meta.MarginMode, PositionMode: meta.PositionMode,
		Credential: credential,
	})
}

func (c *AdapterRecoveryClient) QueryOrder(ctx context.Context, order lifecycle.OpenOrder) (lifecycle.OrderState, error) {
	meta, route, credential, err := c.resolve(ctx, order)
	if err != nil {
		return lifecycle.OrderState{}, err
	}
	reader, err := c.router.registry.OrderStateReader(route)
	if err != nil {
		return lifecycle.OrderState{}, err
	}
	state, err := reader.QueryOrder(ctx, exchangeadapter.QueryOrderRequest{
		PortfolioID:     order.PortfolioID,
		VenueID:         meta.VenueID,
		Exchange:        route.Exchange,
		Environment:     route.Environment,
		Market:          route.Market,
		Symbol:          order.Symbol,
		ClientOrderID:   order.ClientOrderID,
		ExchangeOrderID: order.ExchangeOrderID,
		Credential:      credential,
	})
	if err != nil {
		return lifecycle.OrderState{}, err
	}
	return lifecycle.OrderState{
		ExchangeOrderID:           state.ExchangeOrderID,
		ClientOrderID:             state.ClientOrderID,
		Symbol:                    firstNonEmpty(state.Symbol, order.Symbol),
		Status:                    state.Status,
		OrigQty:                   state.OrigQty,
		OrigQtyDecimal:            state.OrigQtyDecimal,
		ExecutedQty:               state.ExecutedQty,
		ExecutedQtyDecimal:        state.ExecutedQtyDecimal,
		RemainingQty:              state.RemainingQty,
		RemainingQtyDecimal:       state.RemainingQtyDecimal,
		AvgPrice:                  state.AvgPrice,
		AvgPriceDecimal:           state.AvgPriceDecimal,
		Price:                     state.Price,
		PriceDecimal:              cloneStringPointer(state.PriceDecimal),
		CumulativeQuoteQtyDecimal: state.CumulativeQuoteQtyDecimal,
		UpdatedAt:                 state.UpdatedAt,
	}, nil
}

func (c *AdapterRecoveryClient) QueryTrades(ctx context.Context, order lifecycle.OpenOrder) ([]lifecycle.FillDelta, error) {
	meta, route, credential, err := c.resolve(ctx, order)
	if err != nil {
		return nil, err
	}
	reader, err := c.router.registry.OrderStateReader(route)
	if err != nil {
		return nil, err
	}
	trades, err := reader.QueryTrades(ctx, exchangeadapter.QueryTradesRequest{
		PortfolioID:     order.PortfolioID,
		VenueID:         meta.VenueID,
		Exchange:        route.Exchange,
		Environment:     route.Environment,
		Market:          route.Market,
		Symbol:          order.Symbol,
		ExchangeOrderID: order.ExchangeOrderID,
		Credential:      credential,
	})
	if err != nil {
		return nil, err
	}
	out := make([]lifecycle.FillDelta, 0, len(trades))
	for _, trade := range trades {
		out = append(out, lifecycle.FillDelta{
			ExchangeTradeID:  trade.ExchangeTradeID,
			ExchangeOrderID:  trade.ExchangeOrderID,
			Symbol:           firstNonEmpty(trade.Symbol, order.Symbol),
			Qty:              trade.Qty,
			QtyDecimal:       trade.QtyDecimal,
			FillPrice:        trade.FillPrice,
			FillPriceDecimal: trade.FillPriceDecimal,
			Fee:              trade.Fee,
			FeeDecimal:       trade.FeeDecimal,
			QuoteQty:         trade.QuoteQty,
			QuoteQtyDecimal:  trade.QuoteQtyDecimal,
			FeeAsset:         trade.FeeAsset,
			FeeMissing:       trade.FeeMissing,
			TradeTime:        trade.TradeTime,
		})
	}
	return out, nil
}

func (c *AdapterRecoveryClient) CancelOrder(ctx context.Context, order lifecycle.OpenOrder) (lifecycle.CancelResult, error) {
	meta, route, credential, err := c.resolve(ctx, order)
	if err != nil {
		return lifecycle.CancelResult{}, err
	}
	canceller, err := c.router.registry.OrderCanceller(route)
	if err != nil {
		return lifecycle.CancelResult{}, err
	}
	result, err := canceller.CancelOrder(ctx, exchangeadapter.CancelOrderRequest{
		PortfolioID:     order.PortfolioID,
		VenueID:         meta.VenueID,
		Exchange:        route.Exchange,
		Environment:     route.Environment,
		Market:          route.Market,
		Symbol:          order.Symbol,
		ClientOrderID:   order.ClientOrderID,
		ExchangeOrderID: order.ExchangeOrderID,
		Credential:      credential,
	})
	if err != nil {
		return lifecycle.CancelResult{}, err
	}
	return lifecycle.CancelResult{
		ExchangeOrderID: result.ExchangeOrderID,
		ClientOrderID:   result.ClientOrderID,
		Status:          result.Status,
	}, nil
}

func (c *AdapterRecoveryClient) resolve(ctx context.Context, order lifecycle.OpenOrder) (portfoliometa.Meta, exchangeadapter.Route, exchangeadapter.ParsedCredential, error) {
	meta, err := resolveRecoveryMeta(
		ctx,
		c.metaGetter,
		order.PortfolioID,
		order.VenueID,
		order.Exchange,
		order.Environment,
		order.Market,
	)
	if err != nil {
		return portfoliometa.Meta{}, exchangeadapter.Route{}, exchangeadapter.ParsedCredential{}, err
	}
	route := routeFromMeta(meta)
	credential, err := c.router.parseCredential(ctx, route, meta)
	if err != nil {
		return portfoliometa.Meta{}, exchangeadapter.Route{}, exchangeadapter.ParsedCredential{}, err
	}
	return meta, route, credential, nil
}

func resolveRecoveryMeta(
	ctx context.Context,
	getter RecoveryMetaGetter,
	portfolioID, venueID int64,
	exchange, environment, market int32,
) (portfoliometa.Meta, error) {
	if getter == nil {
		return portfoliometa.Meta{}, fmt.Errorf("recovery metadata getter is unavailable")
	}
	var (
		meta portfoliometa.Meta
		err  error
	)
	if scoped, ok := getter.(venueScopedRecoveryMetaGetter); ok {
		meta, err = scoped.GetForVenue(ctx, portfolioID, venueID, exchange, environment, market)
	} else {
		meta, err = getter.Get(ctx, portfolioID, exchange, market)
	}
	if err != nil {
		return portfoliometa.Meta{}, err
	}
	if meta.PortfolioID != portfolioID || meta.VenueID != venueID ||
		meta.Exchange != exchange || meta.Environment != environment || meta.Market != market {
		return portfoliometa.Meta{}, fmt.Errorf(
			"recovery venue route mismatch: requested portfolio=%d venue=%d exchange=%d environment=%d market=%d",
			portfolioID, venueID, exchange, environment, market,
		)
	}
	return meta, nil
}

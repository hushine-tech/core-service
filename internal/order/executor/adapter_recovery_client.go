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
	credential, err := c.router.ParseCredential(ctx, route, meta)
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

func (c *AdapterRecoveryClient) QueryRecoverySnapshot(ctx context.Context, order lifecycle.OpenOrder) (lifecycle.OrderState, []lifecycle.FillDelta, error) {
	meta, err := resolveRecoveryMeta(ctx, c.metaGetter, order.PortfolioID, order.VenueID, order.Exchange, order.Environment, order.Market)
	if err != nil {
		return lifecycle.OrderState{}, nil, err
	}
	if err := validateRecoveryOwner(meta, order.UserID); err != nil {
		return lifecycle.OrderState{}, nil, err
	}
	result, err := c.router.Resolve(ctx, RecoveryRequest{
		PortfolioID: order.PortfolioID, Symbol: order.Symbol, Side: order.Side, OrigQtyDecimal: order.OrigQtyDecimal,
		ClientOrderID: order.ClientOrderID, ExchangeOrderID: order.ExchangeOrderID,
	}, meta)
	if err != nil {
		return lifecycle.OrderState{}, nil, err
	}
	state := lifecycle.OrderState{
		ExchangeOrderID: result.ExchangeOrderID, ClientOrderID: result.ClientOrderID,
		Symbol: result.Symbol, Side: result.Side, Status: result.Status,
		OrigQtyDecimal: result.OrigQtyDecimal, ExecutedQtyDecimal: result.ExecutedQtyDecimal,
		RemainingQtyDecimal: result.RemainingQtyDecimal, AvgPriceDecimal: result.AvgPriceDecimal,
		PriceDecimal: cloneStringPointer(result.PriceDecimal), CumulativeQuoteQtyDecimal: result.CumulativeQuoteQtyDecimal,
	}
	if result.FillPending {
		return state, nil, fmt.Errorf("order fills pending: %s", result.ErrorMessage)
	}
	out := make([]lifecycle.FillDelta, 0, len(result.Fills))
	for _, trade := range result.Fills {
		out = append(out, lifecycle.FillDelta{
			ExchangeTradeID:  trade.ExchangeTradeID,
			ExchangeOrderID:  trade.ExchangeOrderID,
			Symbol:           trade.Symbol,
			QtyDecimal:       trade.QtyDecimal,
			FillPriceDecimal: trade.FillPriceDecimal,
			FeeDecimal:       trade.FeeDecimal,
			QuoteQtyDecimal:  trade.QuoteQtyDecimal,
			FeeAsset:         trade.FeeAsset,
			FeeMissing:       trade.FeeMissing,
			TradeTime:        trade.TradeTime,
			ExecutionMark:    cloneLifecycleExecutionMark(trade.ExecutionMark),
		})
	}
	return state, out, nil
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
	if err := validateRecoveryOwner(meta, order.UserID); err != nil {
		return portfoliometa.Meta{}, exchangeadapter.Route{}, exchangeadapter.ParsedCredential{}, err
	}
	route := routeFromMeta(meta)
	credential, err := c.router.ParseCredential(ctx, route, meta)
	if err != nil {
		return portfoliometa.Meta{}, exchangeadapter.Route{}, exchangeadapter.ParsedCredential{}, err
	}
	return meta, route, credential, nil
}

func validateRecoveryOwner(meta portfoliometa.Meta, persistedUserID int64) error {
	if persistedUserID <= 0 || meta.UserID != persistedUserID {
		return fmt.Errorf("recovery venue owner does not match persisted order")
	}
	return nil
}

func cloneLifecycleExecutionMark(mark *lifecycle.ExecutionMark) *lifecycle.ExecutionMark {
	if mark == nil {
		return nil
	}
	copyMark := *mark
	return &copyMark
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
	meta, err := getter.GetForVenue(ctx, portfolioID, venueID, exchange, environment, market)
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

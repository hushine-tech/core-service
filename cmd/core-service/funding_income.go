package main

import (
	"context"
	"fmt"

	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/income"
	orderexecutor "github.com/hushine-tech/core-service/internal/order/executor"
	orderportfoliometa "github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

type fundingVenueMetaGetter interface {
	GetForVenue(context.Context, int64, int64, int32, int32, int32) (orderportfoliometa.Meta, error)
}

type fundingCredentialProvider struct {
	meta   fundingVenueMetaGetter
	router *orderexecutor.AdapterRouter
}

func (p fundingCredentialProvider) FundingCredential(ctx context.Context, candidate income.ReconciliationCandidate) (exchangeadapter.ParsedCredential, error) {
	if p.meta == nil || p.router == nil {
		return exchangeadapter.ParsedCredential{}, fmt.Errorf("Funding credential provider is not configured")
	}
	route := candidate.Route
	meta, err := p.meta.GetForVenue(
		ctx, candidate.PortfolioID, route.VenueID,
		int32(route.Exchange), int32(route.Environment), int32(route.Market),
	)
	if err != nil {
		return exchangeadapter.ParsedCredential{}, err
	}
	if meta.PortfolioID != candidate.PortfolioID || meta.VenueID != route.VenueID || meta.UserID != candidate.UserID ||
		meta.Exchange != int32(route.Exchange) || meta.Environment != int32(route.Environment) || meta.Market != int32(route.Market) {
		return exchangeadapter.ParsedCredential{}, fmt.Errorf("Funding credential owner does not match reconciliation candidate")
	}
	return p.router.ParseCredential(ctx, route, meta)
}

var _ income.FundingCredentialProvider = fundingCredentialProvider{}

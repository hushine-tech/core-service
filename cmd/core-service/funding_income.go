package main

import (
	"context"
	"errors"
	"fmt"

	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/income"
	orderexecutor "github.com/hushine-tech/core-service/internal/order/executor"
	orderportfoliometa "github.com/hushine-tech/core-service/internal/order/portfoliometa"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
		return exchangeadapter.ParsedCredential{}, fundingCredentialMetadataError(err)
	}
	if meta.PortfolioID != candidate.PortfolioID || meta.VenueID != route.VenueID || meta.UserID != candidate.UserID ||
		meta.Exchange != int32(route.Exchange) || meta.Environment != int32(route.Environment) || meta.Market != int32(route.Market) {
		return exchangeadapter.ParsedCredential{}, fmt.Errorf("Funding credential owner does not match reconciliation candidate")
	}
	return p.router.ParseCredential(ctx, route, meta)
}

func fundingCredentialMetadataError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var adapterErr exchangeadapter.Error
	if errors.As(err, &adapterErr) {
		return err
	}
	var adapterErrPointer *exchangeadapter.Error
	if errors.As(err, &adapterErrPointer) {
		return err
	}
	retryable := false
	switch status.Code(err) {
	case codes.Canceled:
		return fmt.Errorf("%w: %v", context.Canceled, err)
	case codes.DeadlineExceeded:
		return fmt.Errorf("%w: %v", context.DeadlineExceeded, err)
	case codes.Unknown, codes.ResourceExhausted, codes.Aborted, codes.Internal, codes.Unavailable, codes.DataLoss:
		retryable = true
	}
	return exchangeadapter.Error{
		Code: "FUNDING_CREDENTIAL_METADATA", Capability: "funding_credential", Message: err.Error(), Retryable: retryable,
	}
}

var _ income.FundingCredentialProvider = fundingCredentialProvider{}

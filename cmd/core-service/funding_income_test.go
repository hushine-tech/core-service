package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/exchange/binance"
	"github.com/hushine-tech/core-service/internal/income"
	orderexecutor "github.com/hushine-tech/core-service/internal/order/executor"
	orderportfoliometa "github.com/hushine-tech/core-service/internal/order/portfoliometa"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fundingMetaGetterStub struct {
	meta orderportfoliometa.Meta
	err  error
}

type fundingMetaGetterSequence struct {
	meta   orderportfoliometa.Meta
	errors []error
	calls  int
}

func (g *fundingMetaGetterSequence) GetForVenue(context.Context, int64, int64, int32, int32, int32) (orderportfoliometa.Meta, error) {
	index := g.calls
	g.calls++
	if index < len(g.errors) && g.errors[index] != nil {
		return orderportfoliometa.Meta{}, g.errors[index]
	}
	return g.meta, nil
}

func (g fundingMetaGetterStub) GetForVenue(context.Context, int64, int64, int32, int32, int32) (orderportfoliometa.Meta, error) {
	return g.meta, g.err
}

type fundingPollSourceStub struct {
	candidate income.ReconciliationCandidate
}

func (s fundingPollSourceStub) ListFundingReconciliationCandidates(context.Context, time.Time, time.Duration) ([]income.ReconciliationCandidate, error) {
	return []income.ReconciliationCandidate{s.candidate}, nil
}

type fundingPollConfirmerStub struct{}

func (fundingPollConfirmerStub) ConfirmIncomeForReconciliation(context.Context, income.ReconciliationRoute, exchangeadapter.IncomeRecord) (income.IncomeConfirmation, error) {
	return income.IncomeConfirmation{}, nil
}

func TestFundingCredentialProviderDrivesRetryOnlyForTypedTransientFailures(t *testing.T) {
	now := time.Unix(2700, 0).UTC()
	route := exchangeadapter.Route{VenueID: 71, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	candidate := income.ReconciliationCandidate{
		SessionID: "credential-errors", PortfolioID: 10, UserID: 20, Route: route, StartedAt: now.Add(-time.Hour),
	}
	validMeta := orderportfoliometa.Meta{
		PortfolioID: candidate.PortfolioID, VenueID: route.VenueID, UserID: candidate.UserID,
		Exchange: int32(route.Exchange), Environment: int32(route.Environment), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret",
	}
	tests := []struct {
		name        string
		meta        orderportfoliometa.Meta
		metaErr     error
		unsupported bool
		wantRetry   bool
	}{
		{name: "typed adapter retry", metaErr: exchangeadapter.Error{Code: "venue_metadata_network", Retryable: true}, wantRetry: true},
		{name: "repository internal", metaErr: status.Error(codes.Internal, "database unavailable"), wantRetry: true},
		{name: "repository unavailable", metaErr: status.Error(codes.Unavailable, "database unavailable"), wantRetry: true},
		{name: "missing venue", metaErr: status.Error(codes.FailedPrecondition, "venue missing")},
		{name: "malformed credential", meta: func() orderportfoliometa.Meta {
			value := validMeta
			value.CredentialJSON = `{`
			value.APIKey = ""
			value.APISecret = ""
			return value
		}()},
		{name: "unsupported credential capability", meta: validMeta, unsupported: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			registry := exchangeadapter.NewRegistry()
			if !tt.unsupported {
				registry.Register(route.Implementation(), binance.NewFactoryWithEndpoints(route, nil, binance.Endpoints{RESTBaseURL: "http://unused.invalid"}))
			}
			provider := fundingCredentialProvider{
				meta:   fundingMetaGetterStub{meta: tt.meta, err: tt.metaErr},
				router: orderexecutor.NewAdapterRouter(registry),
			}
			alerts := 0
			poller := income.NewPoller(
				registry, fundingPollSourceStub{candidate: candidate}, provider, fundingPollConfirmerStub{}, income.NewWeightedLimiter(30),
				income.PollerConfig{Now: func() time.Time { return now }, Alert: func(income.ReconciliationCandidate, error) { alerts++ }},
			)

			err := poller.Tick(context.Background())
			if tt.wantRetry {
				if err == nil {
					t.Fatal("transient Funding credential failure was not returned")
				}
				var adapterErr exchangeadapter.Error
				if !errors.As(err, &adapterErr) || !adapterErr.Retryable {
					t.Fatalf("transient error = %T %v, want typed retryable adapter error", err, err)
				}
				if got := poller.NextDue(candidate); !got.Equal(now.Add(10 * time.Second)) {
					t.Fatalf("retry due = %s, want %s", got, now.Add(10*time.Second))
				}
				if alerts != 0 {
					t.Fatalf("transient alerts = %d", alerts)
				}
				return
			}
			if err != nil {
				t.Fatalf("terminal credential failure escaped Tick: %v", err)
			}
			if got := poller.NextDue(candidate); !got.IsZero() {
				t.Fatalf("terminal credential failure remained scheduled at %s", got)
			}
			if alerts != 1 {
				t.Fatalf("terminal credential alerts = %d, want 1", alerts)
			}
		})
	}
}

func TestFundingCredentialCancellationStopsPollWithoutAlertOrTerminalClose(t *testing.T) {
	now := time.Unix(2800, 0).UTC()
	route := exchangeadapter.Route{VenueID: 72, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	candidate := income.ReconciliationCandidate{
		SessionID: "credential-cancellation", PortfolioID: 11, UserID: 21, Route: route, StartedAt: now.Add(-time.Hour),
	}
	validMeta := orderportfoliometa.Meta{
		PortfolioID: candidate.PortfolioID, VenueID: route.VenueID, UserID: candidate.UserID,
		Exchange: int32(route.Exchange), Environment: int32(route.Environment), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret",
	}
	tests := []struct {
		name string
		err  error
		want error
	}{
		{name: "wrapped context cancellation", err: fmt.Errorf("metadata lookup: %w", context.Canceled), want: context.Canceled},
		{name: "grpc cancellation", err: status.Error(codes.Canceled, "request canceled"), want: context.Canceled},
		{name: "wrapped context deadline", err: fmt.Errorf("metadata lookup: %w", context.DeadlineExceeded), want: context.DeadlineExceeded},
		{name: "grpc deadline", err: status.Error(codes.DeadlineExceeded, "request timed out"), want: context.DeadlineExceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			incomeRequests := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				if request.URL.Path != "/fapi/v1/income" {
					t.Errorf("path = %s", request.URL.Path)
					w.WriteHeader(http.StatusNotFound)
					return
				}
				incomeRequests++
				_, _ = w.Write([]byte(`[]`))
			}))
			defer server.Close()
			registry := exchangeadapter.NewRegistry()
			registry.Register(route.Implementation(), binance.NewFactoryWithEndpoints(route, nil, binance.Endpoints{RESTBaseURL: server.URL}))
			getter := &fundingMetaGetterSequence{meta: validMeta, errors: []error{tt.err}}
			provider := fundingCredentialProvider{meta: getter, router: orderexecutor.NewAdapterRouter(registry)}
			alerts := 0
			poller := income.NewPoller(
				registry, fundingPollSourceStub{candidate: candidate}, provider, fundingPollConfirmerStub{}, income.NewWeightedLimiter(30),
				income.PollerConfig{Now: func() time.Time { return now }, Alert: func(income.ReconciliationCandidate, error) { alerts++ }},
			)

			if err := poller.Tick(context.Background()); !errors.Is(err, tt.want) {
				t.Fatalf("cancellation error = %T %v, want identity %v", err, err, tt.want)
			}
			if alerts != 0 || incomeRequests != 0 {
				t.Fatalf("canceled poll alerts=%d income_requests=%d", alerts, incomeRequests)
			}
			if err := poller.Tick(context.Background()); err != nil {
				t.Fatalf("poll did not resume after canceled call: %v", err)
			}
			if alerts != 0 || incomeRequests != 1 {
				t.Fatalf("resumed poll alerts=%d income_requests=%d", alerts, incomeRequests)
			}
			if got := poller.NextDue(candidate); !got.Equal(now.Add(15 * time.Minute)) {
				t.Fatalf("resumed next due = %s, want %s", got, now.Add(15*time.Minute))
			}
		})
	}
}

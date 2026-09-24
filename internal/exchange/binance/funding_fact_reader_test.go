package binance

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/income"
)

type productionFundingPollSource struct {
	candidate income.ReconciliationCandidate
}

func (s productionFundingPollSource) ListFundingReconciliationCandidates(context.Context, time.Time, time.Duration) ([]income.ReconciliationCandidate, error) {
	return []income.ReconciliationCandidate{s.candidate}, nil
}

type productionFundingPollCredentials struct {
	credential adapter.ParsedCredential
}

func (c productionFundingPollCredentials) FundingCredential(context.Context, income.ReconciliationCandidate) (adapter.ParsedCredential, error) {
	return c.credential, nil
}

type productionFundingFactConfirmer struct {
	reader adapter.FundingFactReader
}

type fundingFactRoundTripFunc func(*http.Request) (*http.Response, error)

func (f fundingFactRoundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

type fundingFactErrorReader struct {
	err error
}

func (r fundingFactErrorReader) Read([]byte) (int, error) {
	return 0, r.err
}

func (c productionFundingFactConfirmer) ConfirmIncomeForReconciliation(ctx context.Context, route income.ReconciliationRoute, record adapter.IncomeRecord) (income.IncomeConfirmation, error) {
	_, err := c.reader.ReadFundingFact(ctx, adapter.FundingFactRequest{
		Route: route.Route, Symbol: record.Symbol, FundingTime: record.OccurredAt,
	})
	return income.IncomeConfirmation{}, err
}

func TestFundingFactReaderReturnsExactFactAtRealSettlementTime(t *testing.T) {
	fundingTime := time.UnixMilli(1710000000000).UTC()
	nextTime := time.UnixMilli(1710028800000).UTC()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/fapi/v1/fundingRate" {
			t.Fatalf("path = %q", req.URL.Path)
		}
		query := req.URL.Query()
		if query.Get("symbol") != "BTCUSDT" || query.Get("startTime") != "1710000000000" || query.Get("limit") != "2" {
			t.Fatalf("query = %v", query)
		}
		_, _ = w.Write([]byte(`[
          {"symbol":"BTCUSDT","fundingTime":1710000000000,"fundingRate":"-0.000000000000000123","markPrice":"9007199254740993.000000000000000001"},
          {"symbol":"BTCUSDT","fundingTime":1710028800000,"fundingRate":"0.0001","markPrice":"50000.1"}
        ]`))
	}))
	defer server.Close()

	route := adapter.Route{VenueID: 31, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	reader, err := NewFactoryWithEndpoints(route, nil, Endpoints{RESTBaseURL: server.URL}).FundingFactReader()
	if err != nil {
		t.Fatalf("FundingFactReader: %v", err)
	}
	fact, err := reader.ReadFundingFact(context.Background(), adapter.FundingFactRequest{
		Route: route, Symbol: "btcusdt", FundingTime: fundingTime,
	})
	if err != nil {
		t.Fatalf("ReadFundingFact: %v", err)
	}
	if fact.Symbol != "BTCUSDT" || !fact.FundingTime.Equal(fundingTime) ||
		fact.FundingRateDecimal != "-0.000000000000000123" ||
		fact.MarkPriceDecimal != "9007199254740993.000000000000000001" || fact.SettlementAsset != "USDT" {
		t.Fatalf("fact lost exact values: %+v", fact)
	}
	if fact.NextFundingTime == nil || !fact.NextFundingTime.Equal(nextTime) {
		t.Fatalf("next funding time = %v", fact.NextFundingTime)
	}
}

func TestFundingFactReaderSharedImplementationServesBoundVenues(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/fapi/v1/fundingRate" || req.URL.Query().Get("symbol") != "ZECUSDT" ||
			req.URL.Query().Get("startTime") != "1710000000000" || req.URL.Query().Get("limit") != "2" {
			t.Errorf("unexpected Funding fact request: %s", req.URL)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(`[{"symbol":"ZECUSDT","fundingTime":1710000000000,"fundingRate":"-0.0001","markPrice":"1152.69"}]`))
	}))
	defer server.Close()
	for _, env := range []domain.Environment{domain.EnvironmentDemo, domain.EnvironmentLive} {
		implementation := adapter.Route{Exchange: domain.ExchangeBinance, Environment: env, Market: domain.MarketPerpetualFutures}
		registry := adapter.NewRegistry()
		registry.Register(implementation.Implementation(), NewFactoryWithEndpoints(implementation, nil, Endpoints{RESTBaseURL: server.URL}))
		t.Cleanup(func() { _ = registry.Close() })
		for _, venueID := range []int64{4845, 4846} {
			route := implementation.Implementation().Bind(venueID)
			reader, err := registry.FundingFactReader(route)
			if err != nil {
				t.Fatal(err)
			}
			fact, err := reader.ReadFundingFact(t.Context(), adapter.FundingFactRequest{
				Route: route, Symbol: "ZECUSDT", FundingTime: time.UnixMilli(1710000000000).UTC(),
			})
			if err != nil {
				t.Errorf("read bound route %+v: %v", route, err)
				continue
			}
			if fact.Symbol != "ZECUSDT" || fact.FundingTime.UnixMilli() != 1710000000000 ||
				fact.FundingRateDecimal != "-0.0001" || fact.MarkPriceDecimal != "1152.69" || fact.SettlementAsset != "USDT" {
				t.Errorf("unexpected fact for %+v: %+v", route, fact)
			}
		}
	}
}

func TestFundingFactReaderRejectsDifferentImplementation(t *testing.T) {
	implementation := adapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	reader, err := NewFactoryWithEndpoints(implementation, nil, Endpoints{RESTBaseURL: "http://unused.invalid"}).FundingFactReader()
	if err != nil {
		t.Fatal(err)
	}
	for _, route := range []adapter.Route{
		{VenueID: 4845, Exchange: domain.ExchangeOKX, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures},
		{VenueID: 4845, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentLive, Market: domain.MarketPerpetualFutures},
		{VenueID: 4845, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentBacktest, Market: domain.MarketPerpetualFutures},
		{VenueID: 4845, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot},
	} {
		_, err := reader.ReadFundingFact(t.Context(), adapter.FundingFactRequest{Route: route})
		if !errors.Is(err, adapter.ErrRouteUnsupported) {
			t.Errorf("mismatched route %+v: got %v, want route unsupported", route, err)
		}
	}
}

func TestFundingFactReaderFailsClosedWhenSettlementTimeIsMissing(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","fundingTime":1710000000001,"fundingRate":"0.0001","markPrice":"2000"}]`))
	}))
	defer server.Close()
	route := adapter.Route{VenueID: 31, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentLive, Market: domain.MarketPerpetualFutures}
	reader, err := NewFactoryWithEndpoints(route, nil, Endpoints{RESTBaseURL: server.URL}).FundingFactReader()
	if err != nil {
		t.Fatal(err)
	}
	_, err = reader.ReadFundingFact(context.Background(), adapter.FundingFactRequest{
		Route: route, Symbol: "ETHUSDT", FundingTime: time.UnixMilli(1710000000000).UTC(),
	})
	if err == nil {
		t.Fatal("missing exact settlement fact was accepted")
	}
}

func TestFundingFactReaderClassifiesResponseBodyFailuresAsRetryable(t *testing.T) {
	route := adapter.Route{VenueID: 32, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentLive, Market: domain.MarketPerpetualFutures}
	tests := []struct {
		name    string
		readErr error
	}{
		{name: "network error", readErr: &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}},
		{name: "opaque body read error", readErr: errors.New("response body read failed")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := fundingFactReader{
				route: route, baseURL: "https://fapi.binance.com",
				httpClient: &http.Client{Transport: fundingFactRoundTripFunc(func(*http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusOK,
						Body: io.NopCloser(io.MultiReader(
							strings.NewReader(`[{"symbol":"BTCUSDT","fundingTime":1710000000000,`),
							fundingFactErrorReader{err: tt.readErr},
						)),
						Header: make(http.Header),
					}, nil
				})},
			}

			_, err := reader.ReadFundingFact(context.Background(), adapter.FundingFactRequest{
				Route: route, Symbol: "BTCUSDT", FundingTime: time.UnixMilli(1710000000000).UTC(),
			})
			var adapterErr adapter.Error
			if !errors.As(err, &adapterErr) || !adapterErr.Retryable || adapterErr.Code != codeBinanceNetwork {
				t.Fatalf("response body error = %T %v, want typed retryable Binance transport error", err, err)
			}
		})
	}
}

func TestFundingPollerClassifiesProductionBinanceFailuresWithoutStringMatching(t *testing.T) {
	const fundingTimeMillis = int64(1710000000000)
	now := time.UnixMilli(fundingTimeMillis).Add(time.Hour).UTC()
	tests := []struct {
		name              string
		fundingStatus     int
		fundingBody       string
		dropFunding       bool
		truncateFunding   bool
		invalidCredential bool
		unsupported       bool
		wantRetry         bool
	}{
		{name: "network", dropFunding: true, wantRetry: true},
		{name: "mid-body unexpected EOF", truncateFunding: true, wantRetry: true},
		{name: "rate limit", fundingStatus: http.StatusTooManyRequests, wantRetry: true},
		{name: "server failure", fundingStatus: http.StatusServiceUnavailable, wantRetry: true},
		{name: "client rejection", fundingStatus: http.StatusBadRequest},
		{name: "invalid credentials", invalidCredential: true},
		{name: "malformed fact", fundingStatus: http.StatusOK, fundingBody: `not-json`},
		{name: "malformed fact decimal", fundingStatus: http.StatusOK, fundingBody: `[{"symbol":"BTCUSDT","fundingTime":1710000000000,"fundingRate":"not-a-decimal","markPrice":"50000"}]`},
		{name: "missing exact fact", fundingStatus: http.StatusOK, fundingBody: `[]`},
		{name: "unsupported capability", unsupported: true},
	}
	for index, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/fapi/v1/income":
					_, _ = w.Write([]byte(`[{"symbol":"BTCUSDT","incomeType":"FUNDING_FEE","income":"-0.01","asset":"USDT","time":1710000000000,"tranId":1}]`))
				case "/fapi/v1/fundingRate":
					if tt.dropFunding {
						connection, _, err := w.(http.Hijacker).Hijack()
						if err != nil {
							t.Errorf("hijack Funding response: %v", err)
							return
						}
						_ = connection.Close()
						return
					}
					if tt.truncateFunding {
						connection, buffered, err := w.(http.Hijacker).Hijack()
						if err != nil {
							t.Errorf("hijack truncated Funding response: %v", err)
							return
						}
						_, _ = buffered.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 256\r\nConnection: close\r\n\r\n")
						_, _ = buffered.WriteString(`[{"symbol":"BTCUSDT","fundingTime":1710000000000,"fundingRate":"0.0001"`)
						_ = buffered.Flush()
						_ = connection.Close()
						return
					}
					statusCode := tt.fundingStatus
					if statusCode == 0 {
						statusCode = http.StatusOK
					}
					w.WriteHeader(statusCode)
					_, _ = w.Write([]byte(tt.fundingBody))
				default:
					t.Errorf("unexpected production path %s", req.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			route := adapter.Route{VenueID: int64(80 + index), Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
			if tt.unsupported {
				route.Market = domain.MarketSpot
			}
			factory := NewFactoryWithEndpoints(route, nil, Endpoints{RESTBaseURL: server.URL})
			registry := adapter.NewRegistry()
			registry.Register(route.Implementation(), factory)
			factReader, factErr := factory.FundingFactReader()
			if tt.unsupported {
				if factErr == nil || !errors.Is(factErr, adapter.ErrCapabilityUnsupported) {
					t.Fatalf("FundingFactReader error = %v, want typed unsupported", factErr)
				}
				factReader = nil
			} else if factErr != nil {
				t.Fatal(factErr)
			}
			credential := adapter.ParsedCredential{
				Exchange: route.Exchange, Environment: route.Environment,
				Metadata: map[string]string{"api_key": "key", "api_secret": "secret"},
			}
			if tt.invalidCredential {
				credential.Metadata = map[string]string{}
			}
			candidate := income.ReconciliationCandidate{
				SessionID: "production-errors", PortfolioID: 10, UserID: 20, Route: route, StartedAt: now.Add(-time.Hour),
			}
			alerts := 0
			poller := income.NewPoller(
				registry,
				productionFundingPollSource{candidate: candidate},
				productionFundingPollCredentials{credential: credential},
				productionFundingFactConfirmer{reader: factReader},
				income.NewWeightedLimiter(30),
				income.PollerConfig{Now: func() time.Time { return now }, Alert: func(income.ReconciliationCandidate, error) { alerts++ }},
			)

			err := poller.Tick(context.Background())
			if tt.wantRetry {
				if err == nil {
					t.Fatal("retryable production failure was not returned")
				}
				if got := poller.NextDue(candidate); !got.Equal(now.Add(10 * time.Second)) {
					t.Fatalf("retry due = %s, want %s", got, now.Add(10*time.Second))
				}
				if alerts != 0 {
					t.Fatalf("retryable failure alerts = %d", alerts)
				}
				return
			}
			if err != nil {
				t.Fatalf("terminal candidate failure escaped Tick: %v", err)
			}
			if got := poller.NextDue(candidate); !got.IsZero() {
				t.Fatalf("terminal failure remained scheduled at %s", got)
			}
			if alerts != 1 {
				t.Fatalf("terminal alerts = %d, want 1", alerts)
			}
		})
	}
}

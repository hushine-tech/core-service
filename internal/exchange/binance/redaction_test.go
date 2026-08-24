package binance

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderexecutor "github.com/hushine-tech/core-service/internal/order/executor"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

const (
	redactionAPIKey    = "sentinel-api-key"
	redactionAPISecret = "sentinel-api-secret"
	redactionSignature = "sentinel-signature"
	redactionAuth      = "sentinel-authorization"
)

func TestBinanceSignedCapabilitiesRedactCredentialAndRequestMaterial(t *testing.T) {
	leak := fmt.Sprintf(
		"api_key=%s api_secret=%s signature=%s Authorization=Bearer-%s form=symbol%%3DBTCUSDT%%26signature%%3D%s",
		redactionAPIKey,
		redactionAPISecret,
		redactionSignature,
		redactionAuth,
		redactionSignature,
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(fmt.Sprintf(`{"code":-2010,"msg":%q}`, leak)))
	}))
	defer server.Close()

	credential := redactionCredential()
	account := spotAccountReader{
		route:      adapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot},
		baseURL:    server.URL,
		httpClient: server.Client(),
	}
	_, accountErr := account.ReadPortfolioSnapshot(context.Background(), adapter.PortfolioSnapshotRequest{Credential: credential})
	assertBinanceRedacted(t, "account", errorText(accountErr))

	order := orderExecutor{
		route:      adapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot},
		baseURL:    server.URL,
		httpClient: server.Client(),
	}
	orderResult, orderErr := order.PlaceOrder(context.Background(), adapter.OrderRequest{
		Market: domain.MarketSpot, Symbol: "BTCUSDT", Side: "BUY", OrderType: "MARKET", QtyDecimal: "0.001", Credential: credential,
	})
	assertBinanceRedacted(t, "order", errorText(orderErr)+" "+orderResult.ErrorMessage)
	futuresOrder := orderExecutor{
		route: adapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures},
		exec:  leakyLegacyOrderExecutor{message: leak},
	}
	futuresResult, futuresErr := futuresOrder.PlaceOrder(context.Background(), adapter.OrderRequest{
		Market: domain.MarketPerpetualFutures, Symbol: "BTCUSDT", Side: "BUY", OrderType: "MARKET", QtyDecimal: "0.001", Credential: credential,
	})
	assertBinanceRedacted(t, "futures order", errorText(futuresErr)+" "+futuresResult.ErrorMessage)

	state := spotOrderStateReader{baseURL: server.URL, httpClient: server.Client()}
	_, _, stateErr := state.QueryRecoverySnapshot(context.Background(), adapter.RecoverySnapshotRequest{
		Symbol: "BTCUSDT", ClientOrderID: "cid", Credential: credential,
	})
	assertBinanceRedacted(t, "state", errorText(stateErr))

	canceller := orderCanceller{
		route:      adapter.Route{Environment: domain.EnvironmentDemo, Market: domain.MarketSpot},
		baseURL:    server.URL,
		httpClient: server.Client(),
	}
	_, cancelErr := canceller.CancelOrder(context.Background(), adapter.CancelOrderRequest{
		Symbol: "BTCUSDT", ClientOrderID: "cid", Credential: credential,
	})
	assertBinanceRedacted(t, "cancel", errorText(cancelErr))

	leverage := futuresLeverageManager{baseURL: server.URL, httpClient: server.Client()}
	_, leverageErr := leverage.GetFuturesLeverage(context.Background(), adapter.FuturesLeverageRequest{
		Symbol: "BTCUSDT", Credential: credential,
	})
	assertBinanceRedacted(t, "leverage", errorText(leverageErr))
}

func TestBinanceTransportErrorStripsSignedURLHeadersAndFormBody(t *testing.T) {
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		body := ""
		if req.Body != nil {
			payload, _ := io.ReadAll(req.Body)
			body = string(payload)
		}
		return nil, fmt.Errorf(
			"url=%s X-MBX-APIKEY=%s Authorization=%s api_secret=%s body=%s",
			req.URL.String(),
			req.Header.Get("X-MBX-APIKEY"),
			redactionAuth,
			redactionAPISecret,
			body,
		)
	})}
	reader := spotAccountReader{
		route:      adapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot},
		baseURL:    "https://mock.binance.invalid",
		httpClient: client,
	}
	_, err := reader.ReadPortfolioSnapshot(context.Background(), adapter.PortfolioSnapshotRequest{Credential: redactionCredential()})
	assertBinanceRedacted(t, "transport", errorText(err))
}

func redactionCredential() adapter.ParsedCredential {
	return adapter.ParsedCredential{Metadata: map[string]string{
		"api_key":    redactionAPIKey,
		"api_secret": redactionAPISecret,
	}}
}

func assertBinanceRedacted(t *testing.T, capability, text string) {
	t.Helper()
	if strings.TrimSpace(text) == "" {
		t.Fatalf("%s returned no observable failure", capability)
	}
	for _, forbidden := range []string{
		redactionAPIKey,
		redactionAPISecret,
		redactionSignature,
		redactionAuth,
		"signature=",
		"signature%3D",
		"api_secret=",
		"Authorization=",
	} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("%s error leaked %q: %s", capability, forbidden, text)
		}
	}
	if len(text) > 1024 {
		t.Fatalf("%s error is unbounded (%d bytes)", capability, len(text))
	}
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

type leakyLegacyOrderExecutor struct {
	message string
}

func (e leakyLegacyOrderExecutor) Execute(context.Context, orderexecutor.OrderRequest, portfoliometa.Meta) (orderexecutor.OrderResult, error) {
	return orderexecutor.OrderResult{Status: "FAILED", ErrorMessage: e.message}, nil
}

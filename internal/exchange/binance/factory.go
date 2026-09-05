package binance

import (
	"context"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
	"github.com/hushine-tech/core-service/internal/domain"
	exchangebase "github.com/hushine-tech/core-service/internal/exchange"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderexecutor "github.com/hushine-tech/core-service/internal/order/executor"
	"github.com/hushine-tech/golang-lib/pkg/log"
)

type Factory struct {
	route          adapter.Route
	logger         log.Logger
	endpoints      Endpoints
	spotMetadata   adapter.SpotSymbolRulesSnapshotReader
	executionMarks *executionMarkCollector
}

func NewFactory(route adapter.Route, logger log.Logger) *Factory {
	return NewFactoryWithEndpoints(route, logger, EndpointsFromEnv(route))
}

func NewFactoryWithEndpoints(route adapter.Route, logger log.Logger, endpoints Endpoints) *Factory {
	defaults := EndpointsFromEnv(route)
	if endpoints.RESTBaseURL == "" {
		endpoints.RESTBaseURL = defaults.RESTBaseURL
	}
	if endpoints.WSBaseURL == "" {
		endpoints.WSBaseURL = defaults.WSBaseURL
	}
	factory := &Factory{route: route, logger: logger, endpoints: endpoints}
	if route.Market == domain.MarketPerpetualFutures && route.Environment != domain.EnvironmentBacktest {
		factory.executionMarks = newExecutionMarkCollector(context.Background(), endpoints.WSBaseURL, websocket.DefaultDialer, time.Now)
	}
	if route.Market == domain.MarketSpot && route.Environment != domain.EnvironmentBacktest {
		factory.spotMetadata = newSpotMetadataReader(endpoints.RESTBaseURL, route.Environment, &http.Client{Timeout: 10 * time.Second}, time.Now)
	}
	return factory
}

func NewBacktestFactory(route adapter.Route) *Factory {
	return &Factory{route: route, endpoints: EndpointsFromEnv(route)}
}

func (f *Factory) CredentialValidator() (adapter.CredentialValidator, error) {
	return credentialValidator{route: f.route}, nil
}

func (f *Factory) PortfolioSnapshotReader() (adapter.PortfolioSnapshotReader, error) {
	switch f.route.Environment {
	case domain.EnvironmentBacktest:
		return backtestPortfolioSnapshotReader{route: f.route}, nil
	case domain.EnvironmentDemo:
		if f.route.Market == domain.MarketSpot {
			return spotAccountReader{
				route: f.route, baseURL: f.spotBaseURL(),
				httpClient: &http.Client{Timeout: 10 * time.Second}, metadataReader: f.spotMetadata,
			}, nil
		}
		if err := f.requirePerpetualFutures("portfolio_snapshot_reader"); err != nil {
			return nil, err
		}
		return portfolioSnapshotReader{
			route:  f.route,
			client: exchangebase.NewBinanceAdapter(exchangebase.EnvDemo, f.futuresBaseURL(), f.spotBaseURL(), f.logger, "binance_demo"),
		}, nil
	case domain.EnvironmentLive:
		if f.route.Market == domain.MarketSpot {
			return spotAccountReader{
				route:          f.route,
				baseURL:        f.spotBaseURL(),
				httpClient:     &http.Client{Timeout: 10 * time.Second},
				metadataReader: f.spotMetadata,
			}, nil
		}
		if err := f.requirePerpetualFutures("portfolio_snapshot_reader"); err != nil {
			return nil, err
		}
		return portfolioSnapshotReader{
			route:  f.route,
			client: exchangebase.NewBinanceAdapter(exchangebase.EnvLive, f.futuresBaseURL(), f.spotBaseURL(), f.logger, "binance_futures"),
		}, nil
	default:
		return nil, adapter.CapabilityUnsupported("portfolio_snapshot_reader")
	}
}

func (f *Factory) SymbolRulesReader() (adapter.SymbolRulesReader, error) {
	if err := f.requirePerpetualFutures("symbol_rules_reader"); err != nil {
		return nil, err
	}
	if f.route.Environment == domain.EnvironmentBacktest {
		return backtestSymbolRulesReader{}, nil
	}
	return symbolRulesReader{baseURL: f.futuresBaseURL()}, nil
}

func (f *Factory) SpotSymbolRulesSnapshotReader() (adapter.SpotSymbolRulesSnapshotReader, error) {
	if f.route.Market != domain.MarketSpot {
		return nil, adapter.CapabilityUnsupported("spot_symbol_rules_snapshot_reader")
	}
	if f.route.Environment == domain.EnvironmentBacktest {
		return backtestSpotMetadataReader{route: f.route}, nil
	}
	if f.spotMetadata == nil {
		return nil, adapter.CapabilityUnsupported("spot_symbol_rules_snapshot_reader")
	}
	return f.spotMetadata, nil
}

func (f *Factory) SpotRiskFactsReader() (adapter.SpotRiskFactsReader, error) {
	if f.route.Market != domain.MarketSpot || f.route.Environment == domain.EnvironmentBacktest || f.spotMetadata == nil {
		return nil, adapter.CapabilityUnsupported("spot_risk_facts_reader")
	}
	return spotRiskFactsReader{
		route:          f.route,
		baseURL:        f.spotBaseURL(),
		httpClient:     &http.Client{Timeout: 10 * time.Second},
		metadataReader: f.spotMetadata,
		now:            time.Now,
	}, nil
}

func (f *Factory) FuturesLeverageManager() (adapter.FuturesLeverageManager, error) {
	if err := f.requirePerpetualFutures("futures_leverage_manager"); err != nil {
		return nil, err
	}
	if f.route.Environment == domain.EnvironmentBacktest {
		return nil, adapter.CapabilityUnsupported("futures_leverage_manager")
	}
	return futuresLeverageManager{
		baseURL:    f.futuresBaseURL(),
		httpClient: &http.Client{Timeout: 10 * time.Second},
	}, nil
}

func (f *Factory) FuturesModeReader() (adapter.FuturesModeReader, error) {
	if err := f.requirePerpetualFutures("futures_mode_reader"); err != nil {
		return nil, err
	}
	switch f.route.Environment {
	case domain.EnvironmentDemo, domain.EnvironmentLive:
		return futuresModeReader{
			baseURL:    f.futuresBaseURL(),
			httpClient: &http.Client{Timeout: 10 * time.Second},
		}, nil
	default:
		return nil, adapter.CapabilityUnsupported("futures_mode_reader")
	}
}

func (f *Factory) OrderExecutor() (adapter.OrderExecutor, error) {
	if err := f.requireOrderMarket("order_executor"); err != nil {
		return nil, err
	}
	switch f.route.Environment {
	case domain.EnvironmentBacktest:
		return simulatedOrderExecutor{route: f.route}, nil
	case domain.EnvironmentDemo:
		return f.remoteOrderExecutor(orderexecutor.NewBinanceExecutorWithBaseURL(f.futuresBaseURL(), f.logger, "binance_order_testnet")), nil
	case domain.EnvironmentLive:
		return f.remoteOrderExecutor(orderexecutor.NewBinanceExecutorWithBaseURL(f.futuresBaseURL(), f.logger, "binance_order_live")), nil
	default:
		return nil, adapter.CapabilityUnsupported("order_executor")
	}
}

func (f *Factory) OrderCapabilityProvider() (adapter.OrderCapabilityProvider, error) {
	if err := f.requireOrderMarket("order_capability_provider"); err != nil {
		return nil, err
	}
	return orderCapabilityProvider{route: f.route}, nil
}

func (f *Factory) OrderStateReader() (adapter.OrderStateReader, error) {
	if err := f.requireOrderMarket("order_state_reader"); err != nil {
		return nil, err
	}
	if f.route.Market == domain.MarketSpot {
		switch f.route.Environment {
		case domain.EnvironmentBacktest:
			return simulatedOrderStateReader{}, nil
		case domain.EnvironmentDemo, domain.EnvironmentLive:
			return spotOrderStateReader{
				baseURL:    f.spotBaseURL(),
				httpClient: &http.Client{Timeout: 10 * time.Second},
			}, nil
		default:
			return nil, adapter.CapabilityUnsupported("order_state_reader")
		}
	}
	switch f.route.Environment {
	case domain.EnvironmentBacktest:
		return simulatedOrderStateReader{}, nil
	case domain.EnvironmentDemo:
		return orderStateReader{exec: orderexecutor.NewBinanceExecutorWithBaseURL(f.futuresBaseURL(), f.logger, "binance_order_testnet"), executionMarks: f.executionMarks}, nil
	case domain.EnvironmentLive:
		return orderStateReader{exec: orderexecutor.NewBinanceExecutorWithBaseURL(f.futuresBaseURL(), f.logger, "binance_order_live"), executionMarks: f.executionMarks}, nil
	default:
		return nil, adapter.CapabilityUnsupported("order_state_reader")
	}
}

func (f *Factory) OrderCanceller() (adapter.OrderCanceller, error) {
	if err := f.requireOrderMarket("order_canceller"); err != nil {
		return nil, err
	}
	return orderCanceller{
		route:      f.route,
		baseURL:    f.remoteBaseURL(),
		httpClient: &http.Client{Timeout: 10 * time.Second},
	}, nil
}

func (f *Factory) UserDataStream() (adapter.UserDataStream, error) {
	if err := f.requireOrderMarket("user_data_stream"); err != nil {
		return nil, err
	}
	if f.route.Environment == domain.EnvironmentBacktest {
		return nil, adapter.CapabilityUnsupported("user_data_stream")
	}
	if f.route.Market == domain.MarketSpot {
		return spotUserDataWSAPI{
			endpoints: f.endpoints,
			dialer:    websocket.DefaultDialer,
		}, nil
	}
	return futuresUserDataListenKeyClient{
		route:          f.route,
		endpoints:      f.endpoints,
		httpClient:     &http.Client{Timeout: 10 * time.Second},
		dialer:         websocket.DefaultDialer,
		executionMarks: f.executionMarks,
	}, nil
}

func (f *Factory) IncomeHistoryReader() (adapter.IncomeHistoryReader, error) {
	if err := f.requirePerpetualFutures("income_history_reader"); err != nil {
		return nil, err
	}
	switch f.route.Environment {
	case domain.EnvironmentDemo, domain.EnvironmentLive:
		return incomeHistoryReader{
			baseURL:    f.futuresBaseURL(),
			httpClient: &http.Client{Timeout: 10 * time.Second},
		}, nil
	default:
		return nil, adapter.CapabilityUnsupported("income_history_reader")
	}
}

func (f *Factory) FundingFactReader() (adapter.FundingFactReader, error) {
	if err := f.requirePerpetualFutures("funding_fact_reader"); err != nil {
		return nil, err
	}
	switch f.route.Environment {
	case domain.EnvironmentDemo, domain.EnvironmentLive:
		return fundingFactReader{
			route: f.route, baseURL: f.futuresBaseURL(), httpClient: &http.Client{Timeout: 10 * time.Second},
		}, nil
	default:
		return nil, adapter.CapabilityUnsupported("funding_fact_reader")
	}
}

func (f *Factory) FundingSettlementCalculator() (adapter.FundingSettlementCalculator, error) {
	if err := f.requirePerpetualFutures("funding_settlement_calculator"); err != nil {
		return nil, err
	}
	switch f.route.Environment {
	case domain.EnvironmentBacktest, domain.EnvironmentDemo, domain.EnvironmentLive:
		return fundingSettlementCalculator{}, nil
	default:
		return nil, adapter.CapabilityUnsupported("funding_settlement_calculator")
	}
}

func (f *Factory) requirePerpetualFutures(capability string) error {
	if f.route.Market != domain.MarketPerpetualFutures {
		return adapter.CapabilityUnsupported(capability)
	}
	return nil
}

func (f *Factory) requireOrderMarket(capability string) error {
	switch f.route.Market {
	case domain.MarketSpot, domain.MarketPerpetualFutures:
		return nil
	default:
		return adapter.CapabilityUnsupported(capability)
	}
}

func (f *Factory) futuresBaseURL() string {
	return f.endpoints.RESTBaseURL
}

func (f *Factory) spotBaseURL() string {
	return f.endpoints.RESTBaseURL
}

func (f *Factory) remoteBaseURL() string {
	if f.route.Market == domain.MarketSpot {
		return f.spotBaseURL()
	}
	return f.futuresBaseURL()
}

func (f *Factory) remoteOrderExecutor(futuresExec *orderexecutor.BinanceExecutor) adapter.OrderExecutor {
	exec := orderExecutor{
		route:          f.route,
		httpClient:     &http.Client{Timeout: 10 * time.Second},
		executionMarks: f.executionMarks,
	}
	switch f.route.Market {
	case domain.MarketSpot:
		exec.baseURL = f.spotBaseURL()
	case domain.MarketPerpetualFutures:
		exec.exec = futuresExec
		exec.baseURL = f.futuresBaseURL()
	}
	return exec
}

func (f *Factory) Close() error {
	if f == nil || f.executionMarks == nil {
		return nil
	}
	return f.executionMarks.close()
}

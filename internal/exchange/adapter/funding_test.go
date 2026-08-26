package adapter

import (
	"context"
	"errors"
	"testing"

	"github.com/hushine-tech/core-service/internal/domain"
)

type factoryWithoutFundingCapabilities struct{}

func (factoryWithoutFundingCapabilities) CredentialValidator() (CredentialValidator, error) {
	return nil, CapabilityUnsupported("credential_validator")
}

func (factoryWithoutFundingCapabilities) PortfolioSnapshotReader() (PortfolioSnapshotReader, error) {
	return nil, CapabilityUnsupported("portfolio_snapshot_reader")
}

func (factoryWithoutFundingCapabilities) SymbolRulesReader() (SymbolRulesReader, error) {
	return nil, CapabilityUnsupported("symbol_rules_reader")
}

func (factoryWithoutFundingCapabilities) OrderExecutor() (OrderExecutor, error) {
	return nil, CapabilityUnsupported("order_executor")
}

func (factoryWithoutFundingCapabilities) OrderCapabilityProvider() (OrderCapabilityProvider, error) {
	return nil, CapabilityUnsupported("order_capability_provider")
}

func (factoryWithoutFundingCapabilities) OrderStateReader() (OrderStateReader, error) {
	return nil, CapabilityUnsupported("order_state_reader")
}

func (factoryWithoutFundingCapabilities) OrderCanceller() (OrderCanceller, error) {
	return nil, CapabilityUnsupported("order_canceller")
}

type fundingFactoryCallRecorder struct {
	testFactory
	calls int
}

func (f *fundingFactoryCallRecorder) IncomeHistoryReader() (IncomeHistoryReader, error) {
	f.calls++
	return f.testFactory.IncomeHistoryReader()
}

func (f *fundingFactoryCallRecorder) FundingSettlementCalculator() (FundingSettlementCalculator, error) {
	f.calls++
	return f.testFactory.FundingSettlementCalculator()
}

func (f *fundingFactoryCallRecorder) FundingFactReader() (FundingFactReader, error) {
	f.calls++
	return f.testFactory.FundingFactReader()
}

func TestRegistryFundingCapabilitiesAreBoundByRoute(t *testing.T) {
	implementation := ImplementationRoute{
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
	}
	bound := implementation.Bind(101)
	wrongRoute := implementation.Bind(202)

	tests := []struct {
		name string
		run  func(*Registry, *fundingCapabilityRecorder) error
		got  func(*fundingCapabilityRecorder) Route
	}{
		{
			name: "income history reader",
			run: func(registry *Registry, recorder *fundingCapabilityRecorder) error {
				reader, err := registry.IncomeHistoryReader(bound)
				if err != nil {
					return err
				}
				_, err = reader.ListIncome(context.Background(), IncomeHistoryRequest{Route: wrongRoute})
				return err
			},
			got: func(recorder *fundingCapabilityRecorder) Route { return recorder.incomeRequests[0].Route },
		},
		{
			name: "funding fact reader",
			run: func(registry *Registry, recorder *fundingCapabilityRecorder) error {
				reader, err := registry.FundingFactReader(bound)
				if err != nil {
					return err
				}
				_, err = reader.ReadFundingFact(context.Background(), FundingFactRequest{Route: wrongRoute})
				return err
			},
			got: func(recorder *fundingCapabilityRecorder) Route { return recorder.factRequests[0].Route },
		},
		{
			name: "funding settlement calculator",
			run: func(registry *Registry, recorder *fundingCapabilityRecorder) error {
				calculator, err := registry.FundingSettlementCalculator(bound)
				if err != nil {
					return err
				}
				_, err = calculator.CalculateFundingSettlement(context.Background(), FundingSettlementRequest{Route: wrongRoute})
				return err
			},
			got: func(recorder *fundingCapabilityRecorder) Route { return recorder.settlementRequest[0].Route },
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			recorder := &fundingCapabilityRecorder{}
			registry := NewRegistry()
			registry.Register(implementation, testFactory{incomeHistoryReader: recorder, fundingFactReader: recorder, fundingCalculator: recorder})

			if err := tc.run(registry, recorder); err != nil {
				t.Fatalf("bound capability call error = %v", err)
			}
			if got := tc.got(recorder); got != bound {
				t.Fatalf("implementation route = %+v, want registry-bound route %+v", got, bound)
			}
		})
	}
}

func TestRegistryRejectsFundingCapabilityForSpot(t *testing.T) {
	implementation := ImplementationRoute{
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
	}
	registry := NewRegistry()
	factory := &fundingFactoryCallRecorder{testFactory: testFactory{incomeHistoryReader: &fundingCapabilityRecorder{}, fundingCalculator: &fundingCapabilityRecorder{}}}
	factory.testFactory.fundingFactReader = &fundingCapabilityRecorder{}
	registry.Register(implementation, factory)

	tests := []struct {
		name string
		get  func(*Registry, Route) error
	}{
		{
			name: "income history reader",
			get: func(registry *Registry, route Route) error {
				_, err := registry.IncomeHistoryReader(route)
				return err
			},
		},
		{
			name: "funding fact reader",
			get: func(registry *Registry, route Route) error {
				_, err := registry.FundingFactReader(route)
				return err
			},
		},
		{
			name: "funding settlement calculator",
			get: func(registry *Registry, route Route) error {
				_, err := registry.FundingSettlementCalculator(route)
				return err
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.get(registry, implementation.Bind(101)); !errors.Is(err, ErrCapabilityUnsupported) {
				t.Fatalf("error = %v, want typed capability unsupported", err)
			}
			if factory.calls != 0 {
				t.Fatalf("spot request invoked funding factory %d times", factory.calls)
			}
		})
	}
}

func TestRegistryKeepsOKXFundingFailClosed(t *testing.T) {
	implementation := ImplementationRoute{
		Exchange: domain.ExchangeOKX, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
	}
	registry := NewRegistry()
	registry.Register(implementation, factoryWithoutFundingCapabilities{})

	tests := []struct {
		name string
		get  func(*Registry, Route) error
	}{
		{
			name: "income history reader",
			get: func(registry *Registry, route Route) error {
				_, err := registry.IncomeHistoryReader(route)
				return err
			},
		},
		{
			name: "funding fact reader",
			get: func(registry *Registry, route Route) error {
				_, err := registry.FundingFactReader(route)
				return err
			},
		},
		{
			name: "funding settlement calculator",
			get: func(registry *Registry, route Route) error {
				_, err := registry.FundingSettlementCalculator(route)
				return err
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.get(registry, implementation.Bind(101)); !errors.Is(err, ErrCapabilityUnsupported) {
				t.Fatalf("error = %v, want typed capability unsupported", err)
			}
		})
	}
}

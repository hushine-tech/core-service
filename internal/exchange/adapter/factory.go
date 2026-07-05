package adapter

type Factory interface {
	CredentialValidator() (CredentialValidator, error)
	PortfolioSnapshotReader() (PortfolioSnapshotReader, error)
	SymbolRulesReader() (SymbolRulesReader, error)
	OrderExecutor() (OrderExecutor, error)
	OrderCapabilityProvider() (OrderCapabilityProvider, error)
	OrderStateReader() (OrderStateReader, error)
	OrderCanceller() (OrderCanceller, error)
}

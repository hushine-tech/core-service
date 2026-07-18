package spotclose

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/capability"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
)

type RouteMetaGetter interface {
	Get(context.Context, int64, int32, int32) (portfoliometa.Meta, error)
	ValidateActiveSession(context.Context, portfoliometa.Meta, int64, string) error
}

type DeclarationReader interface {
	LoadSpotRiskFactForSessionRoute(
		context.Context,
		string,
		int64, int64, int64,
		int32, int32,
		string,
	) (orderrisk.StoredSpotRiskFact, error)
}

type ProductionResolver struct {
	meta         RouteMetaGetter
	declarations DeclarationReader
	policy       *capability.Policy
}

func NewProductionResolver(meta RouteMetaGetter, declarations DeclarationReader, policy *capability.Policy) *ProductionResolver {
	if policy == nil {
		policy = capability.NewDisabledPolicy()
	}
	return &ProductionResolver{meta: meta, declarations: declarations, policy: policy}
}

func (r *ProductionResolver) ResolveSpotCloseTarget(ctx context.Context, req Request, target Target) (ResolvedTarget, error) {
	if r == nil || r.meta == nil || r.declarations == nil {
		return ResolvedTarget{}, &CloseError{Code: CodeFactsUnavailable, Message: "Spot close resolver dependencies are unavailable"}
	}
	target.Symbol = normalizeSymbol(target.Symbol)
	if target.VenueID <= 0 || target.Exchange != domain.ExchangeBinance || target.Market != domain.MarketSpot || target.Symbol == "" {
		return ResolvedTarget{}, &CloseError{Code: CodeRouteMismatch, Message: "Spot close target route is invalid"}
	}
	meta, err := r.meta.Get(ctx, req.PortfolioID, int32(target.Exchange), int32(target.Market))
	if err != nil {
		return ResolvedTarget{}, err
	}
	if meta.UserID != req.UserID || meta.PortfolioID != req.PortfolioID || meta.VenueID != target.VenueID ||
		meta.Exchange != int32(target.Exchange) || meta.Market != int32(target.Market) {
		return ResolvedTarget{}, &CloseError{Code: CodeRouteMismatch, Message: "Spot close target is not owned by this Portfolio route"}
	}
	if err := r.meta.ValidateActiveSession(ctx, meta, req.StrategyID, req.SessionID); err != nil {
		return ResolvedTarget{}, err
	}
	decision := r.policy.Check(domain.Environment(meta.Environment), capability.SpotActionClose, true)
	if !decision.Effective {
		return ResolvedTarget{}, &CloseError{Code: nonEmpty(decision.Code, CodeFactsUnavailable), Message: "Spot close capability is not enabled"}
	}
	record, err := r.declarations.LoadSpotRiskFactForSessionRoute(
		ctx, req.SessionID, req.UserID, req.PortfolioID, target.VenueID,
		int32(target.Exchange), int32(target.Market), target.Symbol,
	)
	if err != nil {
		if errors.Is(err, orderrisk.ErrSpotRiskFactNotFound) {
			return ResolvedTarget{}, &CloseError{Code: CodeTargetUndeclared, Message: "Spot close target was not declared by this Session"}
		}
		return ResolvedTarget{}, err
	}
	if !record.Facts.OrderTarget || record.SessionID != strings.TrimSpace(req.SessionID) ||
		record.UserID != req.UserID || record.PortfolioID != req.PortfolioID || record.VenueID != target.VenueID ||
		record.Exchange != int32(target.Exchange) || record.Market != int32(target.Market) ||
		!strings.EqualFold(record.Symbol, target.Symbol) {
		return ResolvedTarget{}, &CloseError{Code: CodeTargetUndeclared, Message: "Spot close target was not declared by this Session"}
	}
	credential := adapter.ParsedCredential{
		Exchange:    target.Exchange,
		Environment: domain.Environment(meta.Environment),
		Raw:         json.RawMessage(meta.CredentialJSON),
		Metadata:    map[string]string{"api_key": meta.APIKey, "api_secret": meta.APISecret},
	}
	return ResolvedTarget{
		Target: target, Environment: domain.Environment(meta.Environment), Credential: credential,
		SpotRiskSnapshotID: record.SnapshotID,
	}, nil
}

type RegistryMetadataReader struct {
	registry *adapter.Registry
}

func NewRegistryMetadataReader(registry *adapter.Registry) *RegistryMetadataReader {
	return &RegistryMetadataReader{registry: registry}
}

func (r *RegistryMetadataReader) ReadSpotSymbolRulesSnapshot(ctx context.Context, req adapter.SpotSymbolRulesSnapshotRequest) (adapter.SpotSymbolRulesSnapshot, error) {
	if r == nil || r.registry == nil {
		return adapter.SpotSymbolRulesSnapshot{}, errors.New("Spot metadata registry is unavailable")
	}
	reader, err := r.registry.SpotSymbolRulesSnapshotReader(adapter.Route{
		VenueID: req.VenueID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market,
	})
	if err != nil {
		return adapter.SpotSymbolRulesSnapshot{}, err
	}
	return reader.ReadSpotSymbolRulesSnapshot(ctx, req)
}

type RegistryAccountReader struct {
	registry *adapter.Registry
}

type BacktestWalletReader interface {
	GetVenueWalletState(context.Context, int64, int64) (domain.OnlinePortfolioInfo, error)
}

type RoutedAccountReader struct {
	remote   *RegistryAccountReader
	backtest BacktestWalletReader
}

func NewRoutedAccountReader(registry *adapter.Registry, backtest BacktestWalletReader) *RoutedAccountReader {
	return &RoutedAccountReader{remote: NewRegistryAccountReader(registry), backtest: backtest}
}

func (r *RoutedAccountReader) ReadPortfolioSnapshot(ctx context.Context, req adapter.PortfolioSnapshotRequest) (adapter.PortfolioSnapshot, error) {
	if req.Environment != domain.EnvironmentBacktest {
		if r == nil || r.remote == nil {
			return adapter.PortfolioSnapshot{}, errors.New("Spot account registry is unavailable")
		}
		return r.remote.ReadPortfolioSnapshot(ctx, req)
	}
	if r == nil || r.backtest == nil {
		return adapter.PortfolioSnapshot{}, errors.New("persisted Backtest Spot wallet reader is unavailable")
	}
	info, err := r.backtest.GetVenueWalletState(ctx, req.VenueID, req.UserID)
	if err != nil {
		return adapter.PortfolioSnapshot{}, fmt.Errorf("read persisted Backtest Spot wallet: %w", err)
	}
	if info.PortfolioID != 0 && info.PortfolioID != req.PortfolioID ||
		info.Environment != 0 && info.Environment != domain.EnvironmentBacktest {
		return adapter.PortfolioSnapshot{}, &CloseError{Code: CodeRouteMismatch, Message: "persisted Backtest Spot wallet route does not match request"}
	}
	snapshot := adapter.PortfolioSnapshot{
		UserID: req.UserID, PortfolioID: req.PortfolioID, VenueID: req.VenueID,
		Exchange: req.Exchange, Environment: req.Environment, Market: req.Market,
		TotalValue: info.TotalValue, WalletBalance: info.WalletBalance,
		AvailableBalance: info.AvailableBalance, UpdatedAt: info.UpdatedAt,
	}
	seenAssets := make(map[string]struct{}, len(info.Spot.Assets))
	for _, asset := range info.Spot.Assets {
		code := strings.ToUpper(strings.TrimSpace(asset.Asset))
		if code == "" {
			code = strings.ToUpper(strings.TrimSpace(asset.Symbol))
		}
		if code == "" {
			return adapter.PortfolioSnapshot{}, errors.New("persisted Backtest Spot wallet contains an empty asset")
		}
		if _, duplicate := seenAssets[code]; duplicate {
			return adapter.PortfolioSnapshot{}, fmt.Errorf("persisted Backtest Spot wallet repeats asset %s", code)
		}
		seenAssets[code] = struct{}{}
		freeValue := asset.Free
		if freeValue == 0 && asset.Qty != 0 {
			freeValue = asset.Qty
		}
		free := strings.TrimSpace(asset.FreeDecimal)
		if free == "" {
			free = strconv.FormatFloat(freeValue, 'f', -1, 64)
		}
		locked := strings.TrimSpace(asset.LockedDecimal)
		if locked == "" {
			locked = strconv.FormatFloat(asset.Locked, 'f', -1, 64)
		}
		freeRat, freeErr := parseUnsignedDecimal(free)
		lockedRat, lockedErr := parseUnsignedDecimal(locked)
		if freeErr != nil || lockedErr != nil {
			return adapter.PortfolioSnapshot{}, fmt.Errorf("persisted Backtest Spot wallet has invalid %s decimals", code)
		}
		walletRat := new(big.Rat).Add(freeRat, lockedRat)
		walletDecimal, walletErr := finiteDecimalText(walletRat)
		if walletErr != nil {
			return adapter.PortfolioSnapshot{}, fmt.Errorf("persisted Backtest Spot wallet has invalid %s total: %w", code, walletErr)
		}
		freeValue, _ = freeRat.Float64()
		lockedValue, _ := lockedRat.Float64()
		walletValue, _ := walletRat.Float64()
		valueUSDT := 0.0
		if code == "USDT" {
			valueUSDT = walletValue
		} else if asset.Price != nil {
			valueUSDT = walletValue * *asset.Price
		}
		snapshot.Balances = append(snapshot.Balances, adapter.BalanceEntry{
			Asset: code, WalletBalance: walletValue,
			AvailableBalance: freeValue, Locked: lockedValue, ValueUSDT: valueUSDT,
			AvailableDecimal: free, LockedDecimal: locked, WalletDecimal: walletDecimal,
		})
	}
	return snapshot, nil
}

func NewRegistryAccountReader(registry *adapter.Registry) *RegistryAccountReader {
	return &RegistryAccountReader{registry: registry}
}

func (r *RegistryAccountReader) ReadPortfolioSnapshot(ctx context.Context, req adapter.PortfolioSnapshotRequest) (adapter.PortfolioSnapshot, error) {
	if r == nil || r.registry == nil {
		return adapter.PortfolioSnapshot{}, errors.New("Spot account registry is unavailable")
	}
	reader, err := r.registry.PortfolioSnapshotReader(adapter.Route{
		VenueID: req.VenueID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market,
	})
	if err != nil {
		return adapter.PortfolioSnapshot{}, err
	}
	return reader.ReadPortfolioSnapshot(ctx, req)
}

type DurableOrderStateReader interface {
	ReadOrderState(context.Context, adapter.Route, string, string) (adapter.OrderState, error)
}

type RepositoryTerminalWaiter struct {
	reader       DurableOrderStateReader
	pollInterval time.Duration
}

func NewRepositoryTerminalWaiter(reader DurableOrderStateReader, pollInterval time.Duration) *RepositoryTerminalWaiter {
	if pollInterval <= 0 {
		pollInterval = 250 * time.Millisecond
	}
	return &RepositoryTerminalWaiter{reader: reader, pollInterval: pollInterval}
}

func (w *RepositoryTerminalWaiter) WaitTerminal(ctx context.Context, route adapter.Route, symbol, exchangeOrderID string) (adapter.OrderState, error) {
	if w == nil || w.reader == nil {
		return adapter.OrderState{}, errors.New("durable terminal order reader is unavailable")
	}
	ticker := time.NewTicker(w.pollInterval)
	defer ticker.Stop()
	for {
		state, err := w.reader.ReadOrderState(ctx, route, normalizeSymbol(symbol), strings.TrimSpace(exchangeOrderID))
		if err == nil {
			switch strings.ToUpper(strings.TrimSpace(state.Status)) {
			case "FILLED", "CANCELED", "EXPIRED", "REJECTED":
				return state, nil
			}
		} else if !errors.Is(err, ErrOperationNotFound) {
			return adapter.OrderState{}, fmt.Errorf("read durable Spot close order: %w", err)
		}
		select {
		case <-ctx.Done():
			return adapter.OrderState{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

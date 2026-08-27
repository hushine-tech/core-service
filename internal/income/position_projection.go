package income

import (
	"context"
	"fmt"
	"math/big"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
)

type ProjectionSeed struct {
	SessionID    string
	VenueID      int64
	SnapshotAt   time.Time
	PositionMode string
	MarginMode   string
	Positions    []domain.FuturesPosition
	Fills        []lifecycle.Event
}

type projectionRoute struct {
	sessionID string
	venueID   int64
}

type projectionLegKey struct {
	symbol       string
	positionSide string
	marginMode   string
}

type projectionState struct {
	snapshotAt   time.Time
	positionMode string
	marginMode   string
	base         map[projectionLegKey]*big.Rat
	fills        map[string]lifecycle.Event
}

type PositionProjector struct {
	mu     sync.RWMutex
	states map[projectionRoute]*projectionState
}

type ProjectionSnapshotReader interface {
	FundingProjectionSnapshot(context.Context, ReconciliationCandidate) (domain.OnlinePortfolioInfo, error)
}

type ProjectionLifecycleReader interface {
	ListLifecycleEvents(context.Context, string, int64, int) ([]lifecycle.Event, error)
}

type PositionProjectionRecovery struct {
	projector *PositionProjector
	snapshots ProjectionSnapshotReader
	fills     ProjectionLifecycleReader
}

func NewPositionProjectionRecovery(projector *PositionProjector, snapshots ProjectionSnapshotReader, fills ProjectionLifecycleReader) *PositionProjectionRecovery {
	return &PositionProjectionRecovery{projector: projector, snapshots: snapshots, fills: fills}
}

func (r *PositionProjectionRecovery) RecoverFundingProjection(ctx context.Context, candidate ReconciliationCandidate) error {
	if r == nil || r.projector == nil || r.snapshots == nil || r.fills == nil {
		return fmt.Errorf("Funding position projection recovery is not configured")
	}
	snapshot, err := r.snapshots.FundingProjectionSnapshot(ctx, candidate)
	if err != nil {
		return fmt.Errorf("read canonical Session start snapshot for Funding projection: %w", err)
	}
	positionMode := incomePositionMode(candidate.PositionMode)
	marginMode := incomeMarginMode(candidate.MarginMode)
	if positionMode == "" || marginMode == "" {
		return fmt.Errorf("invalid Funding projection Venue modes")
	}
	positions := make([]domain.FuturesPosition, 0, len(snapshot.Futures.Positions))
	for _, position := range snapshot.Futures.Positions {
		if position.VenueID <= 0 {
			return fmt.Errorf("Funding projection position %s has no canonical Venue attribution", position.Symbol)
		}
		if position.VenueID == candidate.Route.VenueID {
			positions = append(positions, position)
		}
	}
	events := make([]lifecycle.Event, 0)
	after := int64(0)
	for {
		page, err := r.fills.ListLifecycleEvents(ctx, candidate.SessionID, after, 500)
		if err != nil {
			return fmt.Errorf("list exact lifecycle fills for Funding projection: %w", err)
		}
		for _, event := range page {
			if event.EventID > after {
				after = event.EventID
			}
			if event.VenueID != candidate.Route.VenueID || strings.TrimSpace(event.ExchangeTradeID) == "" ||
				strings.TrimSpace(event.FillDelta.QtyDecimal) == "" {
				continue
			}
			events = append(events, event)
		}
		if len(page) < 500 {
			break
		}
	}
	return r.projector.Recover(ctx, ProjectionSeed{
		SessionID: candidate.SessionID, VenueID: candidate.Route.VenueID, SnapshotAt: snapshot.UpdatedAt,
		PositionMode: positionMode, MarginMode: marginMode, Positions: positions, Fills: events,
	})
}

func incomeMarginMode(mode int16) string {
	switch domain.MarginMode(mode) {
	case domain.MarginModeCross:
		return "cross"
	case domain.MarginModeIsolated:
		return "isolated"
	default:
		return ""
	}
}

func NewPositionProjector() *PositionProjector {
	return &PositionProjector{states: make(map[projectionRoute]*projectionState)}
}

func (p *PositionProjector) Recover(ctx context.Context, seed ProjectionSeed) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	mode, err := normalizeProjectionPositionMode(seed.PositionMode)
	if err != nil {
		return err
	}
	margin, err := normalizeProjectionMarginMode(seed.MarginMode)
	if err != nil {
		return err
	}
	if strings.TrimSpace(seed.SessionID) == "" || seed.VenueID <= 0 || seed.SnapshotAt.IsZero() {
		return fmt.Errorf("projection seed requires Session, Venue, and snapshot time")
	}
	state := &projectionState{
		snapshotAt: seed.SnapshotAt.UTC(), positionMode: mode, marginMode: margin,
		base: make(map[projectionLegKey]*big.Rat), fills: make(map[string]lifecycle.Event),
	}
	for _, position := range seed.Positions {
		if strings.TrimSpace(position.SignedQtyDecimal) == "" {
			return fmt.Errorf("position %s has no exact signed quantity", position.Symbol)
		}
		key, quantity, err := projectionPosition(position.Symbol, position.PositionSide, firstProjectionValue(position.MarginMode, position.MarginType, margin), position.SignedQtyDecimal, mode)
		if err != nil {
			return err
		}
		if _, duplicate := state.base[key]; duplicate {
			return fmt.Errorf("duplicate projected position leg %s/%s/%s", key.symbol, key.positionSide, key.marginMode)
		}
		state.base[key] = quantity
	}
	for _, fill := range seed.Fills {
		if fill.OccurredAt.After(seed.SnapshotAt) {
			if err := state.addFill(fill); err != nil {
				return err
			}
		}
	}
	if _, err := state.quantitiesAt(maxProjectionTime(seed.Fills, seed.SnapshotAt)); err != nil {
		return err
	}
	p.mu.Lock()
	p.states[projectionRoute{sessionID: strings.TrimSpace(seed.SessionID), venueID: seed.VenueID}] = state
	p.mu.Unlock()
	return nil
}

func (p *PositionProjector) ApplyFill(ctx context.Context, sessionID string, venueID int64, fill lifecycle.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	state, err := p.state(sessionID, venueID)
	if err != nil {
		return err
	}
	if !fill.OccurredAt.After(state.snapshotAt) {
		return nil
	}
	if err := state.addFill(fill); err != nil {
		return err
	}
	_, err = state.quantitiesAt(fill.OccurredAt)
	return err
}

func (p *PositionProjector) ApplyAccountEvent(ctx context.Context, sessionID string, venueID int64, event adapter.UserDataEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if event.Kind != adapter.UserDataEventAccountUpdate || event.Account == nil {
		return fmt.Errorf("projection requires a canonical Account event")
	}
	at := event.TransactionTime
	if at.IsZero() {
		at = event.EventTime
	}
	if at.IsZero() {
		return fmt.Errorf("Account projection checkpoint time is required")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	state, err := p.state(sessionID, venueID)
	if err != nil {
		return err
	}
	if at.Before(state.snapshotAt) {
		return fmt.Errorf("out-of-order Account checkpoint")
	}
	next, err := state.quantitiesAt(at)
	if err != nil {
		return err
	}
	seen := make(map[projectionLegKey]struct{}, len(event.Account.Positions))
	for _, position := range event.Account.Positions {
		key, quantity, err := projectionPosition(position.Symbol, position.PositionSide, position.MarginMode, position.SignedQtyDecimal, state.positionMode)
		if err != nil {
			return err
		}
		if _, duplicate := seen[key]; duplicate {
			return fmt.Errorf("duplicate Account position leg")
		}
		seen[key] = struct{}{}
		next[key] = quantity
	}
	state.base = next
	state.snapshotAt = at.UTC()
	for id, fill := range state.fills {
		if !fill.OccurredAt.After(at) {
			delete(state.fills, id)
		}
	}
	return nil
}

func (p *PositionProjector) LegsAt(ctx context.Context, sessionID string, venueID int64, symbol string, occurredAt time.Time) ([]adapter.FundingPositionLeg, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	state, err := p.state(sessionID, venueID)
	if err != nil {
		return nil, err
	}
	quantities, err := state.quantitiesAt(occurredAt)
	if err != nil {
		return nil, err
	}
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	legs := make([]adapter.FundingPositionLeg, 0)
	sides := make(map[string]string)
	for key, quantity := range quantities {
		if key.symbol != symbol {
			continue
		}
		if previousMargin, exists := sides[key.positionSide]; exists && previousMargin != key.marginMode {
			return nil, fmt.Errorf("ambiguous projected margin attribution for %s/%s", symbol, key.positionSide)
		}
		sides[key.positionSide] = key.marginMode
		legs = append(legs, adapter.FundingPositionLeg{
			Symbol: key.symbol, PositionSide: key.positionSide, MarginMode: key.marginMode,
			SignedQtyDecimal: formatProjectionDecimal(quantity),
		})
	}
	if len(legs) == 0 {
		return nil, fmt.Errorf("no projected position facts for %s", symbol)
	}
	sort.Slice(legs, func(i, j int) bool {
		if legs[i].Symbol != legs[j].Symbol {
			return legs[i].Symbol < legs[j].Symbol
		}
		if legs[i].PositionSide != legs[j].PositionSide {
			return legs[i].PositionSide < legs[j].PositionSide
		}
		return legs[i].MarginMode < legs[j].MarginMode
	})
	return legs, nil
}

func (p *PositionProjector) SymbolsAt(ctx context.Context, sessionID string, venueID int64, occurredAt time.Time) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	state, err := p.state(sessionID, venueID)
	if err != nil {
		return nil, err
	}
	quantities, err := state.quantitiesAt(occurredAt)
	if err != nil {
		return nil, err
	}
	set := make(map[string]struct{})
	for key, quantity := range quantities {
		if quantity.Sign() != 0 {
			set[key.symbol] = struct{}{}
		}
	}
	symbols := make([]string, 0, len(set))
	for symbol := range set {
		symbols = append(symbols, symbol)
	}
	sort.Strings(symbols)
	return symbols, nil
}

func (p *PositionProjector) state(sessionID string, venueID int64) (*projectionState, error) {
	state := p.states[projectionRoute{sessionID: strings.TrimSpace(sessionID), venueID: venueID}]
	if state == nil {
		return nil, fmt.Errorf("position projection is not initialized")
	}
	return state, nil
}

func (s *projectionState) addFill(fill lifecycle.Event) error {
	tradeID := strings.TrimSpace(firstProjectionValue(fill.ExchangeTradeID, fill.FillDelta.ExchangeTradeID))
	if tradeID == "" || fill.OccurredAt.IsZero() || strings.TrimSpace(fill.FillDelta.QtyDecimal) == "" {
		return fmt.Errorf("exact fill identity, quantity, and occurrence time are required")
	}
	identity := projectionFillIdentity(fill)
	if _, duplicate := s.fills[identity]; duplicate {
		return nil
	}
	if _, err := parseProjectionDecimal(fill.FillDelta.QtyDecimal, false); err != nil {
		return err
	}
	s.fills[identity] = fill
	return nil
}

func projectionFillIdentity(fill lifecycle.Event) string {
	return fmt.Sprintf("%d:%d:%d:%s:%s:%s",
		fill.VenueID,
		fill.Exchange,
		fill.Market,
		strings.ToUpper(strings.TrimSpace(fill.FillDelta.Symbol)),
		strings.TrimSpace(firstProjectionValue(fill.ExchangeOrderID, fill.FillDelta.ExchangeOrderID)),
		strings.TrimSpace(firstProjectionValue(fill.ExchangeTradeID, fill.FillDelta.ExchangeTradeID)),
	)
}

func (s *projectionState) quantitiesAt(at time.Time) (map[projectionLegKey]*big.Rat, error) {
	if at.IsZero() || at.Before(s.snapshotAt) {
		return nil, fmt.Errorf("projection time precedes exact checkpoint")
	}
	quantities := make(map[projectionLegKey]*big.Rat, len(s.base))
	for key, value := range s.base {
		quantities[key] = new(big.Rat).Set(value)
	}
	fills := make([]lifecycle.Event, 0, len(s.fills))
	for _, fill := range s.fills {
		if !fill.OccurredAt.After(at) {
			fills = append(fills, fill)
		}
	}
	sort.Slice(fills, func(i, j int) bool {
		if !fills[i].OccurredAt.Equal(fills[j].OccurredAt) {
			return fills[i].OccurredAt.Before(fills[j].OccurredAt)
		}
		return projectionFillIdentity(fills[i]) < projectionFillIdentity(fills[j])
	})
	for _, fill := range fills {
		if err := s.applyFill(quantities, fill); err != nil {
			return nil, err
		}
	}
	return quantities, nil
}

func (s *projectionState) applyFill(quantities map[projectionLegKey]*big.Rat, fill lifecycle.Event) error {
	symbol := strings.ToUpper(strings.TrimSpace(fill.FillDelta.Symbol))
	positionSide, err := projectionPositionSideFromCode(fill.PositionSide, s.positionMode)
	if err != nil || symbol == "" {
		return fmt.Errorf("fill has invalid projection route facts")
	}
	candidates := make([]projectionLegKey, 0, 1)
	for key := range quantities {
		if key.symbol == symbol && key.positionSide == positionSide {
			candidates = append(candidates, key)
		}
	}
	if len(candidates) > 1 {
		return fmt.Errorf("ambiguous fill margin attribution")
	}
	key := projectionLegKey{symbol: symbol, positionSide: positionSide, marginMode: s.marginMode}
	if len(candidates) == 1 {
		key = candidates[0]
	}
	quantity, err := parseProjectionDecimal(fill.FillDelta.QtyDecimal, false)
	if err != nil || quantity.Sign() < 0 {
		return fmt.Errorf("invalid exact fill quantity")
	}
	switch strings.ToUpper(strings.TrimSpace(fill.Side)) {
	case "BUY":
	case "SELL":
		quantity.Neg(quantity)
	default:
		return fmt.Errorf("invalid fill side")
	}
	current := quantities[key]
	if current == nil {
		current = new(big.Rat)
	}
	next := new(big.Rat).Add(current, quantity)
	if s.positionMode == "HEDGE" && ((positionSide == "LONG" && next.Sign() < 0) || (positionSide == "SHORT" && next.Sign() > 0)) {
		return fmt.Errorf("fill crosses Hedge leg sign")
	}
	quantities[key] = next
	return nil
}

func projectionPosition(symbol, side, margin, exact, mode string) (projectionLegKey, *big.Rat, error) {
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	side = strings.ToUpper(strings.TrimSpace(side))
	margin, err := normalizeProjectionMarginMode(margin)
	if err != nil || symbol == "" {
		return projectionLegKey{}, nil, fmt.Errorf("invalid position route facts")
	}
	if mode == "ONE_WAY" && side != "BOTH" || mode == "HEDGE" && side != "LONG" && side != "SHORT" {
		return projectionLegKey{}, nil, fmt.Errorf("position side does not match mode")
	}
	quantity, err := parseProjectionDecimal(exact, true)
	if err != nil {
		return projectionLegKey{}, nil, err
	}
	if mode == "HEDGE" && ((side == "LONG" && quantity.Sign() < 0) || (side == "SHORT" && quantity.Sign() > 0)) {
		return projectionLegKey{}, nil, fmt.Errorf("position quantity sign does not match Hedge side")
	}
	return projectionLegKey{symbol: symbol, positionSide: side, marginMode: margin}, quantity, nil
}

func parseProjectionDecimal(raw string, signed bool) (*big.Rat, error) {
	if raw == "" || strings.TrimSpace(raw) != raw || strings.HasPrefix(raw, "+") || !signed && strings.HasPrefix(raw, "-") {
		return nil, fmt.Errorf("invalid exact decimal %q", raw)
	}
	text := raw
	if strings.HasPrefix(text, "-") {
		text = text[1:]
	}
	parts := strings.Split(text, ".")
	if len(parts) > 2 || parts[0] == "" || len(parts) == 2 && (parts[1] == "" || len(parts[1]) > 18) {
		return nil, fmt.Errorf("invalid exact decimal %q", raw)
	}
	integerDigits := strings.TrimLeft(parts[0], "0")
	if len(integerDigits) > 20 {
		return nil, fmt.Errorf("exact decimal is outside numeric(38,18)")
	}
	for _, part := range parts {
		for _, char := range part {
			if char < '0' || char > '9' {
				return nil, fmt.Errorf("invalid exact decimal %q", raw)
			}
		}
	}
	value, ok := new(big.Rat).SetString(raw)
	if !ok {
		return nil, fmt.Errorf("invalid exact decimal %q", raw)
	}
	return value, nil
}

func formatProjectionDecimal(value *big.Rat) string {
	text := value.FloatString(18)
	text = strings.TrimRight(strings.TrimRight(text, "0"), ".")
	if text == "" || text == "-0" {
		return "0"
	}
	return text
}

func normalizeProjectionPositionMode(raw string) (string, error) {
	mode := strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(raw), "-", "_"))
	switch mode {
	case "ONE_WAY", "HEDGE":
		return mode, nil
	default:
		return "", fmt.Errorf("unsupported position mode %q", raw)
	}
}

func normalizeProjectionMarginMode(raw string) (string, error) {
	mode := strings.ToLower(strings.TrimSpace(raw))
	if mode != "cross" && mode != "isolated" {
		return "", fmt.Errorf("unsupported margin mode %q", raw)
	}
	return mode, nil
}

func projectionPositionSideFromCode(code portfoliov1.FuturesPositionSide, mode string) (string, error) {
	switch code {
	case portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_BOTH:
		if mode == "ONE_WAY" {
			return "BOTH", nil
		}
	case portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_LONG:
		if mode == "HEDGE" {
			return "LONG", nil
		}
	case portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_SHORT:
		if mode == "HEDGE" {
			return "SHORT", nil
		}
	}
	return "", fmt.Errorf("position side does not match mode")
}

func firstProjectionValue(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func maxProjectionTime(fills []lifecycle.Event, fallback time.Time) time.Time {
	maximum := fallback
	for _, fill := range fills {
		if fill.OccurredAt.After(maximum) {
			maximum = fill.OccurredAt
		}
	}
	return maximum
}

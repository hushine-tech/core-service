package income

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

type EntryStatus string

const (
	EntryPendingActual EntryStatus = "pending_actual"
	EntryConfirmed     EntryStatus = "confirmed"
	EntryCalculated    EntryStatus = "calculated"
)

type Source string

const (
	SourceExchange Source = "exchange"
	SourceBacktest Source = "backtest"
)

type Entry struct {
	IncomeEntryID              int64
	SessionID                  string
	VenueID                    int64
	IncomeType                 string
	Source                     Source
	ExternalTransactionID      string
	SettlementKey              string
	Symbol                     string
	Asset                      string
	OccurredAt                 time.Time
	CalculatedAmountDecimal    string
	ExchangeAmountDecimal      *string
	AppliedAmountDecimal       string
	ReconciliationDeltaDecimal string
	CalculationDetails         json.RawMessage
	RawPayload                 json.RawMessage
	Status                     EntryStatus
	CreatedAt                  time.Time
	UpdatedAt                  time.Time
}

type WalletApplicationLeg struct {
	Symbol        string
	PositionSide  string
	MarginMode    string
	AmountDecimal string
}

type ApplyRequest struct {
	Entry      Entry
	WalletLegs []WalletApplicationLeg
	UserID     int64
	Route      adapter.Route
}

type ApplyOutcome struct {
	Created      bool
	Transitioned bool
	Applied      bool
}

type SessionVenue struct {
	SessionID    string
	VenueID      int64
	PortfolioID  int64
	UserID       int64
	StrategyID   int64
	Exchange     int16
	Market       int16
	Environment  int16
	MarginMode   int16
	PositionMode int16
	StartedAt    time.Time
	CompletedAt  *time.Time
}

type ReconciliationCandidate struct {
	SessionID             string
	PortfolioID           int64
	UserID                int64
	Route                 adapter.Route
	MarginMode            int16
	PositionMode          int16
	StartedAt             time.Time
	CompletedAt           *time.Time
	PendingCount          int
	PendingSettlementKeys []string
}

type IncomeConfirmation struct {
	Entry           Entry
	Outcome         ApplyOutcome
	NextFundingTime *time.Time
}

var ErrOffline = errors.New("Income occurred while Venue was offline")

type OfflineError struct {
	VenueID    int64
	OccurredAt time.Time
}

func (e *OfflineError) Error() string {
	return fmt.Sprintf("%s: venue_id=%d occurred_at=%s", ErrOffline, e.VenueID, e.OccurredAt.UTC().Format(time.RFC3339Nano))
}

func (e *OfflineError) Unwrap() error { return ErrOffline }

var ErrIntegrity = errors.New("Income Session ownership integrity failure")

type IntegrityError struct {
	VenueID    int64
	OccurredAt time.Time
	Matches    int
}

func (e *IntegrityError) Error() string {
	return fmt.Sprintf("%s: venue_id=%d occurred_at=%s matches=%d", ErrIntegrity, e.VenueID, e.OccurredAt.UTC().Format(time.RFC3339Nano), e.Matches)
}

func (e *IntegrityError) Unwrap() error { return ErrIntegrity }

var ErrKeyConflict = errors.New("Income identity keys resolve to different entries")

type KeyConflictError struct {
	ExternalIncomeEntryID   int64
	SettlementIncomeEntryID int64
}

func (e *KeyConflictError) Error() string {
	return fmt.Sprintf("%s: external_income_entry_id=%d settlement_income_entry_id=%d",
		ErrKeyConflict, e.ExternalIncomeEntryID, e.SettlementIncomeEntryID)
}

func (e *KeyConflictError) Unwrap() error { return ErrKeyConflict }

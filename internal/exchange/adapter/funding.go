package adapter

import (
	"context"
	"encoding/json"
	"time"
)

type UserDataEventKind string

const (
	UserDataEventOrderUpdate   UserDataEventKind = "order_update"
	UserDataEventAccountUpdate UserDataEventKind = "account_update"
)

type UserDataEvent struct {
	Kind            UserDataEventKind
	EventTime       time.Time
	TransactionTime time.Time
	Order           *UserDataOrderEvent
	Account         *UserDataAccountEvent
}

type UserDataAccountEvent struct {
	Reason     string
	Balances   []AccountBalanceChange
	Positions  []AccountPositionChange
	RawPayload json.RawMessage
}

type AccountBalanceChange struct {
	Asset                     string
	WalletBalanceDecimal      string
	CrossWalletBalanceDecimal string
	BalanceChangeDecimal      string
}

type AccountPositionChange struct {
	Symbol                        string
	PositionSide                  string
	MarginMode                    string
	SignedQtyDecimal              string
	EntryPriceDecimal             string
	BreakEvenPriceDecimal         string
	AccumulatedRealizedPnlDecimal string
	UnrealizedPnlDecimal          string
	IsolatedWalletDecimal         string
}

type IncomeHistoryRequest struct {
	Route      Route
	Credential ParsedCredential
	IncomeType string
	StartTime  time.Time
	EndTime    time.Time
	Page       int
	Limit      int
}

type IncomeRecord struct {
	ExternalTransactionID string
	IncomeType            string
	Symbol                string
	Asset                 string
	SignedAmountDecimal   string
	OccurredAt            time.Time
	RawPayload            json.RawMessage
}

type IncomeHistoryPage struct {
	Records []IncomeRecord
	Page    int
	HasMore bool
}

type FundingFactRequest struct {
	Route       Route
	Symbol      string
	FundingTime time.Time
}

type FundingFact struct {
	Symbol             string
	FundingTime        time.Time
	FundingRateDecimal string
	MarkPriceDecimal   string
	SettlementAsset    string
	NextFundingTime    *time.Time
}

type FundingPositionLeg struct {
	Symbol           string
	PositionSide     string
	MarginMode       string
	SignedQtyDecimal string
}

type FundingSettlementRequest struct {
	Route               Route
	FundingTime         time.Time
	FundingRateDecimal  string
	MarkPriceDecimal    string
	SettlementAsset     string
	PositionMode        string
	PositionLegs        []FundingPositionLeg
	ActualAmountDecimal *string
}

type FundingSettlementLeg struct {
	Symbol                  string
	PositionSide            string
	MarginMode              string
	SignedQtyDecimal        string
	CalculatedAmountDecimal string
	AppliedAmountDecimal    string
}

type FundingSettlementResult struct {
	Legs                       []FundingSettlementLeg
	CalculatedAmountDecimal    string
	AppliedAmountDecimal       string
	ReconciliationDeltaDecimal string
	CalculatorVersion          string
}

type IncomeHistoryReader interface {
	ListIncome(context.Context, IncomeHistoryRequest) (IncomeHistoryPage, error)
}

type FundingFactReader interface {
	ReadFundingFact(context.Context, FundingFactRequest) (FundingFact, error)
}

type FundingSettlementCalculator interface {
	CalculateFundingSettlement(context.Context, FundingSettlementRequest) (FundingSettlementResult, error)
}

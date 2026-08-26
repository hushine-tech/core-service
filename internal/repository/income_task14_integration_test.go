//go:build integration

package repository

import (
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/income"
)

func TestFundingIncomeDurableIdempotencyAndWalletAttribution(t *testing.T) {
	for _, tc := range []struct {
		name       string
		marginMode domain.MarginMode
		margin     string
	}{
		{name: "Cross Hedge", marginMode: domain.MarginModeCross, margin: "cross"},
		{name: "Isolated Hedge", marginMode: domain.MarginModeIsolated, margin: "isolated"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newIncomeTestFixture(t, tc.marginMode, true)
			exchangeAmount := "-1.50000001"
			details := json.RawMessage(`[{"symbol":"BTCUSDT","position_side":"LONG","margin_mode":"` + tc.margin + `","signed_qty_decimal":"0.5","funding_rate_decimal":"0.0001","mark_price_decimal":"50000","calculated_amount_decimal":"-2.5","applied_amount_decimal":"-2.50000001","calculator_version":"binance-usdm-linear-v1"},{"symbol":"BTCUSDT","position_side":"SHORT","margin_mode":"` + tc.margin + `","signed_qty_decimal":"-0.2","funding_rate_decimal":"0.0001","mark_price_decimal":"50000","calculated_amount_decimal":"1","applied_amount_decimal":"1","calculator_version":"binance-usdm-linear-v1"}]`)
			request := income.ApplyRequest{
				Entry: income.Entry{
					SessionID: f.sessionID, VenueID: f.venueID, IncomeType: "FUNDING_FEE", Source: income.SourceExchange,
					ExternalTransactionID: "task14-durable-tran", SettlementKey: "task14-durable-settlement",
					Symbol: "BTCUSDT", Asset: "USDT", OccurredAt: f.startedAt.Add(time.Minute),
					CalculatedAmountDecimal: "-1.5", ExchangeAmountDecimal: &exchangeAmount,
					AppliedAmountDecimal: "-1.50000001", ReconciliationDeltaDecimal: "-0.00000001",
					CalculationDetails: details, RawPayload: json.RawMessage(`{"tranId":"task14-durable-tran"}`), Status: income.EntryConfirmed,
				},
				WalletLegs: []income.WalletApplicationLeg{
					{Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: tc.margin, AmountDecimal: "-2.50000001"},
					{Symbol: "BTCUSDT", PositionSide: "SHORT", MarginMode: tc.margin, AmountDecimal: "1"},
				},
			}

			first, firstOutcome, err := f.repo.UpsertAndApply(f.ctx, request)
			if err != nil {
				t.Fatalf("first durable apply: %v", err)
			}
			second, secondOutcome, err := f.repo.UpsertAndApply(f.ctx, request)
			if err != nil {
				t.Fatalf("duplicate durable apply: %v", err)
			}
			replayed := request
			replayed.Entry.SettlementKey = "task14-reconnect-replay"
			third, thirdOutcome, err := f.repo.UpsertAndApply(f.ctx, replayed)
			if err != nil {
				t.Fatalf("reconnect replay durable apply: %v", err)
			}
			if first.IncomeEntryID <= 0 || second.IncomeEntryID != first.IncomeEntryID || third.IncomeEntryID != first.IncomeEntryID ||
				!firstOutcome.Applied || secondOutcome.Applied || thirdOutcome.Applied {
				t.Fatalf("durable dedupe = first:%+v/%+v second:%+v/%+v replay:%+v/%+v", first, firstOutcome, second, secondOutcome, third, thirdOutcome)
			}

			assertIncomeExactBalance(t, f, "98.499999990000000000")
			assertIncomeRowCount(t, f, 1)
			assertIncomeHistoricalSnapshotCount(t, f, 1)
			if tc.marginMode == domain.MarginModeIsolated {
				assertIncomePositionWallet(t, f, "LONG", "47.499999990000000000")
				assertIncomePositionWallet(t, f, "SHORT", "61.000000000000000000")
			}

			var calculated, exchange, applied, delta, storedDetails string
			if err := f.repo.db.QueryRowContext(f.ctx, `
				SELECT calculated_amount::numeric(38,18)::text,
				       exchange_amount::numeric(38,18)::text,
				       applied_amount::numeric(38,18)::text,
				       reconciliation_delta::numeric(38,18)::text,
				       calculation_details::text
				FROM venue_income_entries
				WHERE venue_id = $1`, f.venueID).Scan(&calculated, &exchange, &applied, &delta, &storedDetails); err != nil {
				t.Fatalf("read durable Income audit row: %v", err)
			}
			if calculated != "-1.500000000000000000" || exchange != "-1.500000010000000000" ||
				applied != "-1.500000010000000000" || delta != "-0.000000010000000000" {
				t.Fatalf("durable audit totals = %s/%s/%s/%s", calculated, exchange, applied, delta)
			}
			var wantJSON, gotJSON any
			if err := json.Unmarshal(details, &wantJSON); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal([]byte(storedDetails), &gotJSON); err != nil {
				t.Fatal(err)
			}
			if !jsonDeepEqual(wantJSON, gotJSON) {
				t.Fatalf("durable calculation audit = %s, want %s", storedDetails, details)
			}

			assertIncomeSnapshotNumber(t, f, "venue_wallet_states", "{futures,last_applied_income_entry_id}", formatTestInt64(first.IncomeEntryID))
		})
	}
}

func jsonDeepEqual(left, right any) bool {
	leftJSON, _ := json.Marshal(left)
	rightJSON, _ := json.Marshal(right)
	return string(leftJSON) == string(rightJSON)
}

func formatTestInt64(value int64) string {
	return strconv.FormatInt(value, 10)
}

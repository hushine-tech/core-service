package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/credential"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/exchange/binance"
	"github.com/hushine-tech/core-service/internal/exchange/binance/mockserver"
	"github.com/hushine-tech/core-service/internal/notification"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
	"github.com/hushine-tech/core-service/internal/repository"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// A missing GET-only preview branch would make this test fail by mutating the
// exchange or by persisting launch/Session state.
func TestPreflightStrategySessionFuturesLeverageIsReadOnlyAcrossRepeatedCalls(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{
		venueID: 22, fingerprint: "fingerprint-a",
	}})
	harness.leverage.current["BTCUSDT"] = 3
	req := strategyLeveragePreflightRequest(5, "BTCUSDT")

	for call := 0; call < 2; call++ {
		resp, err := harness.service.PreflightStrategySession(context.Background(), req)
		if err != nil {
			t.Fatalf("PreflightStrategySession call %d: %v", call+1, err)
		}
		if !resp.GetOk() {
			t.Fatalf("PreflightStrategySession call %d ok = false, issues = %+v", call+1, resp.GetIssues())
		}
		if len(resp.GetResolvedVenues()) != 1 || resp.GetResolvedVenues()[0].GetApiKey() != "" {
			t.Fatalf("PreflightStrategySession call %d exposed resolved Venue credentials: %+v", call+1, resp.GetResolvedVenues())
		}
		if len(resp.GetFuturesLeveragePreviews()) != 1 {
			t.Fatalf("PreflightStrategySession call %d previews = %+v, want one", call+1, resp.GetFuturesLeveragePreviews())
		}
		preview := resp.GetFuturesLeveragePreviews()[0]
		if preview.GetSymbol() != "BTCUSDT" || preview.GetCurrentLeverage() != 3 ||
			preview.GetEffectiveLeverage() != 5 || !preview.GetChangeRequired() ||
			preview.GetStatus() != "change_required" {
			t.Fatalf("PreflightStrategySession call %d preview = %+v", call+1, preview)
		}
	}

	getCalls, setCalls := harness.leverage.callCounts()
	if getCalls != 2 || setCalls != 0 {
		t.Fatalf("leverage calls = GET:%d SET:%d, want GET:2 SET:0", getCalls, setCalls)
	}
	begin, record, commit, fail, save := harness.repo.writeCounts()
	if begin != 0 || record != 0 || commit != 0 || fail != 0 || save != 0 {
		t.Fatalf("repository writes = Begin:%d Record:%d Commit:%d Fail:%d Save:%d, want all zero", begin, record, commit, fail, save)
	}
}

func TestPreflightStrategySessionTreatsZeroLeverageAsUnconfigured(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{
		venueID: 22, fingerprint: "fingerprint-a",
	}})

	resp, err := harness.service.PreflightStrategySession(
		context.Background(),
		strategyLeveragePreflightRequest(10, "BTCUSDT"),
	)
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	if !resp.GetOk() || len(resp.GetIssues()) != 0 || len(resp.GetFuturesLeveragePreviews()) != 1 {
		t.Fatalf("unconfigured leverage preview = %+v", resp)
	}
	preview := resp.GetFuturesLeveragePreviews()[0]
	if preview.GetCurrentLeverage() != 0 || preview.GetEffectiveLeverage() != 10 ||
		!preview.GetChangeRequired() || preview.GetStatus() != adapter.FuturesLeverageStatusChangeRequired {
		t.Fatalf("unconfigured leverage preview = %+v", preview)
	}
	if get, set := harness.leverage.callCounts(); get != 1 || set != 0 {
		t.Fatalf("unconfigured preview exchange calls = GET:%d SET:%d, want GET:1 SET:0", get, set)
	}
}

func TestPreflightStrategySessionRejectsLeverageOnNonOrderTargetWithoutExchangeCalls(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
	req := strategyLeveragePreflightRequest(5, "BTCUSDT")
	req.RequiredSymbols[0].OrderTarget = false

	resp, err := harness.service.PreflightStrategySession(context.Background(), req)
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	if resp.GetOk() || findPreflightIssue(resp.GetIssues(), "INVALID_LEVERAGE_TARGET") == nil {
		t.Fatalf("invalid preview response = %+v", resp)
	}
	if get, set := harness.leverage.callCounts(); get != 0 || set != 0 {
		t.Fatalf("invalid preview exchange calls = GET:%d SET:%d", get, set)
	}
}

func TestPreflightStrategySessionRejectsDuplicateFuturesLeverageTargets(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
	harness.leverage.current["BTCUSDT"] = 3
	req := strategyLeveragePreflightRequest(5, "BTCUSDT", "BTCUSDT")

	resp, err := harness.service.PreflightStrategySession(context.Background(), req)
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	if resp.GetOk() || findPreflightIssue(resp.GetIssues(), "DUPLICATE_LEVERAGE_TARGET") == nil {
		t.Fatalf("duplicate preview response = %+v", resp)
	}
	if _, set := harness.leverage.callCounts(); set != 0 {
		t.Fatalf("duplicate preview SET calls = %d, want 0", set)
	}
}

func TestPreflightStrategySessionRouteResolutionErrorTaxonomy(t *testing.T) {
	t.Run("missing route is structured", func(t *testing.T) {
		harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
		harness.repo.resolveErr = repository.ErrNotFound
		resp, err := harness.service.PreflightStrategySession(context.Background(), strategyLeveragePreflightRequest(5, "BTCUSDT"))
		if err != nil || resp == nil || resp.GetOk() || findPreflightIssue(resp.GetIssues(), "VENUE_MISSING") == nil {
			t.Fatalf("missing preview route = resp:%+v err:%v", resp, err)
		}
	})

	t.Run("repository failure is transport", func(t *testing.T) {
		harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
		harness.repo.resolveErr = errors.New("expected repository outage")
		resp, err := harness.service.PreflightStrategySession(context.Background(), strategyLeveragePreflightRequest(5, "BTCUSDT"))
		if resp != nil || status.Code(err) != codes.Unavailable {
			t.Fatalf("preview repository outage = resp:%+v err:%v", resp, err)
		}
	})
}

// Moving homogeneous-mode validation after symbol rules, credential parsing,
// or any exchange read would make this test fail.
func TestPreflightRejectsMixedRequestedMarginModesBeforeExchangeCalls(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
	req := strategyLeveragePreflightRequest(5, "BTCUSDT", "ETHUSDT")
	req.RequiredSymbols[1].RequiredMarginMode = "isolated"

	resp, err := harness.service.PreflightStrategySession(context.Background(), req)
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	issue := findPreflightIssue(resp.GetIssues(), "MIXED_SESSION_MARGIN_MODE_UNSUPPORTED")
	if resp.GetOk() || issue == nil || issue.GetRequiredValue() != "cross" || issue.GetActualValue() != "isolated" {
		t.Fatalf("mixed-mode response = %+v", resp)
	}
	if got := harness.exchangeCalls.snapshot(); len(got) != 0 {
		t.Fatalf("mixed-mode exchange calls = %v, want none", got)
	}
	if got := harness.credential.callsSnapshot(); len(got) != 0 {
		t.Fatalf("mixed-mode credential calls = %v, want none", got)
	}
	begin, record, commit, fail, save := harness.repo.writeCounts()
	if begin != 0 || record != 0 || commit != 0 || fail != 0 || save != 0 {
		t.Fatalf("mixed-mode writes = %d/%d/%d/%d/%d, want none", begin, record, commit, fail, save)
	}
}

func TestPreflightRejectsMalformedFuturesModesBeforeExchangeCalls(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*portfoliov1.PreflightStrategySessionRequest)
	}{
		{name: "missing margin", mutate: func(req *portfoliov1.PreflightStrategySessionRequest) {
			req.RequiredSymbols[0].RequiredMarginMode = ""
		}},
		{name: "unknown margin", mutate: func(req *portfoliov1.PreflightStrategySessionRequest) {
			req.RequiredSymbols[0].RequiredMarginMode = "portfolio"
		}},
		{name: "missing position", mutate: func(req *portfoliov1.PreflightStrategySessionRequest) {
			req.RequiredRoutes[0].RequiredPositionMode = ""
		}},
		{name: "unknown position", mutate: func(req *portfoliov1.PreflightStrategySessionRequest) {
			req.RequiredRoutes[0].RequiredPositionMode = "dual"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
			req := strategyLeveragePreflightRequest(5, "BTCUSDT")
			tc.mutate(req)
			resp, err := harness.service.PreflightStrategySession(context.Background(), req)
			if resp != nil || status.Code(err) != codes.InvalidArgument {
				t.Fatalf("malformed response = response:%+v err:%v", resp, err)
			}
			if got := harness.exchangeCalls.snapshot(); len(got) != 0 {
				t.Fatalf("malformed exchange calls = %v", got)
			}
			if got := harness.credential.callsSnapshot(); len(got) != 0 {
				t.Fatalf("malformed credential calls = %v", got)
			}
		})
	}
}

func TestCommitRejectsMalformedFuturesModesBeforeAdmissionAndExchangeCalls(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
	req := strategyLeverageStartRequest("launch-malformed-mode", "session-malformed-mode", 11, strategyLeverageSymbol("BTCUSDT", 5))
	req.RequiredRoutes[0].RequiredPositionMode = ""

	resp, err := harness.service.CommitStrategySessionStart(context.Background(), req)
	if resp != nil || status.Code(err) != codes.InvalidArgument {
		t.Fatalf("malformed commit = response:%+v err:%v", resp, err)
	}
	if got := harness.exchangeCalls.snapshot(); len(got) != 0 {
		t.Fatalf("malformed commit exchange calls = %v", got)
	}
	if begin, record, commit, fail, save := harness.repo.writeCounts(); begin != 0 || record != 0 || commit != 0 || fail != 0 || save != 0 {
		t.Fatalf("malformed commit writes = %d/%d/%d/%d/%d", begin, record, commit, fail, save)
	}
}

func TestPreflightReportsActualPositionAndPerSymbolMarginModesWithoutMutation(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
	harness.modes.positionMode = "hedge"
	harness.modes.marginModes = map[string]string{"BTCUSDT": "isolated", "ETHUSDT": "isolated"}
	harness.leverage.current = map[string]int32{"BTCUSDT": 5, "ETHUSDT": 5}
	req := strategyLeveragePreflightRequest(5, "ETHUSDT", "BTCUSDT")
	req.RequiredRoutes[0].RequiredPositionMode = "hedge"
	for _, target := range req.RequiredSymbols {
		target.RequiredMarginMode = "isolated"
	}

	resp, err := harness.service.PreflightStrategySession(context.Background(), req)
	if err != nil || resp == nil || !resp.GetOk() {
		t.Fatalf("mode preview = response:%+v err:%v", resp, err)
	}
	previews := resp.GetFuturesModePreviews()
	if len(previews) != 2 {
		t.Fatalf("mode previews = %+v, want two", previews)
	}
	for index, symbol := range []string{"BTCUSDT", "ETHUSDT"} {
		preview := previews[index]
		if preview.GetVenueId() != 22 || preview.GetSymbol() != symbol ||
			preview.GetRequiredMarginMode() != "isolated" || preview.GetCurrentMarginMode() != "isolated" ||
			preview.GetRequiredPositionMode() != "hedge" || preview.GetCurrentPositionMode() != "hedge" ||
			preview.GetStatus() != "confirmed" || preview.GetErrorCode() != "" || preview.GetRetryable() {
			t.Fatalf("mode preview %d = %+v", index, preview)
		}
	}
	if got := harness.modes.callLogSnapshot(); fmt.Sprint(got) != fmt.Sprint([]string{
		"get-position-mode", "get-margin-mode:BTCUSDT", "get-margin-mode:ETHUSDT",
	}) {
		t.Fatalf("mode reads = %v", got)
	}
	if _, set := harness.leverage.callCounts(); set != 0 {
		t.Fatalf("preview leverage mutations = %d", set)
	}
	if begin, record, commit, fail, save := harness.repo.writeCounts(); begin != 0 || record != 0 || commit != 0 || fail != 0 || save != 0 {
		t.Fatalf("preview writes = %d/%d/%d/%d/%d", begin, record, commit, fail, save)
	}
}

func TestPreflightFailsClosedOnPositionModeMismatch(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
	harness.modes.positionMode = "one_way"
	harness.modes.marginModes["BTCUSDT"] = "isolated"
	req := strategyLeveragePreflightRequest(5, "BTCUSDT")
	req.RequiredRoutes[0].RequiredPositionMode = "hedge"
	req.RequiredSymbols[0].RequiredMarginMode = "isolated"

	resp, err := harness.service.PreflightStrategySession(context.Background(), req)
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	issue := findPreflightIssue(resp.GetIssues(), "FUTURES_POSITION_MODE_MISMATCH")
	if resp.GetOk() || issue == nil || issue.GetVenueId() != 22 || issue.GetSymbol() != "" ||
		issue.GetRequiredValue() != "hedge" || issue.GetActualValue() != "one_way" || issue.GetRetryable() {
		t.Fatalf("position-mode mismatch = %+v", resp)
	}
	if _, set := harness.leverage.callCounts(); set != 0 {
		t.Fatalf("position-mode mismatch leverage mutations = %d", set)
	}
}

func TestPreflightFailsClosedOnSymbolMarginModeMismatch(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
	harness.modes.marginModes["BTCUSDT"] = "cross"
	req := strategyLeveragePreflightRequest(5, "BTCUSDT")
	req.RequiredSymbols[0].RequiredMarginMode = "isolated"

	resp, err := harness.service.PreflightStrategySession(context.Background(), req)
	if err != nil {
		t.Fatalf("PreflightStrategySession: %v", err)
	}
	issue := findPreflightIssue(resp.GetIssues(), "FUTURES_MARGIN_MODE_MISMATCH")
	if resp.GetOk() || issue == nil || issue.GetVenueId() != 22 || issue.GetSymbol() != "BTCUSDT" ||
		issue.GetRequiredValue() != "isolated" || issue.GetActualValue() != "cross" || issue.GetRetryable() {
		t.Fatalf("margin-mode mismatch = %+v", resp)
	}
	if _, set := harness.leverage.callCounts(); set != 0 {
		t.Fatalf("margin-mode mismatch leverage mutations = %d", set)
	}
}

func TestPreflightModeQueryFailuresUseStableCodes(t *testing.T) {
	for _, tc := range []struct {
		name     string
		prepare  func(*strategyLeverageHarness)
		wantCode string
		wantSym  string
	}{
		{name: "position", prepare: func(h *strategyLeverageHarness) {
			h.modes.positionErr = adapter.Error{Code: "BINANCE_NETWORK", Retryable: true}
		}, wantCode: "FUTURES_POSITION_MODE_QUERY_FAILED"},
		{name: "margin", prepare: func(h *strategyLeverageHarness) {
			h.modes.marginErrors["BTCUSDT"] = adapter.Error{Code: "BINANCE_NETWORK", Retryable: true}
		}, wantCode: "FUTURES_MARGIN_MODE_QUERY_FAILED", wantSym: "BTCUSDT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
			tc.prepare(harness)
			resp, err := harness.service.PreflightStrategySession(context.Background(), strategyLeveragePreflightRequest(5, "BTCUSDT"))
			if err != nil {
				t.Fatalf("PreflightStrategySession: %v", err)
			}
			issue := findPreflightIssue(resp.GetIssues(), tc.wantCode)
			if resp.GetOk() || issue == nil || issue.GetVenueId() != 22 || issue.GetSymbol() != tc.wantSym ||
				issue.GetRequiredValue() == "" || issue.GetActualValue() != "" || !issue.GetRetryable() || issue.GetSource() != "adapter" {
				t.Fatalf("query failure = %+v", resp)
			}
		})
	}
}

func TestPreflightMalformedModeReaderValuesPreserveActualValue(t *testing.T) {
	for _, tc := range []struct {
		name         string
		prepare      func(*strategyLeverageHarness)
		wantCode     string
		wantSymbol   string
		wantRequired string
		wantActual   string
	}{
		{name: "position", prepare: func(h *strategyLeverageHarness) {
			h.modes.positionMode = "dual"
		}, wantCode: "FUTURES_POSITION_MODE_QUERY_FAILED", wantRequired: "one_way", wantActual: "dual"},
		{name: "margin", prepare: func(h *strategyLeverageHarness) {
			h.modes.marginModes["BTCUSDT"] = "portfolio"
		}, wantCode: "FUTURES_MARGIN_MODE_QUERY_FAILED", wantSymbol: "BTCUSDT", wantRequired: "cross", wantActual: "portfolio"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
			tc.prepare(harness)

			resp, err := harness.service.PreflightStrategySession(context.Background(), strategyLeveragePreflightRequest(5, "BTCUSDT"))
			if err != nil {
				t.Fatalf("PreflightStrategySession: %v", err)
			}
			issue := findPreflightIssue(resp.GetIssues(), tc.wantCode)
			if resp.GetOk() || issue == nil || issue.GetVenueId() != 22 || issue.GetSymbol() != tc.wantSymbol ||
				issue.GetRequiredValue() != tc.wantRequired || issue.GetActualValue() != tc.wantActual ||
				issue.GetRetryable() || issue.GetSource() != "adapter" {
				t.Fatalf("malformed mode response = %+v", resp)
			}
		})
	}
}

func TestPreflightModePreparationFailuresEmitOneCompleteModeIssue(t *testing.T) {
	for _, tc := range []struct {
		name                string
		credentialValidator adapter.CredentialValidator
		modeReader          adapter.FuturesModeReader
		modeErr             error
		wantLeverageStatus  string
		wantLeverageCode    string
		wantLeverageGets    int
	}{
		{
			name:               "missing mode reader still previews leverage",
			modeErr:            adapter.CapabilityUnsupported("futures_mode_reader"),
			wantLeverageStatus: adapter.FuturesLeverageStatusChangeRequired,
			wantLeverageGets:   1,
		},
		{
			name:                "invalid credential labels leverage read failure",
			credentialValidator: strategyRejectingCredentialValidator{},
			modeReader:          preflightFuturesModeReader{},
			wantLeverageStatus:  adapter.FuturesLeverageStatusReadFailed,
			wantLeverageCode:    leverageCodeQueryFailed,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
			validator := tc.credentialValidator
			if validator == nil {
				validator = harness.credential
			}
			harness.service.registry.Register(adapter.ImplementationRoute{
				Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
			}, preflightFactory{
				credentialValidator: validator,
				symbolRulesReader:   preflightSymbolRulesReader{rules: adapter.SymbolRules{Symbols: []adapter.SymbolRule{{Symbol: "BTCUSDT"}}}},
				leverageManager:     harness.leverage,
				futuresModeReader:   tc.modeReader,
				futuresModeErr:      tc.modeErr,
			})

			resp, err := harness.service.PreflightStrategySession(context.Background(), strategyLeveragePreflightRequest(5, "BTCUSDT"))
			if err != nil {
				t.Fatalf("PreflightStrategySession: %v", err)
			}
			var modeIssues []*portfoliov1.PreflightIssue
			for _, issue := range resp.GetIssues() {
				if issue.GetCode() == futuresPositionModeQueryFailed {
					modeIssues = append(modeIssues, issue)
				}
			}
			if len(modeIssues) != 1 {
				t.Fatalf("mode issues = %+v, want exactly one", modeIssues)
			}
			issue := modeIssues[0]
			if issue.GetVenueId() != 22 || issue.GetExchange() != int32(domain.ExchangeBinance) ||
				issue.GetMarket() != int32(domain.MarketPerpetualFutures) || issue.GetSymbol() != "" ||
				issue.GetRequiredValue() != "one_way" || issue.GetActualValue() != "" ||
				issue.GetSource() != "adapter" || issue.GetRetryable() {
				t.Fatalf("mode preparation issue = %+v", issue)
			}
			previews := resp.GetFuturesLeveragePreviews()
			if len(previews) != 1 || previews[0].GetStatus() != tc.wantLeverageStatus ||
				previews[0].GetErrorCode() != tc.wantLeverageCode {
				t.Fatalf("leverage previews = %+v", previews)
			}
			if get, set := harness.leverage.callCounts(); get != tc.wantLeverageGets || set != 0 {
				t.Fatalf("leverage calls = GET:%d SET:%d", get, set)
			}
		})
	}
}

type strategyCleanupContextKey struct{}

func TestCommitModeCancellationUsesDetachedBoundedCleanupContext(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
	harness.repo.rejectDeadFailureContext = true
	harness.repo.requireBoundedFailureContext = true
	harness.repo.expectedFailureContextValue = "trace-value"
	requestCtx, cancelRequest := context.WithCancel(context.WithValue(context.Background(), strategyCleanupContextKey{}, "trace-value"))
	harness.modes.positionHook = func(ctx context.Context) error {
		cancelRequest()
		<-ctx.Done()
		return ctx.Err()
	}

	resp, err := harness.service.CommitStrategySessionStart(requestCtx, strategyLeverageStartRequest(
		"launch-canceled-mode", "session-canceled-mode", 11, strategyLeverageSymbol("BTCUSDT", 5),
	))
	if err != nil || resp == nil || resp.GetCode() != futuresPositionModeQueryFailed {
		t.Fatalf("canceled mode start = response:%+v err:%v", resp, err)
	}
	begin, record, commit, fail, save := harness.repo.writeCounts()
	if begin != 1 || record != 0 || commit != 0 || fail != 1 || save != 0 {
		t.Fatalf("canceled mode writes = %d/%d/%d/%d/%d", begin, record, commit, fail, save)
	}
	if _, set := harness.leverage.callCounts(); set != 0 {
		t.Fatalf("canceled mode leverage SETs = %d", set)
	}
	if commits := harness.repo.commitsSnapshot(); len(commits) != 0 {
		t.Fatalf("canceled mode Session commits = %+v", commits)
	}
	if failures := harness.repo.failuresSnapshot(); len(failures) != 1 || !failures[0].releaseAdmissions {
		t.Fatalf("canceled mode failures = %+v", failures)
	}
	if admissions := harness.repo.admissionsSnapshot(); len(admissions) != 0 {
		t.Fatalf("canceled mode admissions = %+v", admissions)
	}
}

func TestCommitRechecksModesBeforeFirstLeverageMutation(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
	harness.leverage.current = map[string]int32{"BTCUSDT": 3, "ETHUSDT": 5}

	resp, err := harness.service.CommitStrategySessionStart(context.Background(), strategyLeverageStartRequest(
		"launch-mode-order", "session-mode-order", 11,
		strategyLeverageSymbol("ETHUSDT", 5), strategyLeverageSymbol("BTCUSDT", 5),
	))
	if err != nil || resp == nil || !resp.GetOk() {
		t.Fatalf("CommitStrategySessionStart = response:%+v err:%v", resp, err)
	}
	wantPrefix := []string{
		"get-position-mode", "get-margin-mode:BTCUSDT", "get-margin-mode:ETHUSDT",
		"get-leverage:BTCUSDT", "set-leverage:BTCUSDT", "get-leverage:BTCUSDT",
	}
	got := harness.exchangeCalls.snapshot()
	if len(got) < len(wantPrefix) || fmt.Sprint(got[:len(wantPrefix)]) != fmt.Sprint(wantPrefix) {
		t.Fatalf("exchange call order = %v, want prefix %v", got, wantPrefix)
	}

	mismatch := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
	mismatch.modes.marginModes["BTCUSDT"] = "isolated"
	mismatchResp, mismatchErr := mismatch.service.CommitStrategySessionStart(context.Background(), strategyLeverageStartRequest(
		"launch-mode-mismatch", "session-mode-mismatch", 11, strategyLeverageSymbol("BTCUSDT", 5),
	))
	if mismatchErr != nil || mismatchResp == nil || mismatchResp.GetCode() != "FUTURES_MARGIN_MODE_MISMATCH" {
		t.Fatalf("mode mismatch = response:%+v err:%v", mismatchResp, mismatchErr)
	}
	if _, set := mismatch.leverage.callCounts(); set != 0 {
		t.Fatalf("mode mismatch leverage mutations = %d", set)
	}
	begin, record, commit, fail, save := mismatch.repo.writeCounts()
	if begin != 1 || record != 0 || commit != 0 || fail != 1 || save != 0 || len(mismatch.repo.commitsSnapshot()) != 0 {
		t.Fatalf("mode mismatch writes = %d/%d/%d/%d/%d commits=%+v", begin, record, commit, fail, save, mismatch.repo.commitsSnapshot())
	}
	failures := mismatch.repo.failuresSnapshot()
	if len(failures) != 1 || !failures[0].releaseAdmissions || len(mismatch.repo.admissions) != 0 {
		t.Fatalf("mode mismatch cleanup = failures:%+v admissions:%+v", failures, mismatch.repo.admissions)
	}
}

func TestBacktestPersistsDeclaredModesWithoutAdapterCalls(t *testing.T) {
	for _, tc := range []struct {
		name         string
		marginMode   string
		positionMode string
	}{
		{name: "cross one-way", marginMode: "cross", positionMode: "one_way"},
		{name: "isolated hedge", marginMode: "isolated", positionMode: "hedge"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			harness := newStrategyLeverageHarness(t, domain.EnvironmentBacktest, []strategyLeverageVenue{{venueID: 22, fingerprint: "backtest-fingerprint"}})
			req := strategyLeverageStartRequest("launch-backtest-"+strings.ReplaceAll(tc.name, " ", "-"), "session-backtest-modes", 11,
				strategyLeverageSymbol("BTCUSDT", 7), strategyLeverageSymbol("ETHUSDT", 7), strategyLeverageSymbol("ZECUSDT", 7),
			)
			req.Session.Environment = int32(domain.EnvironmentBacktest)
			req.RequiredRoutes[0].RequiredPositionMode = tc.positionMode
			for _, target := range req.RequiredSymbols {
				target.RequiredMarginMode = tc.marginMode
			}

			resp, err := harness.service.CommitStrategySessionStart(context.Background(), req)
			if err != nil || resp == nil || !resp.GetOk() {
				t.Fatalf("Backtest start = response:%+v err:%v", resp, err)
			}
			if got := harness.exchangeCalls.snapshot(); len(got) != 0 {
				t.Fatalf("Backtest exchange calls = %v", got)
			}
			if got := harness.modes.callLogSnapshot(); len(got) != 0 {
				t.Fatalf("Backtest mode-reader calls = %v", got)
			}
			if get, set := harness.leverage.callCounts(); get != 0 || set != 0 {
				t.Fatalf("Backtest leverage calls = GET:%d SET:%d, want none", get, set)
			}
			facts := resp.GetConfirmedTargetFacts()
			commits := harness.repo.commitsSnapshot()
			if len(facts) != 3 || len(commits) != 1 || commits[0].session.Environment != domain.EnvironmentBacktest || len(commits[0].facts) != 3 {
				t.Fatalf("Backtest persisted facts = response:%+v commits:%+v", facts, commits)
			}
			for _, fact := range commits[0].facts {
				if fact.RequiredMarginMode != tc.marginMode || fact.ConfirmedMarginMode != tc.marginMode ||
					fact.RequiredPositionMode != tc.positionMode || fact.ConfirmedPositionMode != tc.positionMode {
					t.Fatalf("Backtest simulated fact = %+v", fact)
				}
			}
		})
	}
}

func TestCommitReadOnlyFuturesInputsPersistSessionWithoutModesOrFacts(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "read-only-futures"}})
	req := strategyLeverageStartRequest("launch-read-only-futures", "session-read-only-futures", 11)
	req.RequiredRoutes[0].RequiredPositionMode = ""
	req.RequiredSymbols = []*portfoliov1.RequiredSymbol{{
		Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketPerpetualFutures),
		Symbol: "BTCUSDT", OrderTarget: false,
	}}

	resp, err := harness.service.CommitStrategySessionStart(context.Background(), req)
	if err != nil || resp == nil || !resp.GetOk() {
		t.Fatalf("read-only Futures Commit = response:%+v err:%v", resp, err)
	}
	if len(resp.GetConfirmedTargetFacts()) != 0 || len(resp.GetTargetResults()) != 0 {
		t.Fatalf("read-only Futures response facts/results = %+v/%+v, want none", resp.GetConfirmedTargetFacts(), resp.GetTargetResults())
	}
	commits := harness.repo.commitsSnapshot()
	if len(commits) != 1 || len(commits[0].facts) != 0 {
		t.Fatalf("read-only Futures durable commit = %+v, want one Session with no target facts", commits)
	}
	if got := harness.exchangeCalls.snapshot(); len(got) != 0 {
		t.Fatalf("read-only Futures exchange calls = %v, want none", got)
	}
	if got := harness.modes.callLogSnapshot(); len(got) != 0 {
		t.Fatalf("read-only Futures mode-reader calls = %v, want none", got)
	}
	if get, set := harness.leverage.callCounts(); get != 0 || set != 0 {
		t.Fatalf("read-only Futures leverage calls = GET:%d SET:%d, want none", get, set)
	}
}

func TestResumeRechecksModes(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
	harness.modes.positionMode = "hedge"
	req := strategyLeverageStartRequest("launch-resume-modes", "session-resume-modes", 11, strategyLeverageSymbol("BTCUSDT", 5))
	req.ResumeSessionId = "session-recoverable-source"

	resp, err := harness.service.CommitStrategySessionStart(context.Background(), req)
	if err != nil || resp == nil || resp.GetCode() != "FUTURES_POSITION_MODE_MISMATCH" {
		t.Fatalf("Resume mode recheck = response:%+v err:%v", resp, err)
	}
	if got := harness.modes.callLogSnapshot(); fmt.Sprint(got) != fmt.Sprint([]string{"get-position-mode", "get-margin-mode:BTCUSDT"}) {
		t.Fatalf("Resume mode calls = %v", got)
	}
	if _, set := harness.leverage.callCounts(); set != 0 || len(harness.repo.commitsSnapshot()) != 0 {
		t.Fatalf("Resume mismatch SET=%d commits=%+v", set, harness.repo.commitsSnapshot())
	}
}

func TestResumeModeDriftAgainstMockBinanceLeavesExistingSessionAndLeverageUntouched(t *testing.T) {
	mock := mockserver.New()
	for _, symbol := range []string{"BTCUSDT", "ETHUSDT", "ZECUSDT"} {
		if err := mock.SetFuturesSymbolMarginMode(symbol, "cross"); err != nil {
			t.Fatal(err)
		}
	}
	server := mock.StartHTTP(t)
	defer server.Close()

	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "resume-mock-fingerprint"}})
	route := adapter.Route{VenueID: 22, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	harness.service.registry = adapter.NewRegistry()
	harness.service.registry.Register(route.Implementation(), binance.NewFactoryWithEndpoints(route, nil, binance.Endpoints{RESTBaseURL: server.URL}))

	initial := strategyLeverageStartRequest("launch-resume-initial", "session-resume-initial", 11,
		strategyLeverageSymbol("BTCUSDT", 5), strategyLeverageSymbol("ETHUSDT", 5), strategyLeverageSymbol("ZECUSDT", 5),
	)
	initialResponse, err := harness.service.CommitStrategySessionStart(context.Background(), initial)
	if err != nil || initialResponse == nil || !initialResponse.GetOk() || len(harness.repo.commitsSnapshot()) != 1 {
		t.Fatalf("initial Mock start = response:%+v err:%v commits:%+v", initialResponse, err, harness.repo.commitsSnapshot())
	}
	postsBefore := mock.Count(http.MethodPost, "/fapi/v1/leverage")

	if err := mock.SetFuturesPositionMode("hedge"); err != nil {
		t.Fatal(err)
	}
	requestsBeforeResume := len(mock.RequestLog())
	resume := strategyLeverageStartRequest("launch-resume-drift", "session-resume-replacement", 11,
		strategyLeverageSymbol("BTCUSDT", 5), strategyLeverageSymbol("ETHUSDT", 5), strategyLeverageSymbol("ZECUSDT", 5),
	)
	resume.ResumeSessionId = initial.GetSession().GetSessionId()
	response, err := harness.service.CommitStrategySessionStart(context.Background(), resume)
	if err != nil || response == nil || response.GetOk() || response.GetCode() != futuresPositionModeMismatch {
		t.Fatalf("Resume mode drift = response:%+v err:%v", response, err)
	}
	if commits := harness.repo.commitsSnapshot(); len(commits) != 1 || commits[0].session.SessionID != initial.GetSession().GetSessionId() {
		t.Fatalf("Resume mode drift replaced/committed Session = %+v", commits)
	}
	if postsAfter := mock.Count(http.MethodPost, "/fapi/v1/leverage"); postsAfter != postsBefore {
		t.Fatalf("Resume mode drift leverage POSTs = before:%d after:%d", postsBefore, postsAfter)
	}
	requests := mock.RequestLog()
	if len(requests) <= requestsBeforeResume || requests[requestsBeforeResume].Method != http.MethodGet || requests[requestsBeforeResume].Path != "/fapi/v1/positionSide/dual" {
		t.Fatalf("Resume mode drift request segment = %+v, want position-mode reread before any mutation", requests[requestsBeforeResume:])
	}
}

func TestFuturesStartupModeGateUsesMockBinanceBeforeLeverageMutation(t *testing.T) {
	for _, tc := range []struct {
		name             string
		requiredMargin   string
		requiredPosition string
		actualMargin     string
		actualPosition   string
		wantCode         string
	}{
		{name: "demo cross one-way match", requiredMargin: "cross", requiredPosition: "one_way", actualMargin: "cross", actualPosition: "one_way"},
		{name: "demo isolated hedge match", requiredMargin: "isolated", requiredPosition: "hedge", actualMargin: "isolated", actualPosition: "hedge"},
		{name: "demo position mismatch", requiredMargin: "cross", requiredPosition: "hedge", actualMargin: "cross", actualPosition: "one_way", wantCode: futuresPositionModeMismatch},
		{name: "demo one symbol margin mismatch", requiredMargin: "isolated", requiredPosition: "hedge", actualMargin: "isolated", actualPosition: "hedge", wantCode: futuresMarginModeMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := mockserver.New()
			if err := mock.SetFuturesPositionMode(tc.actualPosition); err != nil {
				t.Fatal(err)
			}
			for _, symbol := range []string{"BTCUSDT", "ETHUSDT", "ZECUSDT"} {
				margin := tc.actualMargin
				if tc.wantCode == futuresMarginModeMismatch && symbol == "ETHUSDT" {
					margin = "cross"
				}
				if err := mock.SetFuturesSymbolMarginMode(symbol, margin); err != nil {
					t.Fatal(err)
				}
			}
			server := mock.StartHTTP(t)
			defer server.Close()

			harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "mock-fingerprint"}})
			route := adapter.Route{VenueID: 22, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
			harness.service.registry = adapter.NewRegistry()
			harness.service.registry.Register(route.Implementation(), binance.NewFactoryWithEndpoints(route, nil, binance.Endpoints{RESTBaseURL: server.URL}))

			req := strategyLeverageStartRequest("launch-mock-mode-"+strings.ReplaceAll(tc.name, " ", "-"), "session-mock-mode", 11,
				strategyLeverageSymbol("BTCUSDT", 5), strategyLeverageSymbol("ETHUSDT", 5), strategyLeverageSymbol("ZECUSDT", 5),
			)
			req.RequiredRoutes[0].RequiredPositionMode = tc.requiredPosition
			for _, target := range req.RequiredSymbols {
				target.RequiredMarginMode = tc.requiredMargin
			}
			resp, err := harness.service.CommitStrategySessionStart(context.Background(), req)
			if err != nil || resp == nil {
				t.Fatalf("CommitStrategySessionStart = response:%+v err:%v", resp, err)
			}
			if tc.wantCode == "" {
				if !resp.GetOk() {
					t.Fatalf("matching mode start = %+v", resp)
				}
				commits := harness.repo.commitsSnapshot()
				if len(commits) != 1 || commits[0].session.Status != "pending" || len(commits[0].facts) != 3 {
					t.Fatalf("matching mode durable commit = %+v, want one pending Session with three facts", commits)
				}
				for _, fact := range commits[0].facts {
					if fact.RequiredMarginMode != tc.requiredMargin || fact.ConfirmedMarginMode != tc.requiredMargin ||
						fact.RequiredPositionMode != tc.requiredPosition || fact.ConfirmedPositionMode != tc.requiredPosition {
						t.Fatalf("matching mode durable fact = %+v", fact)
					}
				}
			} else if resp.GetOk() || resp.GetCode() != tc.wantCode {
				t.Fatalf("mismatched mode start = %+v, want %s", resp, tc.wantCode)
			} else if commits := harness.repo.commitsSnapshot(); len(commits) != 0 {
				t.Fatalf("mismatched mode committed Sessions/facts = %+v, want none", commits)
			}

			requests := mock.RequestLog()
			if len(requests) == 0 || requests[0].Method != http.MethodGet || requests[0].Path != "/fapi/v1/positionSide/dual" {
				t.Fatalf("mode request log = %+v, want position-mode read first", requests)
			}
			firstLeveragePost := -1
			for index, request := range requests {
				if request.Method == http.MethodPost && request.Path == "/fapi/v1/leverage" {
					firstLeveragePost = index
					break
				}
			}
			if tc.wantCode != "" {
				if firstLeveragePost >= 0 || mock.Count(http.MethodPost, "/fapi/v1/leverage") != 0 {
					t.Fatalf("mismatch request log contains leverage mutation: %+v", requests)
				}
				return
			}
			if firstLeveragePost < 3 {
				t.Fatalf("matching request log = %+v, want all mode reads before leverage POST", requests)
			}
			for _, request := range requests[:firstLeveragePost] {
				if request.Method == http.MethodPost {
					t.Fatalf("request before first leverage POST = %+v, want read only", request)
				}
			}
		})
	}
}

// Skipping the second GET, posting an unchanged target, using request order, or
// committing facts piecemeal would make this test fail.
func TestStrategyLeverageCommitConfirmsStableOrderedTargetsBeforeOneAtomicCommit(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{
		venueID: 22, fingerprint: "fingerprint-a",
	}})
	harness.leverage.current = map[string]int32{"BTCUSDT": 5, "ETHUSDT": 3, "ZECUSDT": 2}

	resp, err := harness.service.CommitStrategySessionStart(context.Background(), strategyLeverageStartRequest(
		"launch-happy", "session-happy", 11,
		strategyLeverageSymbol("ZECUSDT", 5),
		strategyLeverageSymbol("BTCUSDT", 5),
		strategyLeverageSymbol("ETHUSDT", 5),
	))
	if err != nil {
		t.Fatalf("CommitStrategySessionStart: %v", err)
	}
	if !resp.GetOk() || resp.GetCode() != "" || resp.GetRollbackFailed() || len(resp.GetIssues()) != 0 {
		t.Fatalf("CommitStrategySessionStart response = %+v", resp)
	}
	if got := harness.leverage.callLogSnapshot(); fmt.Sprint(got) != fmt.Sprint([]string{
		"GET BTCUSDT 5", "GET BTCUSDT 5",
		"GET ETHUSDT 5", "SET ETHUSDT 5", "GET ETHUSDT 5",
		"GET ZECUSDT 5", "SET ZECUSDT 5", "GET ZECUSDT 5",
	}) {
		t.Fatalf("exchange call order = %v", got)
	}
	if len(resp.GetTargetResults()) != 3 ||
		resp.GetTargetResults()[0].GetSymbol() != "BTCUSDT" || resp.GetTargetResults()[0].GetStatus() != "unchanged" ||
		resp.GetTargetResults()[1].GetSymbol() != "ETHUSDT" || resp.GetTargetResults()[1].GetStatus() != "confirmed" ||
		resp.GetTargetResults()[2].GetSymbol() != "ZECUSDT" || resp.GetTargetResults()[2].GetStatus() != "confirmed" {
		t.Fatalf("target results = %+v", resp.GetTargetResults())
	}
	if len(resp.GetConfirmedTargetFacts()) != 3 {
		t.Fatalf("confirmed facts = %+v, want 3", resp.GetConfirmedTargetFacts())
	}
	for index, symbol := range []string{"BTCUSDT", "ETHUSDT", "ZECUSDT"} {
		fact := resp.GetConfirmedTargetFacts()[index]
		if fact.GetSessionId() != "session-happy" || fact.GetSymbol() != symbol ||
			fact.GetConfirmedLeverage() != 5 || fact.GetEffectiveLeverage() != 5 {
			t.Fatalf("confirmed fact %d = %+v", index, fact)
		}
	}
	commits := harness.repo.commitsSnapshot()
	if len(commits) != 1 || commits[0].session.Status != "pending" ||
		commits[0].session.RuntimeID != "runtime-authoritative" || len(commits[0].facts) != 3 {
		t.Fatalf("atomic commits = %+v", commits)
	}
	for _, fact := range commits[0].facts {
		if fact.RequiredMarginMode != "cross" || fact.ConfirmedMarginMode != "cross" ||
			fact.RequiredPositionMode != "one_way" || fact.ConfirmedPositionMode != "one_way" {
			t.Fatalf("atomic committed mode facts = %+v", commits[0].facts)
		}
	}
}

func TestStrategyLeverageCommitConfiguresUninitializedDemoTarget(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{
		venueID: 22, fingerprint: "fingerprint-a",
	}})

	resp, err := harness.service.CommitStrategySessionStart(context.Background(), strategyLeverageStartRequest(
		"launch-unconfigured", "session-unconfigured", 11,
		strategyLeverageSymbol("BTCUSDT", 10),
	))
	if err != nil {
		t.Fatalf("CommitStrategySessionStart: %v", err)
	}
	if !resp.GetOk() || len(resp.GetIssues()) != 0 || len(resp.GetTargetResults()) != 1 {
		t.Fatalf("unconfigured leverage start = %+v", resp)
	}
	result := resp.GetTargetResults()[0]
	if result.PreviousLeverage != nil || result.GetConfirmedLeverage() != 10 || result.GetStatus() != adapter.FuturesLeverageStatusConfirmed {
		t.Fatalf("unconfigured leverage result = %+v", result)
	}
	if got := harness.leverage.callLogSnapshot(); fmt.Sprint(got) != fmt.Sprint([]string{
		"GET BTCUSDT 10", "SET BTCUSDT 10", "GET BTCUSDT 10",
	}) {
		t.Fatalf("unconfigured leverage exchange calls = %v", got)
	}
	attempts := harness.repo.recordsSnapshot()
	if len(attempts) != 2 || attempts[0].PreviousLeverage != nil || attempts[1].PreviousLeverage != nil {
		t.Fatalf("unconfigured leverage attempts = %+v", attempts)
	}
	facts := resp.GetConfirmedTargetFacts()
	if len(facts) != 1 || facts[0].PreviousLeverage != nil || facts[0].GetConfirmedLeverage() != 10 {
		t.Fatalf("unconfigured leverage facts = %+v", facts)
	}
}

func TestCommitStrategySessionStartAtomicallyCarriesBacktestSpotRiskFacts(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentBacktest, nil)
	spotVenue := domain.Venue{
		VenueID: 22, UserID: serviceTestUserID, Environment: domain.EnvironmentBacktest,
		Exchange: domain.ExchangeBinance, Market: domain.MarketSpot,
		Status: domain.VenueStatusActive,
	}
	harness.repo.addPortfolioRoute(11, spotVenue)
	req := strategyLeverageStartRequest("launch-spot", "session-spot", 11)
	req.Session.Environment = int32(domain.EnvironmentBacktest)
	req.RequiredRoutes = []*portfoliov1.RequiredRoute{{
		Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot),
	}}
	req.RequiredSymbols = []*portfoliov1.RequiredSymbol{{
		Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot),
		Symbol: "BTCUSDT", OrderTarget: true, RequiredOrderTypes: []string{"MARKET"},
	}}
	req.SpotRiskSnapshots = []*portfoliov1.SpotRiskFactSnapshot{{
		SnapshotId: spotRiskSnapshotID("session-spot", strategyRouteMetaFromVenue(11, spotVenue), "BTCUSDT"),
		VenueId:    22, Exchange: int32(domain.ExchangeBinance),
		Environment: int32(domain.EnvironmentBacktest), Market: int32(domain.MarketSpot),
		Symbol: "BTCUSDT", CapturedAt: timestamppb.Now(),
		Metadata: &portfoliov1.SpotSymbolMetadata{
			Symbol: "BTCUSDT", Status: "TRADING", BaseAsset: "BTC", QuoteAsset: "USDT",
			BaseAssetPrecision: 8, QuoteAssetPrecision: 8, SpotTradingAllowed: true,
			PermissionSets: []*portfoliov1.SpotSymbolPermissionSet{{Alternatives: []string{"SPOT"}}},
			OrderTypes:     []string{"MARKET"}, Filters: []*portfoliov1.SpotSymbolFilter{{
				FilterType: "LOT_SIZE", MinQty: "0.00001", MaxQty: "1000", StepSize: "0.00001",
			}},
		},
		OpenOrders: []*portfoliov1.SpotOpenOrderFact{{
			Symbol: "BTCUSDT", Side: "BUY", OrigQtyDecimal: "0.01", ExecutedQtyDecimal: "0.002",
		}},
	}}

	resp, err := harness.service.CommitStrategySessionStart(context.Background(), req)
	if err != nil || !resp.GetOk() {
		t.Fatalf("CommitStrategySessionStart response=%+v err=%v", resp, err)
	}
	commits := harness.repo.commitsSnapshot()
	if len(commits) != 1 || len(commits[0].spotFacts) != 1 ||
		commits[0].spotFacts[0].SnapshotID != req.SpotRiskSnapshots[0].GetSnapshotId() ||
		len(commits[0].spotFacts[0].Facts.OpenOrders) != 1 ||
		commits[0].spotFacts[0].Facts.OpenOrders[0].ExecutedQtyDecimal != "0.002" {
		t.Fatalf("atomic Spot commit = %+v", commits)
	}
}

func TestCommitStrategySessionStartRejectsNonCanonicalSpotOpenOrderDecimals(t *testing.T) {
	for _, invalid := range []string{
		"1/2",
		"1e-3",
		"0.1234567890123456789",
	} {
		t.Run(invalid, func(t *testing.T) {
			harness := newStrategyLeverageHarness(t, domain.EnvironmentBacktest, nil)
			spotVenue := domain.Venue{
				VenueID: 22, UserID: serviceTestUserID, Environment: domain.EnvironmentBacktest,
				Exchange: domain.ExchangeBinance, Market: domain.MarketSpot, Status: domain.VenueStatusActive,
			}
			harness.repo.addPortfolioRoute(11, spotVenue)
			req := strategyLeverageStartRequest("launch-invalid-open-order", "session-invalid-open-order", 11)
			req.Session.Environment = int32(domain.EnvironmentBacktest)
			req.RequiredRoutes = []*portfoliov1.RequiredRoute{{
				Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot),
			}}
			req.RequiredSymbols = []*portfoliov1.RequiredSymbol{{
				Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot),
				Symbol: "BTCUSDT", OrderTarget: true, RequiredOrderTypes: []string{"MARKET"},
			}}
			req.SpotRiskSnapshots = []*portfoliov1.SpotRiskFactSnapshot{{
				SnapshotId: spotRiskSnapshotID("session-invalid-open-order", strategyRouteMetaFromVenue(11, spotVenue), "BTCUSDT"),
				VenueId:    22, Exchange: int32(domain.ExchangeBinance), Environment: int32(domain.EnvironmentBacktest),
				Market: int32(domain.MarketSpot), Symbol: "BTCUSDT", CapturedAt: timestamppb.Now(),
				Metadata: &portfoliov1.SpotSymbolMetadata{
					Symbol: "BTCUSDT", Status: "TRADING", BaseAsset: "BTC", QuoteAsset: "USDT",
					SpotTradingAllowed: true, OrderTypes: []string{"MARKET"},
				},
				OpenOrders: []*portfoliov1.SpotOpenOrderFact{{
					Symbol: "BTCUSDT", Side: "BUY", OrigQtyDecimal: invalid, ExecutedQtyDecimal: "0",
				}},
			}}

			resp, err := harness.service.CommitStrategySessionStart(context.Background(), req)
			if err != nil {
				t.Fatalf("CommitStrategySessionStart: %v", err)
			}
			if resp.GetOk() || resp.GetCode() != strategySpotRiskFactsInvalid || len(harness.repo.commitsSnapshot()) != 0 {
				t.Fatalf("invalid decimal %q response=%+v commits=%+v", invalid, resp, harness.repo.commitsSnapshot())
			}
		})
	}
}

func TestCommitStrategySessionStartRequiresPendingInitialStatus(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{
		venueID: 22, fingerprint: "fingerprint-a",
	}})
	harness.leverage.current["BTCUSDT"] = 5
	req := strategyLeverageStartRequest(
		"launch-missing-initial-status",
		"session-missing-initial-status",
		11,
		strategyLeverageSymbol("BTCUSDT", 5),
	)
	req.Session.InitialStatus = ""

	_, err := harness.service.CommitStrategySessionStart(context.Background(), req)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty initial_status code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
	begin, record, commit, fail, save := harness.repo.writeCounts()
	if begin != 0 || record != 0 || commit != 0 || fail != 0 || save != 0 {
		t.Fatalf("empty initial_status repository writes = Begin:%d Record:%d Commit:%d Fail:%d Save:%d, want all zero", begin, record, commit, fail, save)
	}
}

func TestStrategyLeverageCommitForwardsExplicitResumeSessionBinding(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{
		venueID: 22, fingerprint: "fingerprint-a",
	}})
	harness.leverage.current["BTCUSDT"] = 5
	request := strategyLeverageStartRequest(
		"launch-resume-binding",
		"session-resume-binding",
		11,
		strategyLeverageSymbol("BTCUSDT", 5),
	)
	request.ResumeSessionId = "session-recoverable-source"

	response, err := harness.service.CommitStrategySessionStart(context.Background(), request)
	if err != nil || response == nil || !response.GetOk() {
		t.Fatalf("Resume strategy start = response:%+v err:%v", response, err)
	}
	operations := harness.repo.beginOperationsSnapshot()
	if len(operations) != 1 || operations[0].ResumeSessionID != "session-recoverable-source" {
		t.Fatalf("begin operations = %+v, want explicit Resume Session binding", operations)
	}
}

func TestStrategyLeverageCommitPersistsRollbackObligationBeforeChangedTargetPOST(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
	harness.leverage.current["BTCUSDT"] = 3
	harness.leverage.beforeSet = func(req adapter.FuturesLeverageRequest) error {
		if req.Leverage != 5 {
			return nil
		}
		records := harness.repo.recordsSnapshot()
		if len(records) != 1 {
			return fmt.Errorf("durable attempts before POST = %d, want 1", len(records))
		}
		attempt := records[0]
		if attempt.Ordinal != 0 || attempt.Symbol != "BTCUSDT" || attempt.PreviousLeverage == nil ||
			*attempt.PreviousLeverage != 3 || attempt.TargetLeverage != 5 ||
			attempt.ApplyStatus != domain.LeverageApplyStatusPending ||
			attempt.RollbackStatus != domain.LeverageRollbackStatusPending {
			return fmt.Errorf("pre-POST attempt = %+v", attempt)
		}
		return nil
	}

	resp, err := harness.service.CommitStrategySessionStart(context.Background(), strategyLeverageStartRequest(
		"launch-pre-post-journal", "session-pre-post-journal", 11, strategyLeverageSymbol("BTCUSDT", 5),
	))
	if err != nil || resp == nil || !resp.GetOk() {
		t.Fatalf("pre-POST journal start = resp:%+v err:%v", resp, err)
	}
	records := harness.repo.recordsSnapshot()
	if len(records) != 2 || records[1].ApplyStatus != domain.LeverageApplyStatusConfirmed ||
		records[1].RollbackStatus != domain.LeverageRollbackStatusPending {
		t.Fatalf("attempt updates = %+v", records)
	}
}

func TestStrategyLeverageCommitReturnsFailureAndReverseRollbackResults(t *testing.T) {
	for _, tc := range []struct {
		name             string
		failSymbol       string
		wantRollback     []string
		wantExchangeTail []string
	}{
		{name: "target 1", failSymbol: "BTCUSDT", wantRollback: []string{"BTCUSDT"}, wantExchangeTail: []string{"SET BTCUSDT 2", "GET BTCUSDT 2"}},
		{name: "target 2", failSymbol: "ETHUSDT", wantRollback: []string{"ETHUSDT", "BTCUSDT"}, wantExchangeTail: []string{"SET ETHUSDT 3", "GET ETHUSDT 3", "SET BTCUSDT 2", "GET BTCUSDT 2"}},
		{name: "target 3", failSymbol: "ZECUSDT", wantRollback: []string{"ZECUSDT", "ETHUSDT", "BTCUSDT"}, wantExchangeTail: []string{"SET ZECUSDT 4", "GET ZECUSDT 4", "SET ETHUSDT 3", "GET ETHUSDT 3", "SET BTCUSDT 2", "GET BTCUSDT 2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
			harness.leverage.current = map[string]int32{"BTCUSDT": 2, "ETHUSDT": 3, "ZECUSDT": 4}
			harness.leverage.setErrors[strategyLeverageSetKey(tc.failSymbol, 5)] = adapter.Error{
				Code: "BINANCE_HTTP", Message: "expected apply failure", Retryable: false,
			}

			resp, err := harness.service.CommitStrategySessionStart(context.Background(), strategyLeverageStartRequest(
				"launch-fail-"+tc.failSymbol, "session-fail-"+tc.failSymbol, 11,
				strategyLeverageSymbol("ZECUSDT", 5), strategyLeverageSymbol("BTCUSDT", 5), strategyLeverageSymbol("ETHUSDT", 5),
			))
			if err != nil {
				t.Fatalf("CommitStrategySessionStart: %v", err)
			}
			if resp.GetOk() || resp.GetCode() != "LEVERAGE_SET_FAILED" || resp.GetRollbackFailed() {
				t.Fatalf("failure response = %+v", resp)
			}
			if issue := findPreflightIssue(resp.GetIssues(), "LEVERAGE_SET_FAILED"); issue == nil || issue.GetSymbol() != tc.failSymbol {
				t.Fatalf("original failure issue = %+v", resp.GetIssues())
			}
			if got := rollbackSymbols(resp.GetTargetResults()); fmt.Sprint(got) != fmt.Sprint(tc.wantRollback) {
				t.Fatalf("rollback result order = %v, want %v; results=%+v", got, tc.wantRollback, resp.GetTargetResults())
			}
			calls := harness.leverage.callLogSnapshot()
			if len(tc.wantExchangeTail) > 0 {
				gotTail := calls[len(calls)-len(tc.wantExchangeTail):]
				if fmt.Sprint(gotTail) != fmt.Sprint(tc.wantExchangeTail) {
					t.Fatalf("rollback exchange tail = %v, want %v", gotTail, tc.wantExchangeTail)
				}
			}
			if commits := harness.repo.commitsSnapshot(); len(commits) != 0 {
				t.Fatalf("commits after failure = %+v", commits)
			}
			failures := harness.repo.failuresSnapshot()
			if len(failures) != 1 || !failures[0].releaseAdmissions || failures[0].result.State != domain.StrategyLaunchStateFailed {
				t.Fatalf("failure journal = %+v", failures)
			}
		})
	}
}

func TestStrategyLeveragePOSTErrorStillRollsBackTheDurablyPendingTarget(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
	harness.leverage.current["BTCUSDT"] = 3
	harness.leverage.setErrors[strategyLeverageSetKey("BTCUSDT", 5)] = errors.New("ambiguous POST failure")

	resp, err := harness.service.CommitStrategySessionStart(context.Background(), strategyLeverageStartRequest(
		"launch-ambiguous-post", "session-ambiguous-post", 11, strategyLeverageSymbol("BTCUSDT", 5),
	))
	if err != nil {
		t.Fatalf("ambiguous POST failure transport error: %v", err)
	}
	if resp.GetCode() != "LEVERAGE_SET_FAILED" || resp.GetRollbackFailed() ||
		fmt.Sprint(rollbackSymbols(resp.GetTargetResults())) != fmt.Sprint([]string{"BTCUSDT"}) {
		t.Fatalf("ambiguous POST response = %+v", resp)
	}
	if got := harness.leverage.callLogSnapshot(); fmt.Sprint(got) != fmt.Sprint([]string{
		"GET BTCUSDT 5", "SET BTCUSDT 5", "SET BTCUSDT 3", "GET BTCUSDT 3",
	}) {
		t.Fatalf("ambiguous POST exchange order = %v", got)
	}
	records := harness.repo.recordsSnapshot()
	if len(records) != 3 || records[0].RollbackStatus != domain.LeverageRollbackStatusPending ||
		records[2].RollbackStatus != domain.LeverageRollbackStatusRolledBack {
		t.Fatalf("ambiguous POST journal = %+v", records)
	}
}

func TestStrategyLeverageConfirmationFailureRollsBackAndRetainsOriginalJournalError(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
	harness.leverage.getValues["BTCUSDT"] = []int32{3, 4}

	resp, err := harness.service.CommitStrategySessionStart(context.Background(), strategyLeverageStartRequest(
		"launch-confirm-failure", "session-confirm-failure", 11, strategyLeverageSymbol("BTCUSDT", 5),
	))
	if err != nil {
		t.Fatalf("confirmation failure transport error = %v", err)
	}
	if resp.GetOk() || resp.GetCode() != "LEVERAGE_CONFIRMATION_FAILED" ||
		len(resp.GetTargetResults()) != 2 || resp.GetTargetResults()[0].GetStatus() != "confirm_failed" ||
		resp.GetTargetResults()[1].GetStatus() != "rolled_back" {
		t.Fatalf("confirmation failure response = %+v", resp)
	}
	records := harness.repo.recordsSnapshot()
	if len(records) != 3 || records[0].ApplyStatus != domain.LeverageApplyStatusPending ||
		records[0].RollbackStatus != domain.LeverageRollbackStatusPending ||
		records[1].ApplyErrorCode != "LEVERAGE_CONFIRMATION_FAILED" ||
		!strings.Contains(strings.ToLower(records[1].ApplyErrorMessage), "confirmation") ||
		records[2].RollbackStatus != domain.LeverageRollbackStatusRolledBack {
		t.Fatalf("confirmation failure journal = %+v", records)
	}
}

// Releasing recovery admission, hiding the original apply error, emitting
// multiple notifications, or leaking credential material would fail here.
func TestStrategyLeverageCommitRollbackFailureKeepsAdmissionAndNotifiesOnce(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-secret"}})
	harness.leverage.current = map[string]int32{"BTCUSDT": 2, "ETHUSDT": 3, "ZECUSDT": 4}
	harness.leverage.setErrors[strategyLeverageSetKey("ZECUSDT", 5)] = adapter.Error{Code: "BINANCE_HTTP", Message: "apply failed"}
	harness.leverage.setErrors[strategyLeverageSetKey("ETHUSDT", 3)] = adapter.Error{Code: "BINANCE_HTTP", Message: "rollback failed"}
	harness.sender.err = errors.New("expected Telegram delivery failure")

	resp, err := harness.service.CommitStrategySessionStart(context.Background(), strategyLeverageStartRequest(
		"launch-rollback-failure", "session-rollback-failure", 11,
		strategyLeverageSymbol("BTCUSDT", 5), strategyLeverageSymbol("ETHUSDT", 5), strategyLeverageSymbol("ZECUSDT", 5),
	))
	if err != nil {
		t.Fatalf("CommitStrategySessionStart: %v", err)
	}
	if resp.GetOk() || !resp.GetRollbackFailed() || resp.GetCode() != "LEVERAGE_ROLLBACK_FAILED" {
		t.Fatalf("rollback failure response = %+v", resp)
	}
	if findPreflightIssue(resp.GetIssues(), "LEVERAGE_SET_FAILED") == nil || findPreflightIssue(resp.GetIssues(), "LEVERAGE_ROLLBACK_FAILED") == nil {
		t.Fatalf("original and rollback issues = %+v", resp.GetIssues())
	}
	if got := rollbackSymbols(resp.GetTargetResults()); fmt.Sprint(got) != fmt.Sprint([]string{"ZECUSDT", "ETHUSDT", "BTCUSDT"}) {
		t.Fatalf("rollback results = %v", got)
	}
	failures := harness.repo.failuresSnapshot()
	if len(failures) != 1 || failures[0].releaseAdmissions || failures[0].result.State != domain.StrategyLaunchStateRecoveryRequired {
		t.Fatalf("recovery journal = %+v", failures)
	}
	if failures[0].result.PrimaryErrorCode != "LEVERAGE_ROLLBACK_FAILED" || !strings.Contains(strings.ToLower(failures[0].result.PrimaryErrorMessage), "rollback") {
		t.Fatalf("recovery journal error = %q/%q", failures[0].result.PrimaryErrorCode, failures[0].result.PrimaryErrorMessage)
	}
	messages := harness.sender.messagesSnapshot()
	if len(messages) != 1 {
		t.Fatalf("notifications = %d, want 1", len(messages))
	}
	if !strings.Contains(messages[0], "launch-rollback-failure") || !strings.Contains(messages[0], "ETHUSDT") {
		t.Fatalf("rollback notification = %q", messages[0])
	}
	if harness.repo.deliveryStatus != domain.NotificationDeliveryFailed || !strings.Contains(harness.repo.deliveryError, "expected Telegram delivery failure") {
		t.Fatalf("notification delivery status = %q/%q", harness.repo.deliveryStatus, harness.repo.deliveryError)
	}
	if event, ok := harness.repo.outboxSnapshot("launch-rollback-failure"); !ok ||
		event.Status != domain.StrategyLeverageNotificationRetry ||
		event.LastError != "notification delivery failed" || event.AttemptCount != 1 {
		t.Fatalf("durable notification retry = %+v present:%v", event, ok)
	}
	for _, secret := range []string{"fingerprint-secret", "test-api-key", "test-secret"} {
		if strings.Contains(messages[0], secret) {
			t.Fatalf("notification leaks %q: %s", secret, messages[0])
		}
	}
}

func TestStrategyLeverageRollbackRecoveryPersistsOutboxBeforeDeliveryAndDrainsOnce(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-secret"}})
	harness.service.leverageOutbox = nil // simulate a crash boundary before delivery is invoked
	harness.leverage.current = map[string]int32{"BTCUSDT": 2, "ETHUSDT": 3}
	harness.leverage.setErrors[strategyLeverageSetKey("ETHUSDT", 5)] = errors.New("apply failed")
	harness.leverage.setErrors[strategyLeverageSetKey("BTCUSDT", 2)] = errors.New("rollback failed")

	resp, err := harness.service.CommitStrategySessionStart(context.Background(), strategyLeverageStartRequest(
		"launch-crash-window", "session-crash-window", 11,
		strategyLeverageSymbol("BTCUSDT", 5), strategyLeverageSymbol("ETHUSDT", 5),
	))
	if err != nil || resp == nil || resp.GetCode() != "LEVERAGE_ROLLBACK_FAILED" {
		t.Fatalf("crash-window response = resp:%+v err:%v", resp, err)
	}
	if messages := harness.sender.messagesSnapshot(); len(messages) != 0 {
		t.Fatalf("delivery was invoked before simulated crash: %v", messages)
	}
	event, ok := harness.repo.outboxSnapshot("launch-crash-window")
	if !ok || event.Status != domain.StrategyLeverageNotificationPending ||
		event.UserID != serviceTestUserID || event.PortfolioID != 11 ||
		event.OperationID != "launch-crash-window" ||
		fmt.Sprint(event.AffectedSymbols) != fmt.Sprint([]string{"BTCUSDT"}) {
		t.Fatalf("persisted crash-window event = %+v present:%v", event, ok)
	}

	drainer := notification.NewStrategyLeverageOutboxDrainer(harness.repo, harness.service.notifier, notification.StrategyLeverageOutboxConfig{}, time.Now)
	for call := 0; call < 2; call++ {
		if err := drainer.DrainOne(context.Background(), "launch-crash-window"); err != nil {
			t.Fatalf("drain call %d: %v", call+1, err)
		}
	}
	if messages := harness.sender.messagesSnapshot(); len(messages) != 1 {
		t.Fatalf("crash-window sends = %d, want exactly one", len(messages))
	}
	event, _ = harness.repo.outboxSnapshot("launch-crash-window")
	if event.Status != domain.StrategyLeverageNotificationDelivered || event.AttemptCount != 1 {
		t.Fatalf("delivered crash-window event = %+v", event)
	}
}

// Keying admission by Venue ID, acquiring it after exchange mutation, or
// returning admission conflicts as transport errors would make these races fail.
func TestStrategyLeverageCommitAdmissionConcurrency(t *testing.T) {
	t.Run("same Venue target admits exactly one", func(t *testing.T) {
		harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-shared"}})
		harness.leverage.current["BTCUSDT"] = 5
		outcomes := raceStrategyStarts(t, harness.service,
			strategyLeverageStartRequest("launch-race-a", "session-race-a", 11, strategyLeverageSymbol("BTCUSDT", 5)),
			strategyLeverageStartRequest("launch-race-b", "session-race-b", 11, strategyLeverageSymbol("BTCUSDT", 5)),
		)
		assertOneAdmissionWinner(t, outcomes)
	})

	t.Run("two Venues sharing a credential admit exactly one", func(t *testing.T) {
		harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{
			{venueID: 22, fingerprint: "fingerprint-shared"},
			{venueID: 23, fingerprint: "fingerprint-shared"},
		})
		harness.repo.addPortfolioRoute(12, harness.repo.stubRepo.venues[1])
		harness.leverage.current["BTCUSDT"] = 5
		outcomes := raceStrategyStarts(t, harness.service,
			strategyLeverageStartRequest("launch-venue-a", "session-venue-a", 11, strategyLeverageSymbol("BTCUSDT", 5)),
			strategyLeverageStartRequest("launch-venue-b", "session-venue-b", 12, strategyLeverageSymbol("BTCUSDT", 5)),
		)
		assertOneAdmissionWinner(t, outcomes)
	})

	t.Run("non-overlapping symbols both proceed", func(t *testing.T) {
		harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{
			{venueID: 22, fingerprint: "fingerprint-shared"},
			{venueID: 23, fingerprint: "fingerprint-shared"},
		})
		harness.repo.addPortfolioRoute(12, harness.repo.stubRepo.venues[1])
		harness.leverage.current = map[string]int32{"BTCUSDT": 5, "ETHUSDT": 5}
		outcomes := raceStrategyStarts(t, harness.service,
			strategyLeverageStartRequest("launch-symbol-a", "session-symbol-a", 11, strategyLeverageSymbol("BTCUSDT", 5)),
			strategyLeverageStartRequest("launch-symbol-b", "session-symbol-b", 12, strategyLeverageSymbol("ETHUSDT", 5)),
		)
		for _, outcome := range outcomes {
			if outcome.err != nil || outcome.resp == nil || !outcome.resp.GetOk() {
				t.Fatalf("non-overlapping outcome = %+v", outcome)
			}
		}
		if commits := harness.repo.commitsSnapshot(); len(commits) != 2 {
			t.Fatalf("non-overlapping commits = %d, want 2", len(commits))
		}
	})
}

func TestStrategyLeverageCommitBacktestAndSpotOnlyBypassLeverageAdmission(t *testing.T) {
	t.Run("Backtest commits simulated target facts without exchange admission", func(t *testing.T) {
		harness := newStrategyLeverageHarness(t, domain.EnvironmentBacktest, []strategyLeverageVenue{{venueID: 22, fingerprint: "backtest-fingerprint"}})
		req := strategyLeverageStartRequest("launch-backtest", "session-backtest", 11, strategyLeverageSymbol("BTCUSDT", 7))
		req.Session.Environment = int32(domain.EnvironmentLive) // authoritative Portfolio environment wins
		resp, err := harness.service.CommitStrategySessionStart(context.Background(), req)
		if err != nil || resp == nil || !resp.GetOk() {
			t.Fatalf("Backtest start = resp:%+v err:%v", resp, err)
		}
		if get, set := harness.leverage.callCounts(); get != 0 || set != 0 {
			t.Fatalf("Backtest exchange calls = GET:%d SET:%d", get, set)
		}
		begin, record, commit, _, _ := harness.repo.writeCounts()
		if begin != 1 || record != 0 || commit != 1 {
			t.Fatalf("Backtest journal = Begin:%d Record:%d Commit:%d", begin, record, commit)
		}
		committed := harness.repo.commitsSnapshot()[0]
		if committed.session.Environment != domain.EnvironmentBacktest || len(committed.facts) != 1 ||
			committed.facts[0].ConfirmedLeverage != 7 || committed.facts[0].LeverageSource != "strategy_default" {
			t.Fatalf("Backtest committed facts = %+v", committed)
		}
	})

	t.Run("Spot-only commits no leverage facts", func(t *testing.T) {
		harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "spot-fingerprint"}})
		harness.repo.replaceRouteMarket(11, domain.MarketSpot)
		spot := &portfoliov1.RequiredSymbol{
			Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot),
			Symbol: "BTCUSDT", OrderTarget: true,
		}
		req := strategyLeverageStartRequest("launch-spot", "session-spot", 11, spot)
		req.RequiredRoutes[0].Market = int32(domain.MarketSpot)
		meta, metaErr := harness.repo.ResolveVenueRouteMeta(context.Background(), 11, domain.ExchangeBinance, domain.MarketSpot)
		if metaErr != nil {
			t.Fatalf("resolve Spot route: %v", metaErr)
		}
		req.SpotRiskSnapshots = []*portfoliov1.SpotRiskFactSnapshot{{
			SnapshotId: spotRiskSnapshotID("session-spot", meta, "BTCUSDT"),
			VenueId:    meta.VenueID, Exchange: int32(meta.Exchange),
			Environment: int32(meta.Environment), Market: int32(domain.MarketSpot),
			Symbol: "BTCUSDT", CapturedAt: timestamppb.Now(),
			Metadata: &portfoliov1.SpotSymbolMetadata{
				Symbol: "BTCUSDT", Status: "TRADING", BaseAsset: "BTC", QuoteAsset: "USDT",
				BaseAssetPrecision: 8, QuoteAssetPrecision: 8, SpotTradingAllowed: true,
				PermissionSets: []*portfoliov1.SpotSymbolPermissionSet{{Alternatives: []string{"SPOT"}}},
			},
		}}
		resp, err := harness.service.CommitStrategySessionStart(context.Background(), req)
		if err != nil || resp == nil || !resp.GetOk() {
			t.Fatalf("Spot-only start = resp:%+v err:%v", resp, err)
		}
		if len(resp.GetConfirmedTargetFacts()) != 0 || len(resp.GetTargetResults()) != 0 {
			t.Fatalf("Spot-only leverage response = %+v", resp)
		}
		begin, record, commit, _, _ := harness.repo.writeCounts()
		committed := harness.repo.commitsSnapshot()[0]
		if begin != 1 || record != 0 || commit != 1 || len(committed.facts) != 0 || len(committed.spotFacts) != 1 {
			t.Fatalf("Spot-only journal = Begin:%d Record:%d Commit:%d", begin, record, commit)
		}
	})
}

func TestStrategyLeverageCommitFailsClosedForUnsupportedExecution(t *testing.T) {
	for _, tc := range []struct {
		name        string
		environment domain.Environment
		exchange    domain.Exchange
		market      domain.Market
		wantCode    string
	}{
		{name: "OKX Futures", environment: domain.EnvironmentDemo, exchange: domain.ExchangeOKX, market: domain.MarketPerpetualFutures, wantCode: "UNSUPPORTED_EXECUTION"},
		{name: "OKX Spot", environment: domain.EnvironmentDemo, exchange: domain.ExchangeOKX, market: domain.MarketSpot, wantCode: "UNSUPPORTED_EXECUTION"},
		{name: "environment 2", environment: domain.EnvironmentLive, exchange: domain.ExchangeBinance, market: domain.MarketPerpetualFutures, wantCode: "LIVE_EXECUTION_ROLLOUT_GUARDED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			harness := newStrategyLeverageHarness(t, tc.environment, []strategyLeverageVenue{{venueID: 22, fingerprint: "guarded-fingerprint"}})
			harness.repo.replaceRouteExchange(11, tc.exchange)
			if tc.market != domain.MarketPerpetualFutures {
				harness.repo.replaceRouteMarket(11, tc.market)
			}
			symbol := strategyLeverageSymbol("BTCUSDT", 5)
			symbol.Exchange = int32(tc.exchange)
			symbol.Market = int32(tc.market)
			if tc.market == domain.MarketSpot {
				symbol.EffectiveLeverage = 0
				symbol.LeverageSource = ""
			}
			req := strategyLeverageStartRequest("launch-guarded", "session-guarded", 11, symbol)
			req.RequiredRoutes[0].Exchange = int32(tc.exchange)
			req.RequiredRoutes[0].Market = int32(tc.market)
			resp, err := harness.service.CommitStrategySessionStart(context.Background(), req)
			if err != nil {
				t.Fatalf("guarded start transport error = %v", err)
			}
			if resp.GetOk() || resp.GetCode() != tc.wantCode || len(resp.GetIssues()) != 1 {
				t.Fatalf("guarded response = %+v", resp)
			}
			begin, record, commit, fail, save := harness.repo.writeCounts()
			if begin != 0 || record != 0 || commit != 0 || fail != 0 || save != 0 {
				t.Fatalf("guarded writes = %d/%d/%d/%d/%d", begin, record, commit, fail, save)
			}
		})
	}
}

func TestStrategyLeverageCommitRejectsLeverageOnNonOrderTarget(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
	nonOrderTarget := strategyLeverageSymbol("BTCUSDT", 5)
	nonOrderTarget.OrderTarget = false

	resp, err := harness.service.CommitStrategySessionStart(context.Background(), strategyLeverageStartRequest(
		"launch-invalid-intent", "session-invalid-intent", 11, nonOrderTarget,
	))
	if err != nil {
		t.Fatalf("invalid intent transport error = %v", err)
	}
	if resp.GetOk() || resp.GetCode() != "INVALID_LEVERAGE_TARGET" {
		t.Fatalf("invalid intent response = %+v", resp)
	}
	begin, record, commit, fail, save := harness.repo.writeCounts()
	if begin != 0 || record != 0 || commit != 0 || fail != 0 || save != 0 {
		t.Fatalf("invalid intent writes = %d/%d/%d/%d/%d", begin, record, commit, fail, save)
	}
}

// A repository commit failure after exchange confirmation must not strand the
// changed exchange value while returning a transport error.
func TestStrategyLeverageCommitRepositoryFailureRollsBackBeforeTransportError(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
	harness.leverage.current["BTCUSDT"] = 3
	harness.repo.commitErr = errors.New("expected atomic commit failure")

	resp, err := harness.service.CommitStrategySessionStart(context.Background(), strategyLeverageStartRequest(
		"launch-commit-failure", "session-commit-failure", 11, strategyLeverageSymbol("BTCUSDT", 5),
	))
	if resp != nil || status.Code(err) != codes.Unavailable {
		t.Fatalf("commit failure = resp:%+v err:%v", resp, err)
	}
	if got := harness.leverage.callLogSnapshot(); fmt.Sprint(got) != fmt.Sprint([]string{
		"GET BTCUSDT 5", "SET BTCUSDT 5", "GET BTCUSDT 5", "SET BTCUSDT 3", "GET BTCUSDT 3",
	}) {
		t.Fatalf("commit failure exchange order = %v", got)
	}
	failures := harness.repo.failuresSnapshot()
	if len(failures) != 1 || !failures[0].releaseAdmissions || failures[0].result.State != domain.StrategyLaunchStateFailed {
		t.Fatalf("commit failure journal = %+v", failures)
	}
}

func TestStrategyLeveragePrePOSTJournalFailureMakesNoExchangeMutation(t *testing.T) {
	harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
	harness.leverage.current["BTCUSDT"] = 3
	harness.repo.recordErr = errors.New("expected journal failure")

	resp, err := harness.service.CommitStrategySessionStart(context.Background(), strategyLeverageStartRequest(
		"launch-journal-failure", "session-journal-failure", 11, strategyLeverageSymbol("BTCUSDT", 5),
	))
	if resp != nil || status.Code(err) != codes.Unavailable {
		t.Fatalf("journal failure = resp:%+v err:%v", resp, err)
	}
	if got := harness.leverage.callLogSnapshot(); fmt.Sprint(got) != fmt.Sprint([]string{"GET BTCUSDT 5"}) {
		t.Fatalf("journal failure exchange order = %v", got)
	}
	failures := harness.repo.failuresSnapshot()
	if len(failures) != 1 || !failures[0].releaseAdmissions || failures[0].result.State != domain.StrategyLaunchStateFailed {
		t.Fatalf("journal failure cleanup = %+v", failures)
	}
}

func TestStrategyLeverageCommitRouteResolutionErrorTaxonomy(t *testing.T) {
	t.Run("missing route is a structured expected failure", func(t *testing.T) {
		harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
		harness.repo.resolveErr = repository.ErrNotFound
		resp, err := harness.service.CommitStrategySessionStart(context.Background(), strategyLeverageStartRequest(
			"launch-route-missing", "session-route-missing", 11, strategyLeverageSymbol("BTCUSDT", 5),
		))
		if err != nil || resp == nil || resp.GetOk() || resp.GetCode() != "VENUE_MISSING" {
			t.Fatalf("missing route = resp:%+v err:%v", resp, err)
		}
	})

	t.Run("repository failure is a transport error", func(t *testing.T) {
		harness := newStrategyLeverageHarness(t, domain.EnvironmentDemo, []strategyLeverageVenue{{venueID: 22, fingerprint: "fingerprint-a"}})
		harness.repo.resolveErr = errors.New("expected repository outage")
		resp, err := harness.service.CommitStrategySessionStart(context.Background(), strategyLeverageStartRequest(
			"launch-route-outage", "session-route-outage", 11, strategyLeverageSymbol("BTCUSDT", 5),
		))
		if resp != nil || status.Code(err) != codes.Unavailable {
			t.Fatalf("route repository outage = resp:%+v err:%v", resp, err)
		}
	})
}

type strategyStartOutcome struct {
	resp *portfoliov1.CommitStrategySessionStartResponse
	err  error
}

func raceStrategyStarts(t *testing.T, service *PortfolioGRPCService, requests ...*portfoliov1.CommitStrategySessionStartRequest) []strategyStartOutcome {
	t.Helper()
	start := make(chan struct{})
	outcomes := make(chan strategyStartOutcome, len(requests))
	var ready sync.WaitGroup
	ready.Add(len(requests))
	for _, request := range requests {
		request := request
		go func() {
			ready.Done()
			<-start
			resp, err := service.CommitStrategySessionStart(context.Background(), request)
			outcomes <- strategyStartOutcome{resp: resp, err: err}
		}()
	}
	ready.Wait()
	close(start)
	result := make([]strategyStartOutcome, 0, len(requests))
	for range requests {
		result = append(result, <-outcomes)
	}
	return result
}

func assertOneAdmissionWinner(t *testing.T, outcomes []strategyStartOutcome) {
	t.Helper()
	var okCount, conflictCount int
	var codes []string
	for _, outcome := range outcomes {
		if outcome.err != nil {
			t.Fatalf("admission transport error = %v", outcome.err)
		}
		if outcome.resp.GetOk() {
			okCount++
		} else {
			conflictCount++
			codes = append(codes, outcome.resp.GetCode())
		}
	}
	sort.Strings(codes)
	if okCount != 1 || conflictCount != 1 || fmt.Sprint(codes) != fmt.Sprint([]string{"LEVERAGE_ADMISSION_CONFLICT"}) {
		t.Fatalf("admission outcomes = ok:%d conflict:%d codes:%v", okCount, conflictCount, codes)
	}
}

func rollbackSymbols(results []*portfoliov1.FuturesLeverageTargetResult) []string {
	var symbols []string
	for _, result := range results {
		if result.GetStatus() == "rolled_back" || result.GetStatus() == "rollback_failed" {
			symbols = append(symbols, result.GetSymbol())
		}
	}
	return symbols
}

type strategyLeverageVenue struct {
	venueID     int64
	fingerprint string
}

type strategyLeverageHarness struct {
	service       *PortfolioGRPCService
	repo          *strategyLeverageRepo
	leverage      *strategyLeverageManager
	modes         *strategyFuturesModeReader
	credential    *strategyCredentialValidator
	exchangeCalls *strategyExchangeCallRecorder
	sender        *strategyLeverageNotificationSender
}

func newStrategyLeverageHarness(t *testing.T, environment domain.Environment, venueDefs []strategyLeverageVenue) *strategyLeverageHarness {
	t.Helper()
	const portfolioID int64 = 11
	creds, err := credential.NewManager("12345678901234567890123456789012", "test-v1")
	if err != nil {
		t.Fatalf("credential manager: %v", err)
	}
	encrypted, err := creds.Encrypt(`{"api_secret":"test-secret"}`)
	if err != nil {
		t.Fatalf("encrypt credential: %v", err)
	}
	venues := make([]domain.Venue, 0, len(venueDefs))
	for _, def := range venueDefs {
		venues = append(venues, domain.Venue{
			VenueID: def.venueID, UserID: serviceTestUserID, PortfolioID: pointerTo(portfolioID),
			Environment: environment, Exchange: domain.ExchangeBinance,
			Market: domain.MarketPerpetualFutures, Status: domain.VenueStatusActive,
			APIKey: "test-api-key", CredentialInfo: encrypted,
			CredentialFingerprint: def.fingerprint,
			MarginMode:            domain.MarginModeCross, PositionMode: domain.PositionModeOneWay,
		})
	}
	repo := &strategyLeverageRepo{stubRepo: stubRepo{
		portfolio: domain.Portfolio{
			PortfolioID: portfolioID, UserID: serviceTestUserID,
			Environment: environment, Status: domain.PortfolioStatusActive,
		},
		venues: venues,
		users: map[string]domain.User{
			"notification-user": {ID: serviceTestUserID, PlanCode: "pro"},
		},
		notificationSettings: domain.NotificationSettings{UserID: serviceTestUserID, Enabled: true, SystemEnabled: true},
		notificationChannel: domain.NotificationChannel{
			UserID: serviceTestUserID, Channel: domain.NotificationChannelTelegram,
			Status: domain.NotificationChannelStatusBound, TargetID: "test-chat",
		},
		notificationPlan: domain.NotificationPlan{
			PlanCode: "pro", NotificationEnabled: true, AllowSystem: true,
		},
	}, portfolios: make(map[int64]domain.Portfolio), routeMetas: make(map[string]domain.VenueRouteMeta)}
	repo.portfolios[portfolioID] = repo.stubRepo.portfolio
	if len(venues) > 0 {
		repo.addPortfolioRoute(portfolioID, venues[0])
	}
	exchangeCalls := &strategyExchangeCallRecorder{}
	leverage := &strategyLeverageManager{
		current: make(map[string]int32), getErrors: make(map[string]error), getValues: make(map[string][]int32), setErrors: make(map[string]error),
		exchangeCalls: exchangeCalls,
	}
	modes := &strategyFuturesModeReader{
		positionMode: "one_way", marginModes: map[string]string{"BTCUSDT": "cross", "ETHUSDT": "cross", "ZECUSDT": "cross"},
		marginErrors: make(map[string]error), exchangeCalls: exchangeCalls,
	}
	credentialValidator := &strategyCredentialValidator{environment: environment}
	registry := adapter.NewRegistry()
	registry.Register(adapter.ImplementationRoute{
		Exchange: domain.ExchangeBinance, Environment: environment,
		Market: domain.MarketPerpetualFutures,
	}, preflightFactory{
		credentialValidator: credentialValidator,
		symbolRulesReader: preflightSymbolRulesReader{rules: adapter.SymbolRules{
			Symbols: []adapter.SymbolRule{{Symbol: "BTCUSDT"}, {Symbol: "ETHUSDT"}, {Symbol: "ZECUSDT"}},
		}},
		leverageManager: leverage, futuresModeReader: modes,
	})
	sender := &strategyLeverageNotificationSender{}
	notifier := notification.NewService(repo, sender, notification.Config{}, time.Now)
	outboxDrainer := notification.NewStrategyLeverageOutboxDrainer(repo, notifier, notification.StrategyLeverageOutboxConfig{}, time.Now)
	return &strategyLeverageHarness{
		service: NewPortfolioGRPCService(repo, nil, nil, nil, notifier, WithCredentialManager(creds), WithExchangeRegistry(registry), WithStrategyLeverageOutboxDrainer(outboxDrainer)),
		repo:    repo, leverage: leverage, modes: modes, credential: credentialValidator, exchangeCalls: exchangeCalls, sender: sender,
	}
}

func strategyLeveragePreflightRequest(leverage uint32, symbols ...string) *portfoliov1.PreflightStrategySessionRequest {
	required := make([]*portfoliov1.RequiredSymbol, 0, len(symbols))
	for _, symbol := range symbols {
		required = append(required, &portfoliov1.RequiredSymbol{
			Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketPerpetualFutures),
			Symbol: symbol, OrderTarget: true, EffectiveLeverage: leverage,
			LeverageSource: "strategy_default", RequiredMarginMode: "cross",
		})
	}
	return &portfoliov1.PreflightStrategySessionRequest{
		UserId: serviceTestUserID, PortfolioId: 11,
		RequiredRoutes: []*portfoliov1.RequiredRoute{{
			Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketPerpetualFutures),
			RequiredPositionMode: "one_way",
		}},
		RequiredSymbols: required,
	}
}

func strategyLeverageSymbol(symbol string, leverage uint32) *portfoliov1.RequiredSymbol {
	return &portfoliov1.RequiredSymbol{
		Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketPerpetualFutures),
		Symbol: symbol, OrderTarget: true, EffectiveLeverage: leverage,
		LeverageSource: "strategy_default", RequiredMarginMode: "cross",
	}
}

func strategyLeverageStartRequest(operationID, sessionID string, portfolioID int64, symbols ...*portfoliov1.RequiredSymbol) *portfoliov1.CommitStrategySessionStartRequest {
	return &portfoliov1.CommitStrategySessionStartRequest{
		LaunchOperationId: operationID,
		Session: &portfoliov1.SaveSessionRequest{
			SessionId: sessionID, UserId: serviceTestUserID, PortfolioId: portfolioID,
			StrategyId: 41, Environment: int32(domain.EnvironmentDemo), Interval: "1m",
			RuntimeId: "runtime-authoritative", RuntimeSource: "hosted", RuntimeName: "runtime-name",
			RuntimeVersion: "1.0.0", SessionName: "worker-independent", InitialStatus: "pending",
		},
		RequiredRoutes: []*portfoliov1.RequiredRoute{{
			Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketPerpetualFutures),
			RequiredPositionMode: "one_way",
		}},
		RequiredSymbols: symbols,
	}
}

func pointerTo[T any](value T) *T { return &value }

type strategyLeverageRepo struct {
	stubRepo
	mu                           sync.Mutex
	beginCalls                   int
	beginOperations              []domain.StrategyLaunchOperation
	records                      []domain.LeverageApplyAttempt
	commits                      []strategyLeverageCommit
	failures                     []strategyLeverageFailure
	saveCalls                    int
	admissions                   map[string]string
	portfolios                   map[int64]domain.Portfolio
	routeMetas                   map[string]domain.VenueRouteMeta
	commitErr                    error
	recordErr                    error
	resolveErr                   error
	outbox                       map[string]domain.StrategyLeverageNotification
	rejectDeadFailureContext     bool
	requireBoundedFailureContext bool
	expectedFailureContextValue  any
}

type strategyLeverageCommit struct {
	operationID string
	session     domain.StrategySession
	facts       []domain.SessionTargetFact
	spotFacts   []orderrisk.StoredSpotRiskFact
}

type strategyLeverageFailure struct {
	operationID       string
	result            domain.StrategyLaunchOperation
	releaseAdmissions bool
}

func strategyRouteMetaKey(portfolioID int64, exchange domain.Exchange, market domain.Market) string {
	return fmt.Sprintf("%d:%d:%d", portfolioID, exchange, market)
}

func strategyRouteMetaFromVenue(portfolioID int64, venue domain.Venue) domain.VenueRouteMeta {
	return domain.VenueRouteMeta{
		PortfolioID: portfolioID, VenueID: venue.VenueID, UserID: venue.UserID,
		Environment: venue.Environment, Exchange: venue.Exchange, Market: venue.Market,
		MarginMode: venue.MarginMode, PositionMode: venue.PositionMode,
		APIKey: venue.APIKey, CredentialInfo: venue.CredentialInfo,
		CredentialFingerprint: venue.CredentialFingerprint,
	}
}

func (r *strategyLeverageRepo) addPortfolioRoute(portfolioID int64, venue domain.Venue) {
	r.mu.Lock()
	defer r.mu.Unlock()
	portfolio := r.stubRepo.portfolio
	portfolio.PortfolioID = portfolioID
	r.portfolios[portfolioID] = portfolio
	venue.PortfolioID = pointerTo(portfolioID)
	r.routeMetas[strategyRouteMetaKey(portfolioID, venue.Exchange, venue.Market)] = strategyRouteMetaFromVenue(portfolioID, venue)
}

func (r *strategyLeverageRepo) replaceRouteMarket(portfolioID int64, market domain.Market) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, meta := range r.routeMetas {
		if meta.PortfolioID != portfolioID {
			continue
		}
		delete(r.routeMetas, key)
		meta.Market = market
		r.routeMetas[strategyRouteMetaKey(portfolioID, meta.Exchange, market)] = meta
		return
	}
}

func (r *strategyLeverageRepo) replaceRouteExchange(portfolioID int64, exchange domain.Exchange) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, meta := range r.routeMetas {
		if meta.PortfolioID != portfolioID {
			continue
		}
		delete(r.routeMetas, key)
		meta.Exchange = exchange
		r.routeMetas[strategyRouteMetaKey(portfolioID, exchange, meta.Market)] = meta
		return
	}
}

func (r *strategyLeverageRepo) GetPortfolio(_ context.Context, portfolioID, userID int64) (domain.Portfolio, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	portfolio, ok := r.portfolios[portfolioID]
	if !ok || (userID > 0 && portfolio.UserID != userID) {
		return domain.Portfolio{}, repository.ErrNotFound
	}
	return portfolio, nil
}

func (r *strategyLeverageRepo) ResolveVenueRouteMeta(_ context.Context, portfolioID int64, exchange domain.Exchange, market domain.Market) (domain.VenueRouteMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.resolveErr != nil {
		return domain.VenueRouteMeta{}, r.resolveErr
	}
	meta, ok := r.routeMetas[strategyRouteMetaKey(portfolioID, exchange, market)]
	if !ok {
		return domain.VenueRouteMeta{}, repository.ErrNotFound
	}
	return meta, nil
}

func (r *strategyLeverageRepo) BeginStrategyLaunch(_ context.Context, operation domain.StrategyLaunchOperation, intents []domain.TargetAdmission) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.admissions == nil {
		r.admissions = make(map[string]string)
	}
	// A real resume atomically supersedes the prior session's target admissions
	// before it admits the replacement launch. Model that repository seam here so
	// the Resume mode-gate test reaches the same exchange check as production.
	if operation.ResumeSessionID != "" {
		for _, commit := range r.commits {
			if commit.session.SessionID != operation.ResumeSessionID {
				continue
			}
			for key, holder := range r.admissions {
				if holder == commit.operationID {
					delete(r.admissions, key)
				}
			}
			break
		}
	}
	keys := make([]string, 0, len(intents))
	for _, intent := range intents {
		key := strategyAdmissionKey(intent)
		if holder := r.admissions[key]; holder != "" && holder != operation.OperationID {
			return repository.ErrConflict
		}
		keys = append(keys, key)
	}
	r.beginCalls++
	r.beginOperations = append(r.beginOperations, operation)
	for _, key := range keys {
		r.admissions[key] = operation.OperationID
	}
	return nil
}

func (r *strategyLeverageRepo) beginOperationsSnapshot() []domain.StrategyLaunchOperation {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]domain.StrategyLaunchOperation(nil), r.beginOperations...)
}

func strategyAdmissionKey(intent domain.TargetAdmission) string {
	return fmt.Sprintf("%d:%d:%s:%d:%s", intent.Exchange, intent.Environment,
		strings.TrimSpace(intent.CredentialFingerprint), intent.Market,
		strings.ToUpper(strings.TrimSpace(intent.Symbol)))
}

func (r *strategyLeverageRepo) RecordLeverageAttempt(_ context.Context, attempt domain.LeverageApplyAttempt) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.recordErr != nil {
		return r.recordErr
	}
	r.records = append(r.records, attempt)
	return nil
}

func (r *strategyLeverageRepo) CommitStrategyLaunch(_ context.Context, operationID string, session domain.StrategySession, facts []domain.SessionTargetFact, spotFacts []orderrisk.StoredSpotRiskFact) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.commitErr != nil {
		return r.commitErr
	}
	r.commits = append(r.commits, strategyLeverageCommit{
		operationID: operationID, session: session,
		facts:     append([]domain.SessionTargetFact(nil), facts...),
		spotFacts: append([]orderrisk.StoredSpotRiskFact(nil), spotFacts...),
	})
	return nil
}

func (r *strategyLeverageRepo) FailStrategyLaunch(ctx context.Context, operationID string, result domain.StrategyLaunchOperation, releaseAdmissions bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.rejectDeadFailureContext && ctx.Err() != nil {
		return fmt.Errorf("failure cleanup received dead context: %w", ctx.Err())
	}
	if r.requireBoundedFailureContext {
		if _, ok := ctx.Deadline(); !ok {
			return errors.New("failure cleanup context is not bounded")
		}
		if got := ctx.Value(strategyCleanupContextKey{}); got != r.expectedFailureContextValue {
			return fmt.Errorf("failure cleanup context value = %v, want %v", got, r.expectedFailureContextValue)
		}
	}
	r.failures = append(r.failures, strategyLeverageFailure{
		operationID: operationID, result: result, releaseAdmissions: releaseAdmissions,
	})
	if releaseAdmissions {
		for key, holder := range r.admissions {
			if holder == operationID {
				delete(r.admissions, key)
			}
		}
	}
	return nil
}

func (r *strategyLeverageRepo) FailStrategyLaunchWithNotification(_ context.Context, operationID string, result domain.StrategyLaunchOperation, event domain.StrategyLeverageNotification) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.outbox == nil {
		r.outbox = make(map[string]domain.StrategyLeverageNotification)
	}
	if existing, ok := r.outbox[event.DedupeKey]; ok {
		if existing.OperationID != event.OperationID || existing.UserID != event.UserID ||
			existing.PortfolioID != event.PortfolioID || existing.EventType != event.EventType ||
			fmt.Sprint(existing.AffectedSymbols) != fmt.Sprint(event.AffectedSymbols) {
			return repository.ErrConflict
		}
	} else {
		event.Status = domain.StrategyLeverageNotificationPending
		event.NextAttemptAt = time.Now().UTC()
		r.outbox[event.DedupeKey] = event
	}
	r.failures = append(r.failures, strategyLeverageFailure{
		operationID: operationID, result: result, releaseAdmissions: false,
	})
	return nil
}

func (r *strategyLeverageRepo) ClaimStrategyLeverageNotification(_ context.Context, dedupeKey string, now, staleBefore time.Time) (domain.StrategyLeverageNotification, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	event, ok := r.outbox[dedupeKey]
	if !ok || event.Status == domain.StrategyLeverageNotificationDelivered ||
		(event.Status == domain.StrategyLeverageNotificationRetry && event.NextAttemptAt.After(now)) ||
		(event.Status == domain.StrategyLeverageNotificationDelivering && event.ClaimedAt != nil && event.ClaimedAt.After(staleBefore)) {
		return domain.StrategyLeverageNotification{}, repository.ErrNotFound
	}
	event.Status = domain.StrategyLeverageNotificationDelivering
	event.ClaimToken = "test-claim"
	event.AttemptCount++
	claimedAt := now
	event.ClaimedAt = &claimedAt
	r.outbox[dedupeKey] = event
	return event, nil
}

func (r *strategyLeverageRepo) ListStrategyLeverageNotificationsDue(_ context.Context, _ time.Time, _ time.Time, _ int) ([]string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	keys := make([]string, 0, len(r.outbox))
	for key := range r.outbox {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys, nil
}

func (r *strategyLeverageRepo) CompleteStrategyLeverageNotification(_ context.Context, dedupeKey, claimToken string, delivered bool, lastError string, nextAttemptAt, completedAt time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	event, ok := r.outbox[dedupeKey]
	if !ok || event.Status != domain.StrategyLeverageNotificationDelivering || event.ClaimToken != claimToken {
		return repository.ErrConflict
	}
	event.ClaimToken = ""
	event.ClaimedAt = nil
	event.LastError = lastError
	if delivered {
		event.Status = domain.StrategyLeverageNotificationDelivered
		event.DeliveredAt = &completedAt
	} else {
		event.Status = domain.StrategyLeverageNotificationRetry
		event.NextAttemptAt = nextAttemptAt
	}
	r.outbox[dedupeKey] = event
	return nil
}

func (r *strategyLeverageRepo) SaveSession(context.Context, domain.StrategySession) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.saveCalls++
	return nil
}

func (r *strategyLeverageRepo) writeCounts() (begin, record, commit, fail, save int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.beginCalls, len(r.records), len(r.commits), len(r.failures), r.saveCalls
}

func (r *strategyLeverageRepo) commitsSnapshot() []strategyLeverageCommit {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]strategyLeverageCommit(nil), r.commits...)
}

func (r *strategyLeverageRepo) failuresSnapshot() []strategyLeverageFailure {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]strategyLeverageFailure(nil), r.failures...)
}

func (r *strategyLeverageRepo) admissionsSnapshot() map[string]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make(map[string]string, len(r.admissions))
	for key, value := range r.admissions {
		result[key] = value
	}
	return result
}

func (r *strategyLeverageRepo) recordsSnapshot() []domain.LeverageApplyAttempt {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]domain.LeverageApplyAttempt(nil), r.records...)
}

func (r *strategyLeverageRepo) outboxSnapshot(dedupeKey string) (domain.StrategyLeverageNotification, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	event, ok := r.outbox[dedupeKey]
	return event, ok
}

type strategyLeverageManager struct {
	mu            sync.Mutex
	current       map[string]int32
	getCalls      []adapter.FuturesLeverageRequest
	setCalls      []adapter.FuturesLeverageRequest
	callLog       []string
	getErrors     map[string]error
	getValues     map[string][]int32
	setErrors     map[string]error
	beforeSet     func(adapter.FuturesLeverageRequest) error
	exchangeCalls *strategyExchangeCallRecorder
}

func (m *strategyLeverageManager) GetFuturesLeverage(_ context.Context, req adapter.FuturesLeverageRequest) (adapter.FuturesLeverageState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.getCalls = append(m.getCalls, req)
	m.callLog = append(m.callLog, fmt.Sprintf("GET %s %d", req.Symbol, req.Leverage))
	if m.exchangeCalls != nil {
		m.exchangeCalls.record("get-leverage:" + req.Symbol)
	}
	if err := m.getErrors[req.Symbol]; err != nil {
		delete(m.getErrors, req.Symbol)
		return adapter.FuturesLeverageState{}, err
	}
	if values := m.getValues[req.Symbol]; len(values) > 0 {
		value := values[0]
		m.getValues[req.Symbol] = values[1:]
		return adapter.FuturesLeverageState{Symbol: req.Symbol, Leverage: value, MarginType: "cross"}, nil
	}
	return adapter.FuturesLeverageState{Symbol: req.Symbol, Leverage: m.current[req.Symbol], MarginType: "cross"}, nil
}

func (m *strategyLeverageManager) SetFuturesLeverage(_ context.Context, req adapter.FuturesLeverageRequest) (adapter.FuturesLeverageState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.setCalls = append(m.setCalls, req)
	m.callLog = append(m.callLog, fmt.Sprintf("SET %s %d", req.Symbol, req.Leverage))
	if m.exchangeCalls != nil {
		m.exchangeCalls.record("set-leverage:" + req.Symbol)
	}
	if m.beforeSet != nil {
		if err := m.beforeSet(req); err != nil {
			return adapter.FuturesLeverageState{}, err
		}
	}
	if err := m.setErrors[strategyLeverageSetKey(req.Symbol, req.Leverage)]; err != nil {
		return adapter.FuturesLeverageState{}, err
	}
	m.current[req.Symbol] = req.Leverage
	return adapter.FuturesLeverageState{Symbol: req.Symbol, Leverage: req.Leverage, MarginType: "cross"}, nil
}

func (m *strategyLeverageManager) callCounts() (get, set int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.getCalls), len(m.setCalls)
}

func (m *strategyLeverageManager) callLogSnapshot() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.callLog...)
}

func strategyLeverageSetKey(symbol string, leverage int32) string {
	return fmt.Sprintf("%s:%d", strings.ToUpper(strings.TrimSpace(symbol)), leverage)
}

type strategyExchangeCallRecorder struct {
	mu    sync.Mutex
	calls []string
}

func (r *strategyExchangeCallRecorder) record(call string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, call)
}

func (r *strategyExchangeCallRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.calls...)
}

type strategyCredentialValidator struct {
	mu          sync.Mutex
	environment domain.Environment
	calls       []string
}

func (v *strategyCredentialValidator) ValidateCredential(_ context.Context, raw json.RawMessage) (adapter.ParsedCredential, error) {
	v.mu.Lock()
	v.calls = append(v.calls, string(raw))
	v.mu.Unlock()
	return adapter.ParsedCredential{Exchange: domain.ExchangeBinance, Environment: v.environment, Raw: raw}, nil
}

func (v *strategyCredentialValidator) callsSnapshot() []string {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]string(nil), v.calls...)
}

type strategyFuturesModeReader struct {
	mu            sync.Mutex
	positionMode  string
	positionErr   error
	marginModes   map[string]string
	marginErrors  map[string]error
	callLog       []string
	exchangeCalls *strategyExchangeCallRecorder
	positionHook  func(context.Context) error
}

func (r *strategyFuturesModeReader) GetFuturesPositionMode(ctx context.Context, _ adapter.FuturesModeRequest) (string, error) {
	r.mu.Lock()
	r.callLog = append(r.callLog, "get-position-mode")
	if r.exchangeCalls != nil {
		r.exchangeCalls.record("get-position-mode")
	}
	mode, err, hook := r.positionMode, r.positionErr, r.positionHook
	r.mu.Unlock()
	if hook != nil {
		return "", hook(ctx)
	}
	return mode, err
}

type strategyRejectingCredentialValidator struct{}

func (strategyRejectingCredentialValidator) ValidateCredential(context.Context, json.RawMessage) (adapter.ParsedCredential, error) {
	return adapter.ParsedCredential{}, errors.New("invalid stored credential")
}

func (r *strategyFuturesModeReader) GetFuturesSymbolMarginMode(_ context.Context, req adapter.FuturesModeRequest) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	symbol := strings.ToUpper(strings.TrimSpace(req.Symbol))
	call := "get-margin-mode:" + symbol
	r.callLog = append(r.callLog, call)
	if r.exchangeCalls != nil {
		r.exchangeCalls.record(call)
	}
	return r.marginModes[symbol], r.marginErrors[symbol]
}

func (r *strategyFuturesModeReader) callLogSnapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.callLog...)
}

type strategyLeverageNotificationSender struct {
	mu       sync.Mutex
	messages []string
	err      error
}

func (s *strategyLeverageNotificationSender) SendMessage(_ context.Context, chatID, text string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messages = append(s.messages, chatID+":"+text)
	return s.err
}

func (s *strategyLeverageNotificationSender) messagesSnapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.messages...)
}

package capability

import (
	"testing"

	"github.com/hushine-tech/core-service/internal/config"
	"github.com/hushine-tech/core-service/internal/domain"
)

func TestSpotUSDTCapabilitiesDefaultFalseAndLiveCannotBeEnabled(t *testing.T) {
	policy := NewPolicy(config.SpotUSDTFlags{})
	got := policy.Snapshot()
	for _, name := range []string{
		"backtest_spot_usdt", "demo_spot_usdt", "offline_spot_usdt", "live_spot_usdt",
	} {
		state := got[name]
		wantCode := "SPOT_CAPABILITY_DISABLED"
		if name == "live_spot_usdt" {
			wantCode = "SPOT_LIVE_ROLLOUT_GUARD"
		}
		if state.Configured || state.Effective || state.Capability != name || state.Code != wantCode {
			t.Fatalf("%s unexpectedly enabled: %#v", name, state)
		}
	}

	policy = NewPolicy(config.SpotUSDTFlags{Live: true})
	if state := policy.Snapshot()["live_spot_usdt"]; !state.Configured || state.Effective || state.Code != "SPOT_LIVE_ROLLOUT_GUARD" {
		t.Fatalf("live decision = %#v", state)
	}
}

func TestSpotUSDTCapabilitiesEachFlagIsIndependent(t *testing.T) {
	tests := []struct {
		name  string
		flags config.SpotUSDTFlags
	}{
		{name: "backtest_spot_usdt", flags: config.SpotUSDTFlags{Backtest: true}},
		{name: "demo_spot_usdt", flags: config.SpotUSDTFlags{Demo: true}},
		{name: "offline_spot_usdt", flags: config.SpotUSDTFlags{Offline: true}},
		{name: "live_spot_usdt", flags: config.SpotUSDTFlags{Live: true}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := NewPolicy(tc.flags).Snapshot()
			for name, state := range snapshot {
				if state.Configured != (name == tc.name) {
					t.Fatalf("%s configured=%v snapshot=%#v", name, state.Configured, snapshot)
				}
				wantEffective := name == tc.name && name != "live_spot_usdt"
				if state.Effective != wantEffective {
					t.Fatalf("%s effective=%v want=%v", name, state.Effective, wantEffective)
				}
			}
		})
	}
}

func TestDisabledDemoAllowsOnlyOwnedActiveSessionDrain(t *testing.T) {
	policy := NewPolicy(config.SpotUSDTFlags{})
	if got := policy.Check(domain.EnvironmentDemo, SpotActionOrder, true); got.Effective {
		t.Fatalf("ordinary order admitted: %#v", got)
	}
	if got := policy.Check(domain.EnvironmentDemo, SpotActionClose, true); !got.Effective || !got.DrainOnly {
		t.Fatalf("active close drain rejected: %#v", got)
	}
	if got := policy.Check(domain.EnvironmentDemo, SpotActionReconcile, true); !got.Effective || !got.DrainOnly {
		t.Fatalf("active reconciliation drain rejected: %#v", got)
	}
	if got := policy.Check(domain.EnvironmentDemo, SpotActionClose, false); got.Effective {
		t.Fatalf("non-session close admitted: %#v", got)
	}
	if got := policy.Check(domain.EnvironmentDemo, SpotActionReconcile, false); got.Effective {
		t.Fatalf("terminal/nonexistent reconciliation admitted: %#v", got)
	}
}

func TestSpotUSDTCapabilitiesActionsUseMatchingFlags(t *testing.T) {
	policy := NewPolicy(config.SpotUSDTFlags{Backtest: true, Demo: true, Offline: true})
	for _, tc := range []struct {
		environment domain.Environment
		action      SpotAction
		capability  string
	}{
		{environment: domain.EnvironmentBacktest, action: SpotActionStart, capability: "backtest_spot_usdt"},
		{environment: domain.EnvironmentDemo, action: SpotActionOrder, capability: "demo_spot_usdt"},
		{environment: domain.EnvironmentBacktest, action: SpotActionDebug, capability: "offline_spot_usdt"},
	} {
		got := policy.Check(tc.environment, tc.action, false)
		if !got.Effective || got.Capability != tc.capability || got.DrainOnly {
			t.Fatalf("Check(%v,%s) = %#v", tc.environment, tc.action, got)
		}
	}
	if got := NewPolicy(config.SpotUSDTFlags{Live: true}).Check(domain.EnvironmentLive, SpotActionStart, false); got.Effective || got.Code != "SPOT_LIVE_ROLLOUT_GUARD" {
		t.Fatalf("Live start = %#v", got)
	}
}

func TestSpotUSDTCapabilitiesReloadCreatesIndependentImmutablePolicy(t *testing.T) {
	before := NewPolicy(config.SpotUSDTFlags{Demo: true})
	after := NewPolicy(config.SpotUSDTFlags{Demo: false})
	if !before.Check(domain.EnvironmentDemo, SpotActionStart, false).Effective {
		t.Fatal("old immutable policy changed after reload model")
	}
	if after.Check(domain.EnvironmentDemo, SpotActionStart, false).Effective {
		t.Fatal("new disabled policy admitted Demo start")
	}
}

func TestSpotUSDTCapabilitiesUnknownActionFailsClosed(t *testing.T) {
	policy := NewPolicy(config.SpotUSDTFlags{Demo: true})
	got := policy.Check(domain.EnvironmentDemo, SpotAction("unknown"), true)
	if got.Effective || got.DrainOnly || got.Code != "SPOT_CAPABILITY_DISABLED" {
		t.Fatalf("unknown action = %#v", got)
	}
}

func TestSpotUSDTCapabilitiesUnknownEnvironmentCannotEnterDrain(t *testing.T) {
	policy := NewPolicy(config.SpotUSDTFlags{})
	got := policy.Check(domain.Environment(99), SpotActionClose, true)
	if got.Effective || got.DrainOnly || got.Code != CodeSpotCapabilityDisabled {
		t.Fatalf("unknown environment close = %#v", got)
	}
}

func TestFuturesCapabilityPolicySnapshotContainsNoFuturesGate(t *testing.T) {
	snapshot := NewPolicy(config.SpotUSDTFlags{Backtest: true, Demo: true, Offline: true, Live: true}).Snapshot()
	if len(snapshot) != 4 {
		t.Fatalf("Spot-only snapshot = %#v", snapshot)
	}
	for name := range snapshot {
		if name == "futures" || name == "perpetual_futures" || name == "usdm_futures" {
			t.Fatalf("unexpected Futures capability %q", name)
		}
	}
}

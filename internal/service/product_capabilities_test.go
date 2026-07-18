package service

import (
	"context"
	"reflect"
	"testing"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/capability"
	"github.com/hushine-tech/core-service/internal/config"
)

func TestGetProductCapabilitiesReturnsEffectiveSortedTruth(t *testing.T) {
	policy := capability.NewPolicy(config.SpotUSDTFlags{Backtest: true, Live: true})
	svc := NewPortfolioGRPCService(nil, nil, nil, nil, WithProductCapabilityPolicy(policy))
	resp, err := svc.GetProductCapabilities(context.Background(), &portfoliov1.GetProductCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(resp.GetCapabilities()))
	byName := make(map[string]*portfoliov1.ProductCapabilityState, len(resp.GetCapabilities()))
	for _, state := range resp.GetCapabilities() {
		names = append(names, state.GetName())
		byName[state.GetName()] = state
	}
	wantNames := []string{"backtest_spot_usdt", "demo_spot_usdt", "live_spot_usdt", "offline_spot_usdt"}
	if !reflect.DeepEqual(names, wantNames) {
		t.Fatalf("capability order = %v, want %v", names, wantNames)
	}
	if !byName["backtest_spot_usdt"].GetConfigured() || !byName["backtest_spot_usdt"].GetEffective() || byName["backtest_spot_usdt"].GetReason() != "" {
		t.Fatalf("backtest = %#v", byName["backtest_spot_usdt"])
	}
	live := byName["live_spot_usdt"]
	if !live.GetConfigured() || live.GetEffective() || live.GetReason() != "SPOT_LIVE_ROLLOUT_GUARD" {
		t.Fatalf("live = %#v", live)
	}
	for _, name := range []string{"demo_spot_usdt", "offline_spot_usdt"} {
		if state := byName[name]; state.GetConfigured() || state.GetEffective() || state.GetReason() != "SPOT_CAPABILITY_DISABLED" {
			t.Fatalf("%s = %#v", name, state)
		}
	}
}

func TestGetProductCapabilitiesDefaultsFailClosed(t *testing.T) {
	svc := NewPortfolioGRPCService(nil, nil, nil, nil)
	resp, err := svc.GetProductCapabilities(context.Background(), &portfoliov1.GetProductCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.GetCapabilities()) != 4 {
		t.Fatalf("capabilities = %#v", resp.GetCapabilities())
	}
	for _, state := range resp.GetCapabilities() {
		if state.GetConfigured() || state.GetEffective() {
			t.Fatalf("default capability = %#v", state)
		}
	}
}

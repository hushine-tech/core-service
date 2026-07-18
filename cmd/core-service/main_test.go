package main

import (
	"testing"

	"github.com/hushine-tech/core-service/internal/capability"
	"github.com/hushine-tech/core-service/internal/config"
	"github.com/hushine-tech/core-service/internal/domain"
)

func TestProductCapabilityPolicyUsesImmutableStartupSnapshot(t *testing.T) {
	cfg := config.Default()
	cfg.ProductCapabilities.SpotUSDT.Demo = true
	policy := newProductCapabilityPolicy(cfg)
	cfg.ProductCapabilities.SpotUSDT.Demo = false
	got := policy.Check(domain.EnvironmentDemo, capability.SpotActionStart, false)
	if !got.Configured || !got.Effective || got.Capability != "demo_spot_usdt" {
		t.Fatalf("startup policy = %#v", got)
	}
}

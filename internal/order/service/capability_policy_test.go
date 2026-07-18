package service

import (
	"testing"

	"github.com/hushine-tech/core-service/internal/capability"
	"github.com/hushine-tech/core-service/internal/config"
	"github.com/hushine-tech/core-service/internal/domain"
)

func TestOrderServiceReceivesSameImmutableProductCapabilityPolicy(t *testing.T) {
	policy := capability.NewPolicy(config.SpotUSDTFlags{Demo: true})
	svc := NewOrderGRPCService(nil, nil, nil)
	svc.SetProductCapabilityPolicy(policy)
	if svc.spotPolicy != policy {
		t.Fatal("order service did not retain the injected startup policy instance")
	}
	got := svc.spotPolicy.Check(domain.EnvironmentDemo, capability.SpotActionOrder, true)
	if !got.Effective || got.Capability != capability.DemoSpotUSDT {
		t.Fatalf("order policy = %#v", got)
	}
}

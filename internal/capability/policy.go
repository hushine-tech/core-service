package capability

import (
	"github.com/hushine-tech/core-service/internal/config"
	"github.com/hushine-tech/core-service/internal/domain"
)

const (
	BacktestSpotUSDT = "backtest_spot_usdt"
	DemoSpotUSDT     = "demo_spot_usdt"
	OfflineSpotUSDT  = "offline_spot_usdt"
	LiveSpotUSDT     = "live_spot_usdt"

	CodeSpotCapabilityDisabled  = "SPOT_CAPABILITY_DISABLED"
	CodeSpotCapabilityDrainOnly = "SPOT_CAPABILITY_DRAIN_ONLY"
	CodeSpotLiveRolloutGuard    = "SPOT_LIVE_ROLLOUT_GUARD"
)

type SpotAction string

const (
	SpotActionStart     SpotAction = "start"
	SpotActionOrder     SpotAction = "order"
	SpotActionClose     SpotAction = "close"
	SpotActionDebug     SpotAction = "debug_package"
	SpotActionReconcile SpotAction = "reconcile"
)

type Decision struct {
	Capability string
	Configured bool
	Effective  bool
	DrainOnly  bool
	Code       string
}

// Policy is an immutable startup snapshot. Construct a new value for a config
// reload; existing requests never observe partially mutated flags.
type Policy struct {
	flags config.SpotUSDTFlags
}

func NewPolicy(flags config.SpotUSDTFlags) *Policy {
	return &Policy{flags: flags}
}

func NewDisabledPolicy() *Policy {
	return &Policy{}
}

func (p *Policy) Snapshot() map[string]Decision {
	flags := config.SpotUSDTFlags{}
	if p != nil {
		flags = p.flags
	}
	return map[string]Decision{
		BacktestSpotUSDT: snapshotDecision(BacktestSpotUSDT, flags.Backtest, false),
		DemoSpotUSDT:     snapshotDecision(DemoSpotUSDT, flags.Demo, false),
		OfflineSpotUSDT:  snapshotDecision(OfflineSpotUSDT, flags.Offline, false),
		LiveSpotUSDT:     snapshotDecision(LiveSpotUSDT, flags.Live, true),
	}
}

func (p *Policy) Check(environment domain.Environment, action SpotAction, activeSession bool) Decision {
	name, configured := p.capabilityFor(environment, action)
	if !knownSpotAction(action) || !knownSpotEnvironment(environment) {
		return Decision{Capability: name, Code: CodeSpotCapabilityDisabled}
	}
	decision := snapshotDecision(name, configured, environment == domain.EnvironmentLive)
	if decision.Effective {
		return decision
	}
	if environment != domain.EnvironmentLive && activeSession && (action == SpotActionClose || action == SpotActionReconcile) {
		decision.Effective = true
		decision.DrainOnly = true
		decision.Code = CodeSpotCapabilityDrainOnly
	}
	return decision
}

func knownSpotEnvironment(environment domain.Environment) bool {
	switch environment {
	case domain.EnvironmentBacktest, domain.EnvironmentDemo, domain.EnvironmentLive:
		return true
	default:
		return false
	}
}

func knownSpotAction(action SpotAction) bool {
	switch action {
	case SpotActionStart, SpotActionOrder, SpotActionClose, SpotActionDebug, SpotActionReconcile:
		return true
	default:
		return false
	}
}

func (p *Policy) capabilityFor(environment domain.Environment, action SpotAction) (string, bool) {
	flags := config.SpotUSDTFlags{}
	if p != nil {
		flags = p.flags
	}
	if action == SpotActionDebug {
		return OfflineSpotUSDT, flags.Offline
	}
	switch environment {
	case domain.EnvironmentBacktest:
		return BacktestSpotUSDT, flags.Backtest
	case domain.EnvironmentDemo:
		return DemoSpotUSDT, flags.Demo
	case domain.EnvironmentLive:
		return LiveSpotUSDT, flags.Live
	default:
		return "", false
	}
}

func snapshotDecision(name string, configured, liveGuard bool) Decision {
	decision := Decision{
		Capability: name,
		Configured: configured,
		Effective:  configured,
	}
	if liveGuard {
		decision.Effective = false
		decision.Code = CodeSpotLiveRolloutGuard
	} else if !configured {
		decision.Code = CodeSpotCapabilityDisabled
	}
	return decision
}

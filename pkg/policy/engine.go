package policy

import (
	"os"

	"k8s.io/klog/v2"
	"sigs.k8s.io/yaml"

	"examar.io/smart-scheduler/pkg/analyzer"
)

// Engine evaluates operator policies and returns score multipliers.
type Engine struct {
	policies []Policy
}

// NewEngine creates an Engine with no policies loaded.
func NewEngine() *Engine { return &Engine{} }

// LoadFile reads a YAML policy file and replaces the current policies.
// On error the existing policies are preserved and the error is returned.
func (e *Engine) LoadFile(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}

	var pf PolicyFile
	if err := yaml.Unmarshal(data, &pf); err != nil {
		return err
	}

	enabled := make([]Policy, 0, len(pf.Policies))
	for _, p := range pf.Policies {
		if p.Enabled {
			enabled = append(enabled, p)
			klog.V(3).Infof("[smart-scheduler/policy] loaded policy %q (%d rules)", p.Name, len(p.Rules))
		}
	}
	e.policies = enabled
	return nil
}

// ScoreMultiplier returns a multiplier in [0.5, 2.0] that adjusts a job's base
// scheduling score based on the first matching policy rule.
//
//   - ActionPreferShortestJob → multiply the base score of short jobs by Weight
//   - ActionPreferLongestJob  → multiply the base score of long jobs by Weight
//   - ActionPreferGPUJobs     → multiply GPU jobs by Weight
//   - ActionPreferCPUJobs     → multiply CPU jobs by Weight
//   - ActionFairShare         → no adjustment (1.0)
//
// The profile and estimatedSecs parameters allow the engine to bias differently
// depending on the specific job characteristics.
func (e *Engine) ScoreMultiplier(
	profile *analyzer.WorkloadProfile,
	estimatedSecs float64,
	state ClusterState,
) float64 {
	for _, pol := range e.policies {
		for _, rule := range pol.Rules {
			if !e.matches(rule.Condition, state) {
				continue
			}

			w := rule.Weight
			if w <= 0 {
				w = 1.0
			}

			switch rule.Action {
			case ActionPreferShortestJob:
				// Short jobs (< 30 min) get the full boost; longer jobs get less.
				if estimatedSecs < 1800 {
					return clamp(w, 0.5, 2.0)
				}
				return clamp(1.0/w, 0.5, 2.0)

			case ActionPreferLongestJob:
				if estimatedSecs >= 1800 {
					return clamp(w, 0.5, 2.0)
				}
				return clamp(1.0/w, 0.5, 2.0)

			case ActionPreferGPUJobs:
				if profile.ResourceClass == analyzer.ResourceClassGPUBound {
					return clamp(w, 0.5, 2.0)
				}
				return 1.0

			case ActionPreferCPUJobs:
				if profile.ResourceClass == analyzer.ResourceClassCPUBound {
					return clamp(w, 0.5, 2.0)
				}
				return 1.0

			case ActionFairShare:
				return 1.0
			}
		}
	}

	return 1.0 // no matching rule — neutral
}

func (e *Engine) matches(c Condition, state ClusterState) bool {
	if c.Type == ConditionAlways {
		return true
	}

	var metric float64
	switch c.Type {
	case ConditionClusterUtilization:
		metric = state.CPUUtilization
	case ConditionGPUUtilization:
		metric = state.GPUUtilization
	case ConditionQueueDepth:
		metric = float64(state.PendingJobs)
	default:
		return false
	}

	switch c.Operator {
	case OperatorGT:
		return metric > c.Threshold
	case OperatorGE:
		return metric >= c.Threshold
	case OperatorLT:
		return metric < c.Threshold
	case OperatorLE:
		return metric <= c.Threshold
	}
	return false
}

func clamp(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

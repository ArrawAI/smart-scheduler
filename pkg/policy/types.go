// Package policy evaluates operator-defined scheduling instructions and
// translates them into score multipliers applied during job ordering.
package policy

// ConditionType is the cluster metric to test in a policy rule condition.
type ConditionType string

const (
	// ConditionAlways is always true — use for unconditional rules.
	ConditionAlways ConditionType = "always"

	// ConditionClusterUtilization tests total cluster CPU utilization (0.0–1.0).
	ConditionClusterUtilization ConditionType = "cluster_utilization"

	// ConditionGPUUtilization tests GPU utilization across the cluster (0.0–1.0).
	ConditionGPUUtilization ConditionType = "gpu_utilization"

	// ConditionQueueDepth tests the number of pending jobs in all queues.
	ConditionQueueDepth ConditionType = "queue_depth"
)

// Operator is the comparison operator used in a condition.
type Operator string

const (
	OperatorGT Operator = "gt"
	OperatorLT Operator = "lt"
	OperatorGE Operator = "ge"
	OperatorLE Operator = "le"
)

// Action is the scheduling preference applied when a rule fires.
type Action string

const (
	// ActionPreferShortestJob boosts jobs with shorter estimated runtimes.
	ActionPreferShortestJob Action = "prefer_shortest_job"

	// ActionPreferLongestJob boosts jobs with longer estimated runtimes
	// (useful for filling idle capacity with long-running work).
	ActionPreferLongestJob Action = "prefer_longest_job"

	// ActionPreferGPUJobs boosts GPU-bound workloads.
	ActionPreferGPUJobs Action = "prefer_gpu_jobs"

	// ActionPreferCPUJobs boosts CPU-bound workloads.
	ActionPreferCPUJobs Action = "prefer_cpu_jobs"

	// ActionFairShare applies no preference — pure priority ordering.
	ActionFairShare Action = "fair_share"
)

// Condition is a threshold test against a cluster metric.
type Condition struct {
	Type      ConditionType `yaml:"type"`
	Operator  Operator      `yaml:"operator"`
	Threshold float64       `yaml:"threshold"`
}

// Rule combines a condition with an action and an optional score weight.
type Rule struct {
	Name      string    `yaml:"name"`
	Condition Condition `yaml:"condition"`
	Action    Action    `yaml:"action"`
	// Weight amplifies the action's score modifier. Default: 1.0.
	Weight float64 `yaml:"weight"`
}

// Policy is a named collection of rules evaluated in order.
// The first matching rule's action is applied.
type Policy struct {
	Name        string `yaml:"name"`
	Description string `yaml:"description"`
	Enabled     bool   `yaml:"enabled"`
	Rules       []Rule `yaml:"rules"`
}

// PolicyFile is the top-level structure of a policy YAML file.
type PolicyFile struct {
	Policies []Policy `yaml:"policies"`
}

// ClusterState holds the metrics the policy engine evaluates conditions against.
type ClusterState struct {
	// CPUUtilization is the fraction of total cluster CPU currently used (0.0–1.0).
	CPUUtilization float64

	// GPUUtilization is the fraction of total cluster GPU currently used (0.0–1.0).
	GPUUtilization float64

	// PendingJobs is the total count of pending jobs across all queues.
	PendingJobs int
}

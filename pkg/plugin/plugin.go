// Package plugin implements the Volcano scheduler plugin for smart workload-aware
// scheduling. It registers itself as "smart-scheduler" via init() and is activated
// by listing it in the Volcano scheduler configuration.
//
// Core algorithm: Weighted Shortest Job First (WSJF)
//
//	score(job) = priority_weight × policy_multiplier / estimated_runtime_seconds
//
// Jobs with higher scores are scheduled first. This maximises cluster throughput
// by keeping the queue moving: short high-priority jobs finish quickly, freeing
// resources for the next batch, while long jobs receive anti-starvation boosts
// proportional to their waiting time.
package plugin

import (
	"math"
	"time"

	"k8s.io/klog/v2"

	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/framework"

	"examar.io/smart-scheduler/pkg/analyzer"
	"examar.io/smart-scheduler/pkg/estimator"
	"examar.io/smart-scheduler/pkg/policy"
)

const PluginName = "smart-scheduler"

// jobCtx holds the per-session analysis result for a single job.
type jobCtx struct {
	profile  *analyzer.WorkloadProfile
	estimate *estimator.EstimateResult
}

func init() {
	framework.RegisterPluginBuilder(PluginName, New)
}

// --- Plugin struct ---

type smartPlugin struct {
	args      framework.Arguments
	analyzer  *analyzer.WorkloadAnalyzer
	estimator *estimator.CombinedEstimator
	store     *estimator.RuntimeStore
	policy    *policy.Engine
}

// New is the PluginBuilder called by the Volcano framework.
func New(args framework.Arguments) framework.Plugin {
	store := estimator.NewRuntimeStore()
	eng := policy.NewEngine()

	// Load policy file if configured
	var policyFile string
	args.GetString(&policyFile, "policy-file")
	if policyFile != "" {
		if err := eng.LoadFile(policyFile); err != nil {
			klog.Warningf("[smart-scheduler] Could not load policy file %s: %v (using defaults)", policyFile, err)
		}
	}

	return &smartPlugin{
		args:      args,
		analyzer:  analyzer.NewWorkloadAnalyzer(),
		estimator: estimator.NewCombinedEstimator(store),
		store:     store,
		policy:    eng,
	}
}

func (p *smartPlugin) Name() string { return PluginName }

// --- Session lifecycle ---

func (p *smartPlugin) OnSessionOpen(ssn *framework.Session) {
	klog.V(3).Infof("[smart-scheduler] Session opened — WSJF scheduling active")

	// sessionCache caches per-session analysis results so each job is profiled once.
	cache := make(map[api.JobID]*jobCtx)

	getCtx := func(job *api.JobInfo) *jobCtx {
		if c, ok := cache[job.UID]; ok {
			return c
		}
		prof := p.analyzer.Analyze(job)
		est := p.estimator.Estimate(prof)
		c := &jobCtx{profile: prof, estimate: est}
		cache[job.UID] = c
		klog.V(3).Infof("[smart-scheduler] <%s/%s> est=%v conf=%.0f%% src=%s",
			job.Namespace, job.Name,
			est.Estimate.Round(time.Second),
			est.Confidence*100, est.Source)
		return c
	}

	// clusterState is computed once per session for policy evaluation.
	state := p.computeClusterState(ssn)

	// -------------------------------------------------------------------------
	// JobOrderFn — WSJF: higher score → scheduled earlier.
	// -------------------------------------------------------------------------
	ssn.AddJobOrderFn(PluginName, func(l, r interface{}) int {
		lj := l.(*api.JobInfo)
		rj := r.(*api.JobInfo)

		lScore := p.jobScore(lj, getCtx(lj), state)
		rScore := p.jobScore(rj, getCtx(rj), state)

		klog.V(5).Infof("[smart-scheduler] JobOrder <%s/%s>=%.4f vs <%s/%s>=%.4f",
			lj.Namespace, lj.Name, lScore,
			rj.Namespace, rj.Name, rScore)

		switch {
		case lScore > rScore:
			return -1 // l first
		case lScore < rScore:
			return 1 // r first
		default:
			return 0
		}
	})

	// -------------------------------------------------------------------------
	// TaskOrderFn — within a job, order tasks by their individual priority.
	// -------------------------------------------------------------------------
	ssn.AddTaskOrderFn(PluginName, func(l, r interface{}) int {
		lt := l.(*api.TaskInfo)
		rt := r.(*api.TaskInfo)
		switch {
		case lt.Priority > rt.Priority:
			return -1
		case lt.Priority < rt.Priority:
			return 1
		default:
			return 0
		}
	})

	// -------------------------------------------------------------------------
	// NodeOrderFn — score nodes for a task. Returns 0–100.
	// Factors: idle resource fit, GPU availability for GPU jobs, utilisation sweet-spot.
	// -------------------------------------------------------------------------
	ssn.AddNodeOrderFn(PluginName, func(task *api.TaskInfo, node *api.NodeInfo) (float64, error) {
		job, ok := ssn.Jobs[task.Job]
		if !ok {
			return 0, nil
		}
		ctx := getCtx(job)
		return p.nodeScore(task, node, ctx), nil
	})

	// -------------------------------------------------------------------------
	// JobEnqueuedFn — hook for future learning: record actual runtime on completion.
	// In a production deployment this would be driven by a controller-side event;
	// here we register the hook so the interface is in place.
	// -------------------------------------------------------------------------
	ssn.AddJobEnqueuedFn(PluginName, func(obj interface{}) {
		// obj is a *api.JobInfo when called after job transitions to Completed/Failed.
		// Actual runtime is available via job.ScheduleStartTimestamp and pod completion time.
		// Wired up via the completion watcher in cmd/smart-scheduler/main.go.
	})
}

func (p *smartPlugin) OnSessionClose(ssn *framework.Session) {}

// --- Scoring helpers ---

// jobScore computes the WSJF score for a job.
// Higher score = higher scheduling priority.
//
//	base  = (job.Priority + 1) × profile.PriorityWeight / estimatedSeconds
//	× confidenceBoost  (trust shorter estimates more)
//	× agingFactor      (anti-starvation: waiting jobs gain up to +50%)
//	× policyMultiplier (operator instructions)
func (p *smartPlugin) jobScore(job *api.JobInfo, ctx *jobCtx, state policy.ClusterState) float64 {
	estSecs := ctx.estimate.Estimate.Seconds()
	if estSecs <= 0 {
		estSecs = 1
	}

	// WSJF core
	priorityWeight := float64(job.Priority+1) * ctx.profile.PriorityWeight
	base := priorityWeight / estSecs

	// Confidence boost: the more certain the estimate the more aggressively we
	// apply WSJF — uncertain estimates are treated more conservatively.
	confidenceBoost := 1.0 + ctx.estimate.Confidence*0.5
	base *= confidenceBoost

	// Anti-starvation: jobs waiting longer than 10 minutes accumulate a bonus
	// capped at +50% after ~50 hours.
	if !job.CreationTimestamp.IsZero() {
		waitMins := time.Since(job.CreationTimestamp.Time).Minutes()
		if waitMins > 10 {
			agingFactor := 1.0 + math.Min((waitMins-10)*0.0002, 0.5)
			base *= agingFactor
		}
	}

	// Policy multiplier from operator instructions
	policyMul := p.policy.ScoreMultiplier(ctx.profile, estSecs, state)
	base *= policyMul

	return base
}

// nodeScore rates a node [0, 100] for a given task.
//
// GPU jobs: 0 on nodes without GPUs, otherwise up to 50 pts from GPU idle ratio.
// All jobs: up to 30 pts from CPU fit (sweet-spot: 40–80% utilisation), 20 from memory fit.
func (p *smartPlugin) nodeScore(task *api.TaskInfo, node *api.NodeInfo, ctx *jobCtx) float64 {
	if task.Resreq == nil || node.Idle == nil {
		return 0
	}

	score := 0.0

	// GPU component
	if ctx.profile.ResourceClass == analyzer.ResourceClassGPUBound {
		gpuIdle, ok := node.Idle.ScalarResources["nvidia.com/gpu"]
		if !ok || gpuIdle <= 0 {
			return 0 // Hard exclusion: don't schedule GPU jobs on CPU-only nodes
		}
		taskGPU := task.Resreq.ScalarResources["nvidia.com/gpu"]
		if taskGPU > 0 {
			score += 50.0 * math.Min(taskGPU/gpuIdle, 1.0)
		}
	}

	// CPU fit component (sweet-spot 40–80%)
	if node.Idle.MilliCPU > 0 && task.Resreq.MilliCPU > 0 {
		ratio := task.Resreq.MilliCPU / node.Idle.MilliCPU
		switch {
		case ratio >= 0.4 && ratio <= 0.8:
			score += 30.0
		case ratio < 0.4:
			score += 30.0 * (ratio / 0.4) // proportional
		default:
			score += 30.0 * math.Max(0, 1.0-(ratio-0.8)/0.2) // penalty near full
		}
	}

	// Memory fit component
	if node.Idle.Memory > 0 && task.Resreq.Memory > 0 {
		memRatio := task.Resreq.Memory / node.Idle.Memory
		if memRatio <= 1.0 {
			score += 20.0 * math.Min(memRatio*2, 1.0)
		}
	}

	return score
}

// computeClusterState derives cluster utilisation metrics from the session's
// node and job data. Used once per session for policy evaluation.
func (p *smartPlugin) computeClusterState(ssn *framework.Session) policy.ClusterState {
	var totalCPU, usedCPU, totalGPU, usedGPU float64
	for _, node := range ssn.Nodes {
		if node.Allocatable == nil {
			continue
		}
		totalCPU += node.Allocatable.MilliCPU
		if node.Used != nil {
			usedCPU += node.Used.MilliCPU
		}
		if gpuCap, ok := node.Allocatable.ScalarResources["nvidia.com/gpu"]; ok {
			totalGPU += gpuCap
			if node.Used != nil {
				if gpuUsed, ok2 := node.Used.ScalarResources["nvidia.com/gpu"]; ok2 {
					usedGPU += gpuUsed
				}
			}
		}
	}

	state := policy.ClusterState{PendingJobs: len(ssn.Jobs)}
	if totalCPU > 0 {
		state.CPUUtilization = usedCPU / totalCPU
	}
	if totalGPU > 0 {
		state.GPUUtilization = usedGPU / totalGPU
	}

	klog.V(4).Infof("[smart-scheduler] Cluster state: cpu=%.1f%% gpu=%.1f%% pending=%d",
		state.CPUUtilization*100, state.GPUUtilization*100, state.PendingJobs)

	return state
}

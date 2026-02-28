# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Purpose

`smart-scheduler` is a custom Volcano scheduler binary that adds **workload-aware, runtime-estimating scheduling** on top of standard Volcano. The core algorithm is **WSJF (Weighted Shortest Job First)**:

```
score(job) = priority_weight × policy_multiplier / estimated_runtime_seconds
           × confidence_boost × aging_factor
```

Jobs with higher scores are scheduled first. Short, high-priority jobs move through the queue quickly, maximising cluster throughput, while the aging factor prevents indefinite starvation of long jobs.

## Build

```bash
make build        # outputs _output/bin/smart-scheduler
make tidy         # go mod tidy (run after adding dependencies)
make verify       # go vet ./...
```

Go toolchain is at `/home/eli/go-dist/go/bin/go` (Go 1.25, arm64).
Volcano source lives at `../Orchestartion-VC/volcano` (referenced via `go.mod` replace).

## Repository Layout

```
cmd/smart-scheduler/main.go   — Binary entry point. Imports all standard Volcano
                                 plugins + our plugin via side-effect import.
pkg/analyzer/                 — Workload profiling
  types.go                      WorkloadProfile, WorkloadType, ResourceClass, annotation keys
  analyzer.go                   Analyze(job) → WorkloadProfile via image/label/annotation detection
pkg/estimator/                — Runtime estimation
  types.go                      EstimateResult, RuntimeStats
  store.go                      RuntimeStore: EWMA-based historical runtime store
  heuristic.go                  HeuristicEstimator: rule-based estimation by workload type
  combined.go                   CombinedEstimator: merges user hint > historical > heuristic
pkg/plugin/plugin.go          — Volcano plugin (registers as "smart-scheduler")
pkg/policy/                   — Operator instruction engine
  types.go                      Policy, Rule, Condition, Action, ClusterState types
  engine.go                     Loads YAML policies; returns score multipliers per job
config/policies/default.yaml  — Shipped default policies (maximize-throughput enabled)
example/                      — Reference scheduler ConfigMap and example Volcano Jobs
```

## Key Architectural Decisions

### Volcano Plugin Integration
The plugin implements `framework.Plugin` (two methods: `OnSessionOpen`, `OnSessionClose`).
Inside `OnSessionOpen` it registers three hooks:
- `AddJobOrderFn` — WSJF job ordering (primary intelligence)
- `AddTaskOrderFn` — task ordering by declared priority within a job
- `AddNodeOrderFn` — node scoring favouring utilisation sweet-spot and GPU fit

The plugin is activated by listing `smart-scheduler` in the Volcano scheduler ConfigMap tiers; see `example/scheduler-config.yaml`.

### Job Signature
Jobs are grouped by a 6-byte MD5 hex digest of `(namePrefix, workloadType, resourceClass, cpuBucket, memBucket, gpuCount)`. Jobs sharing a signature share historical runtime data, so repeated runs of the same workload benefit from accumulated observations.

### Estimation Priority
1. `smart-scheduler.examar.io/estimated-runtime` annotation → confidence 1.0 (operator wins)
2. Historical EWMA (≥ 5 observations) → confidence ≥ 0.5 → trusted
3. Blended (historical weight = confidence, heuristic weight = 1 − confidence)
4. Pure heuristic → confidence 0.2 → fallback

### Policy Engine
`config/policies/default.yaml` drives scheduling behaviour without code changes.
Enable/disable policies and tune weights to shift between:
- `prefer_shortest_job` — WSJF (default)
- `prefer_longest_job`  — fill idle capacity with big jobs
- `prefer_gpu_jobs`     — drain GPU backlog first
- `fair_share`          — pure priority, no runtime bias

### Adding a New Workload Type
1. Add a constant to `pkg/analyzer/types.go`
2. Add image-pattern detection in `pkg/analyzer/analyzer.go:detectFromImages()`
3. Add a heuristic branch in `pkg/estimator/heuristic.go:Estimate()`
4. No changes needed to the plugin or policy engine

## Annotations Reference

| Annotation | Example | Effect |
|---|---|---|
| `smart-scheduler.examar.io/workload-type` | `ml-training` | Override auto-detection |
| `smart-scheduler.examar.io/estimated-runtime` | `2h30m` | Highest-priority estimate source |
| `smart-scheduler.examar.io/epochs` | `50` | Refines ML training heuristic |
| `smart-scheduler.examar.io/data-size-gb` | `200` | Refines Spark/ML heuristic |
| `smart-scheduler.examar.io/executors` | `20` | Refines Spark heuristic |
| `smart-scheduler.examar.io/priority-weight` | `2.5` | Multiplies WSJF score (default 1.0) |

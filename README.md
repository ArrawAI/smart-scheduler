# smart-scheduler

> A workload-aware Kubernetes batch scheduler built on top of [Volcano](https://volcano.sh), using **Weighted Shortest Job First (WSJF)** with adaptive runtime estimation to maximise cluster throughput.

[![Release](https://img.shields.io/badge/release-v0.1.0--alpha.1-orange)](https://github.com/ArrawAI/smart-scheduler/releases/tag/v0.1.0-alpha.1)
[![Go](https://img.shields.io/badge/Go-1.25-blue)](https://go.dev)
[![Base](https://img.shields.io/badge/Volcano-v1.14.0--alpha.1-green)](https://volcano.sh)
[![Platform](https://img.shields.io/badge/platform-linux%2Farm64-lightgrey)](#)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue)](LICENSE)

---

## Latest Release

**[v0.1.0-alpha.1](https://github.com/ArrawAI/smart-scheduler/releases/tag/v0.1.0-alpha.1)** — linux/arm64 · Volcano engine v1.14.0-alpha.1 · Go 1.25.0

| Binary | Download | Description |
|---|---|---|
| `smart-scheduler` | [⬇ download](https://github.com/ArrawAI/smart-scheduler/releases/download/v0.1.0-alpha.1/smart-scheduler) | WSJF scheduler — your entry point |
| `vc-controller-manager` | [⬇ download](https://github.com/ArrawAI/smart-scheduler/releases/download/v0.1.0-alpha.1/vc-controller-manager) | CRD controllers |
| `vc-webhook-manager` | [⬇ download](https://github.com/ArrawAI/smart-scheduler/releases/download/v0.1.0-alpha.1/vc-webhook-manager) | Admission webhooks |
| `vc-agent` | [⬇ download](https://github.com/ArrawAI/smart-scheduler/releases/download/v0.1.0-alpha.1/vc-agent) | Node agent |
| `vcctl` | [⬇ download](https://github.com/ArrawAI/smart-scheduler/releases/download/v0.1.0-alpha.1/vcctl) | CLI tool |
| All 14 binaries + build info | [→ Release page](https://github.com/ArrawAI/smart-scheduler/releases/tag/v0.1.0-alpha.1) | |

### One-line install

```bash
BASE=https://github.com/ArrawAI/smart-scheduler/releases/download/v0.1.0-alpha.1
curl -fsSL $BASE/smart-scheduler -o /usr/local/bin/smart-scheduler && chmod +x /usr/local/bin/smart-scheduler
```

### Install full stack (scheduler + engine + CLI)

```bash
BASE=https://github.com/ArrawAI/smart-scheduler/releases/download/v0.1.0-alpha.1
for bin in smart-scheduler vc-controller-manager vc-webhook-manager vc-agent vcctl vcancel vresume vsuspend vjobs vqueues vsub; do
  curl -fsSL $BASE/$bin -o /usr/local/bin/$bin && chmod +x /usr/local/bin/$bin
  echo "✓ $bin"
done
```

---

## Table of Contents

1. [Why smart-scheduler?](#why-smart-scheduler)
2. [Core Idea: WSJF](#core-idea-wsjf)
3. [Architecture Overview](#architecture-overview)
4. [Component Deep-Dives](#component-deep-dives)
   - [Workload Analyzer](#1-workload-analyzer)
   - [Runtime Estimator](#2-runtime-estimator)
   - [Scheduler Plugin](#3-scheduler-plugin)
   - [Policy Engine](#4-policy-engine)
5. [Scheduling Decision Flow](#scheduling-decision-flow)
6. [Node Scoring Logic](#node-scoring-logic)
7. [Anti-Starvation Mechanism](#anti-starvation-mechanism)
8. [Configuration](#configuration)
9. [Job Annotations Reference](#job-annotations-reference)
10. [Deploying on Kubernetes](#deploying-on-kubernetes)
11. [Building from Source](#building-from-source)
12. [Roadmap](#roadmap)

---

## Why smart-scheduler?

Standard Kubernetes scheduling is **stateless** with respect to job duration. It places pods based on resource availability but has no concept of *how long* a job will run. This causes well-known problems in batch environments:

| Problem | Impact |
|---|---|
| Long jobs block the queue | Short, cheap jobs wait behind hour-long training runs |
| GPU nodes sit idle | No preference given to jobs that can fill accelerators |
| No learning from history | Every run is treated as if it were the first |
| Operator intent ignored | No way to express "prefer short jobs at peak hours" |

**smart-scheduler** solves this by predicting each job's runtime, scoring jobs using WSJF, and continuously learning from actual completions — without requiring any changes to your existing Volcano job definitions.

---

## Core Idea: WSJF

**Weighted Shortest Job First (WSJF)** is a scheduling algorithm from the SAFe (Scaled Agile Framework) and queuing theory literature. It prioritises work that delivers the most value per unit of time consumed:

```
                priority_weight × policy_multiplier
score(job) = ─────────────────────────────────────── × confidence_boost × aging_factor
                    estimated_runtime_seconds
```

> **Higher score = scheduled sooner.**

### Why this formula works

| Factor | Role |
|---|---|
| `priority_weight` | Respects declared job importance |
| `/ estimated_runtime` | Shorter jobs score higher — queue keeps moving |
| `× confidence_boost` | Trusts certain estimates more aggressively |
| `× aging_factor` | Prevents long jobs from waiting forever |
| `× policy_multiplier` | Operator can shift behaviour via YAML — no code change |

### Concrete example

Three jobs arrive simultaneously:

| Job | Priority | Estimated Runtime | Score (base) |
|---|---|---|---|
| quick-finetune | 5 | 45 min | (5+1) / 2700 = **0.00222** |
| etl-pipeline | 3 | 30 min | (3+1) / 1800 = **0.00222** |
| large-llm-pretrain | 5 | 20 h | (5+1) / 72000 = **0.000083** |

Result: `quick-finetune` and `etl-pipeline` run first; `large-llm-pretrain` runs last but gains the aging bonus as it waits.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         smart-scheduler binary                          │
│                                                                         │
│  ┌─────────────────────────────────────────────────────────────────┐   │
│  │              Volcano Scheduler Framework (embedded)              │   │
│  │                                                                  │   │
│  │   Actions: enqueue → allocate → backfill → preempt              │   │
│  │                                                                  │   │
│  │   Plugin Tiers:                                                  │   │
│  │   ┌──────────┐ ┌──────────┐ ┌──────────────────────────────┐   │   │
│  │   │ priority │ │  gang    │ │      smart-scheduler ◄───┐   │   │   │
│  │   └──────────┘ └──────────┘ └──────────────────────────┼───┘   │   │
│  │   ┌──────────┐ ┌──────────┐ ┌──────────┐               │       │   │
│  │   │ overcommit│ │  drf     │ │  binpack │               │       │   │
│  │   └──────────┘ └──────────┘ └──────────┘               │       │   │
│  └─────────────────────────────────────────────────────────┼───────┘   │
│                                                             │           │
│  ┌──────────────────────────────────────────────────────────┤           │
│  │                   smart-scheduler plugin                  │           │
│  │                                                           │           │
│  │  ┌─────────────┐   ┌──────────────────┐   ┌──────────┐  │           │
│  │  │  Workload   │──▶│ Runtime Estimator│──▶│  WSJF   │  │           │
│  │  │  Analyzer   │   │                  │   │  Scorer  │  │           │
│  │  └─────────────┘   │ ┌──────────────┐│   └────┬─────┘  │           │
│  │                    │ │  EWMA Store  ││        │         │           │
│  │                    │ ├──────────────┤│   ┌────▼─────┐  │           │
│  │                    │ │  Heuristic   ││   │  Policy  │  │           │
│  │                    │ ├──────────────┤│   │  Engine  │  │           │
│  │                    │ │  Combined    ││   └──────────┘  │           │
│  │                    │ └──────────────┘│                  │           │
│  │                    └──────────────────┘                  │           │
│  └──────────────────────────────────────────────────────────┘           │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## Component Deep-Dives

### 1. Workload Analyzer

**File:** `pkg/analyzer/`

The analyzer inspects each Volcano `Job` and produces a `WorkloadProfile` — a structured description of the workload that drives all downstream decisions.

#### Detection Pipeline

```
Volcano JobInfo
      │
      ▼
┌─────────────────────────────────────────┐
│  Step 1: Read PodGroup annotations      │
│  (explicit always wins)                 │
│                                         │
│  smart-scheduler.examar.io/workload-type│
│  smart-scheduler.examar.io/epochs       │
│  smart-scheduler.examar.io/data-size-gb │
│  smart-scheduler.examar.io/executors    │
│  smart-scheduler.examar.io/priority-weight│
└──────────────────┬──────────────────────┘
                   │ if workload-type not set
                   ▼
┌─────────────────────────────────────────┐
│  Step 2: Scan container image names     │
│                                         │
│  "tensorflow"  ──▶ ml-training          │
│  "pytorch"     ──▶ ml-training          │
│  "mindspore"   ──▶ ml-training          │
│  "deepspeed"   ──▶ ml-training          │
│  "horovod"     ──▶ ml-training          │
│  "apache/spark"──▶ spark                │
│  "apache/flink"──▶ flink                │
│  label: mpi-job-name ──▶ mpi            │
└──────────────────┬──────────────────────┘
                   │ if still unknown
                   ▼
┌─────────────────────────────────────────┐
│  Step 3: Resource request heuristic     │
│                                         │
│  nvidia.com/gpu > 0 ──▶ ml-training     │
│  otherwise      ──▶ batch               │
└──────────────────┬──────────────────────┘
                   │
                   ▼
┌─────────────────────────────────────────┐
│  Step 4: Resource class classification  │
│                                         │
│  GPU requests     ──▶ gpu-bound         │
│  mem > cpu × 4   ──▶ memory-bound       │
│  cpu > mem × 2   ──▶ cpu-bound          │
│  otherwise        ──▶ balanced          │
└──────────────────┬──────────────────────┘
                   │
                   ▼
┌─────────────────────────────────────────┐
│  Step 5: Build job signature            │
│                                         │
│  sig = MD5(                             │
│    namePrefix | workloadType |          │
│    resourceClass | cpuBucket |          │
│    memBucket | gpuCount                 │
│  )[:6]                                  │
│                                         │
│  Groups similar jobs to share history   │
└─────────────────────────────────────────┘
```

#### Job Signature

The signature is a 6-byte hex digest that **groups similar jobs** together so they share historical runtime data. Resource values are bucketed to absorb minor variations:

| Resource | Buckets |
|---|---|
| CPU (cores) | 1, 4, 8, 16, 32, 64, 128 |
| Memory (GiB) | 4, 16, 32, 64, 128, 256, 512 |
| GPU | exact count |

Two runs of `bert-finetune-20260101` and `bert-finetune-20260115` with the same resources get the same signature → same runtime history pool.

---

### 2. Runtime Estimator

**File:** `pkg/estimator/`

The estimator combines three sources in strict priority order:

```
                    ┌─────────────────────────────────┐
                    │       CombinedEstimator          │
                    └────────────────┬────────────────┘
                                     │
           ┌─────────────────────────┼──────────────────────────┐
           │                         │                          │
           ▼                         ▼                          ▼
  ┌─────────────────┐    ┌──────────────────────┐    ┌──────────────────┐
  │  1. User Hint   │    │  2. Historical EWMA  │    │  3. Heuristic    │
  │  (annotation)   │    │  (RuntimeStore)      │    │  (rule-based)    │
  │                 │    │                      │    │                  │
  │ confidence: 1.0 │    │ confidence: 0-0.9    │    │ confidence: 0.2  │
  └────────┬────────┘    └──────────┬───────────┘    └────────┬─────────┘
           │                        │                          │
           └──── if present ────────┘                          │
                      │         if conf ≥ 0.5                  │
                      │──────── use historical ──────────────▶ │
                      │                                        │
                      │         if 0 < conf < 0.5              │
                      │──────── blend: conf×hist + (1-conf)×heuristic
                      │                                        │
                      └──── if no history ─────────────────▶ heuristic
```

#### Historical Store — EWMA

The store uses an **Exponentially-Weighted Moving Average** to smooth runtime observations while giving more weight to recent runs:

```
EWMAnew = α × actual + (1 - α) × EWMAold      α = 0.3
```

With α = 0.3:
- A single outlier (e.g. a slow node) affects the estimate by only 30%
- After 5 observations, confidence reaches 50% → historical estimate is trusted
- After 9 observations, confidence reaches 90% (cap)

```
Observations:  1     2     3     4     5     6     7     8     9+
Confidence:   10%   20%   30%   40%   50%   60%   70%   80%   90%
              pure heuristic ──────────────── pure historical ──▶
```

#### Heuristic Estimation Rules

| Workload Type | Formula | Default |
|---|---|---|
| `ml-training` | `2h / GPUs` (scaled by epochs & dataset size) | 2 h on 1 GPU |
| `ml-inference` | fixed short burst | 5 min |
| `spark` | `dataGB × 60s / executors` | 30 min |
| `flink` | streaming — assumed long-running | 4 h |
| `mpi` | `1h / log₂(CPUs+1)` | ~1 h |
| `batch` | `CPUs × 5 min` | scales with size |

**ML Training detail:**

```
if epochs provided:
    estimate = epochs × 30s / GPUs
    if dataGB provided:
        add epochs × dataGB × 5s overhead

if only dataGB provided:
    estimate = dataGB × 10s / GPUs

fallback:
    estimate = 2h / GPUs
```

---

### 3. Scheduler Plugin

**File:** `pkg/plugin/plugin.go`

The plugin hooks into the Volcano scheduling framework at three points:

```
Volcano Scheduling Session
         │
         ├── JobOrderFn  ◄── WSJF job ordering (primary intelligence)
         │
         ├── TaskOrderFn ◄── task ordering by declared priority within a job
         │
         └── NodeOrderFn ◄── score nodes 0–100 for GPU fit + utilisation sweet-spot
```

#### Full Score Formula

```
                                      ┌─ see Policy Engine below
                                      │
score = base × confidence_boost × aging_factor × policy_multiplier
          │
          └─ base = (priority + 1) × priorityWeight / estimated_runtime_seconds
```

**Step-by-step breakdown:**

```
Step 1 — Base WSJF
────────────────────────────────────────────────────────
  base = (job.Priority + 1) × annotation_priority_weight
         ─────────────────────────────────────────────────
                    estimated_runtime_seconds

  job.Priority = 0 → factor = 1  (no declared priority)
  job.Priority = 9 → factor = 10 (highest Kubernetes priority)
  annotation_priority_weight default = 1.0, user-tunable per job


Step 2 — Confidence Boost
────────────────────────────────────────────────────────
  confidence_boost = 1.0 + (confidence × 0.5)

  confidence = 0.0  →  boost = 1.00  (heuristic only, estimate uncertain)
  confidence = 0.5  →  boost = 1.25  (5 observations, moderate trust)
  confidence = 0.9  →  boost = 1.45  (9+ observations, high trust)

  Effect: when we're sure of the estimate, we apply WSJF more aggressively.
  When uncertain, we stay closer to pure priority ordering.


Step 3 — Aging Factor (anti-starvation)
────────────────────────────────────────────────────────
  if job has waited > 10 minutes:
    extra_wait_minutes = wait_minutes - 10
    aging_factor = 1.0 + min(extra_wait_minutes × 0.0002, 0.5)

  Wait time │  Aging factor
  ──────────│──────────────
  < 10 min  │  1.00  (no boost)
  1 hour    │  1.06
  10 hours  │  1.12  (approx)
  50 hours  │  1.50  (capped at +50%)

  A long job that has waited 50 hours gets its score multiplied by 1.5,
  enough to eventually outrank competing short jobs.


Step 4 — Policy Multiplier
────────────────────────────────────────────────────────
  Evaluated from operator YAML — see Policy Engine section.
  Range: [0.5, 2.0]
```

---

### 4. Policy Engine

**File:** `pkg/policy/`

The policy engine lets operators define **scheduling instructions in YAML** that adjust job scores without any code changes. Policies are evaluated once per scheduling session.

#### Policy YAML Structure

```yaml
policies:
  - name: my-policy
    enabled: true
    rules:
      - name: rule-name
        condition:
          type: cluster_utilization   # metric to test
          operator: gt                # gt | lt | ge | le
          threshold: 0.75             # value to compare against
        action: prefer_shortest_job   # scheduling preference
        weight: 2.0                   # score multiplier strength
```

#### Available Condition Types

| Type | Measures | Example |
|---|---|---|
| `always` | — always true | unconditional rules |
| `cluster_utilization` | fraction of total cluster CPU used | `0.0` – `1.0` |
| `gpu_utilization` | fraction of total cluster GPU used | `0.0` – `1.0` |
| `queue_depth` | number of pending jobs | integer |

#### Available Actions

| Action | Effect |
|---|---|
| `prefer_shortest_job` | Multiplies short jobs (< 30 min) by `weight`, long jobs by `1/weight` |
| `prefer_longest_job` | Inverse of above — useful for filling idle off-peak capacity |
| `prefer_gpu_jobs` | Multiplies GPU-bound jobs by `weight`, others unchanged |
| `prefer_cpu_jobs` | Multiplies CPU-bound jobs by `weight`, others unchanged |
| `fair_share` | No adjustment — pure priority ordering |

#### Default Policy (shipped)

```
cluster_utilization > 0.75  →  prefer_shortest_job × 2.0   (heavy load)
cluster_utilization > 0.50  →  prefer_shortest_job × 1.5   (medium load)
gpu_utilization < 0.40      →  prefer_gpu_jobs × 1.8        (idle GPUs)
queue_depth > 20            →  prefer_shortest_job × 1.3   (deep queue)
always                      →  prefer_shortest_job × 1.1   (baseline)
```

Rules are evaluated **in order**; the first matching rule fires and its multiplier is applied. This gives you fine-grained control: peak-hour behaviour differs from off-peak without any restarts.

---

## Scheduling Decision Flow

End-to-end flow for a single scheduling cycle:

```
Kubernetes API
      │  new Volcano Job submitted
      ▼
Volcano Scheduler (enqueue action)
      │
      │  job enters pending queue
      ▼
┌─────────────────────────────────────────────────────────────┐
│                    OnSessionOpen                             │
│                                                             │
│  For each pending job:                                       │
│                                                             │
│  1. WorkloadAnalyzer.Analyze(job)                           │
│     └─▶ WorkloadProfile { type, class, cpu, mem, gpu, sig } │
│                                                             │
│  2. CombinedEstimator.Estimate(profile)                     │
│     ├─▶ user annotation?      yes ──▶ EstimateResult(1.0)  │
│     ├─▶ history (sig)?        yes ──▶ EstimateResult(EWMA) │
│     └─▶ heuristic fallback         ──▶ EstimateResult(0.2) │
│                                                             │
│  3. computeClusterState(session)                            │
│     └─▶ ClusterState { cpuUtil, gpuUtil, pendingJobs }      │
│                                                             │
│  4. JobOrderFn called for each job pair (l, r)              │
│     ├─▶ scoreL = jobScore(l, ctxL, state)                  │
│     ├─▶ scoreR = jobScore(r, ctxR, state)                  │
│     └─▶ return -1/0/1  (sort order)                         │
└─────────────────────────────────────────────────────────────┘
      │
      │  jobs sorted by descending score
      ▼
Volcano allocate action
      │
      │  for each job (highest score first):
      │    for each task in job:
      │      NodeOrderFn(task, node) → float64 score per node
      │      pick highest-scoring node with sufficient idle resources
      ▼
Pod scheduled → kubelet runs container
      │
      │  (future) job completion event
      ▼
CombinedEstimator.RecordCompletion(signature, actualRuntime)
      │
      ▼
RuntimeStore.Record(sig, actual)   ←── EWMA updated, future jobs benefit
```

---

## Node Scoring Logic

Each node receives a score in `[0, 100]` for a given task:

```
nodeScore = GPU component (0–50) + CPU component (0–30) + Memory component (0–20)
```

### GPU Component (0–50 pts)

```
if job is gpu-bound:
  if node has NO idle GPU:
    return 0  ← HARD EXCLUSION (GPU jobs never land on CPU nodes)
  else:
    score += 50 × min(taskGPU / idleGPU, 1.0)

if job is NOT gpu-bound:
  GPU component = 0
```

### CPU Component (0–30 pts)

The scheduler rewards placing a job in the **utilisation sweet-spot** (40–80% of available CPU), which leaves headroom for system processes and avoids noisy-neighbour effects:

```
ratio = task.milliCPU / node.idle.milliCPU

ratio          score
───────────────────────────────────────
0.0 – 0.4     proportional (0–30 pts)   under-utilised
0.4 – 0.8     30 pts                    ← sweet spot
0.8 – 1.0     decreasing (30–0 pts)     approaching full
> 1.0         0 pts                     not enough CPU
```

```
      30 │         ████████████
         │       ██            ██
  score  │     ██                ██
         │   ██                    ██
       0 └───────────────────────────── ratio
         0  0.4          0.8       1.0
```

### Memory Component (0–20 pts)

```
memRatio = task.memory / node.idle.memory

if memRatio ≤ 1.0:
  score += 20 × min(memRatio × 2, 1.0)
```

Memory scoring is linear with a soft cap: filling up to 50% of free memory gives full 20 pts.

---

## Anti-Starvation Mechanism

Long-running jobs would never be scheduled in a pure SJF system. The aging factor prevents this:

```
               aging factor
                    │
               1.50 ┤                                    ╭─────── (capped)
                    │                               ╭────╯
               1.25 ┤                         ╭────╯
                    │                   ╭────╯
               1.10 ┤             ╭────╯
                    │       ╭────╯
               1.00 ┤───────╯
                    └───────────────────────────────────── wait time
                    0     10m   1h    10h   25h   50h+
```

- **0–10 min:** no aging (new jobs aren't boosted)
- **10 min – 50 h:** score grows linearly (+0.02% per minute of extra wait)
- **> 50 h:** capped at +50% to prevent runaway score inflation

A `large-llm-pretrain` job with a base score of `0.000083` gains enough aging after ~50 hours to outrank a fresh `quick-finetune` with score `0.00222` only if no new short jobs keep arriving. In practice the cluster drains short jobs rapidly and long jobs run during quieter windows.

---

## Configuration

### Volcano Scheduler ConfigMap

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: volcano-scheduler-configmap
  namespace: volcano-system
data:
  volcano-scheduler.conf: |
    actions: "enqueue, allocate, backfill, preempt"
    tiers:
    - plugins:
      - name: priority
      - name: gang
      - name: conformance
      - name: smart-scheduler          # ← add here
        arguments:
          policy-file: /etc/smart-scheduler/policies/default.yaml
    - plugins:
      - name: overcommit
      - name: drf
      - name: binpack
      - name: proportion
```

### Plugin Arguments

| Argument | Default | Description |
|---|---|---|
| `policy-file` | _(none)_ | Path to the policy YAML file mounted in the pod |

### Policy File Quick Reference

```yaml
policies:
  - name: maximize-throughput   # name for logging/debugging
    enabled: true               # only enabled policies are loaded
    rules:
      - name: peak-hours
        condition:
          type: cluster_utilization   # cluster_utilization | gpu_utilization | queue_depth | always
          operator: gt               # gt | lt | ge | le
          threshold: 0.75
        action: prefer_shortest_job  # see actions table
        weight: 2.0                  # multiplier strength [0.5, 2.0]
```

---

## Job Annotations Reference

Add these to your Volcano `Job` or `PodGroup` metadata:

```yaml
metadata:
  annotations:
    # Override auto-detected workload type
    smart-scheduler.examar.io/workload-type: "ml-training"
    # Valid values: ml-training | ml-inference | spark | flink | mpi | batch

    # Directly specify expected runtime (highest priority estimate source)
    smart-scheduler.examar.io/estimated-runtime: "2h30m"
    # Go duration format: 45m, 2h, 1h30m, 24h

    # ML training hints (used when no estimated-runtime is given)
    smart-scheduler.examar.io/epochs: "50"
    smart-scheduler.examar.io/data-size-gb: "200"

    # Spark/Flink hint
    smart-scheduler.examar.io/executors: "20"

    # Boost or lower this job's scheduling weight (default: 1.0)
    # A value of 2.0 doubles this job's score; 0.5 halves it
    smart-scheduler.examar.io/priority-weight: "1.5"
```

---

## Deploying on Kubernetes

### Prerequisites

- A running Kubernetes cluster (v1.21+)
- Volcano CRDs installed:
  ```bash
  kubectl apply -f https://raw.githubusercontent.com/volcano-sh/volcano/master/installer/volcano-development.yaml
  ```

### 1. Download the binaries

```bash
BASE=https://github.com/ArrawAI/smart-scheduler/releases/download/v0.1.0-alpha.1
for bin in smart-scheduler vc-controller-manager vc-webhook-manager vc-agent vcctl; do
  curl -fsSL $BASE/$bin -o /usr/local/bin/$bin && chmod +x /usr/local/bin/$bin
done
```

### 2. Apply the Kubernetes manifests

```bash
RAW=https://raw.githubusercontent.com/ArrawAI/smart-scheduler/master/installer/kubernetes

kubectl apply -f $RAW/namespace.yaml
kubectl apply -f $RAW/rbac.yaml
kubectl apply -f $RAW/scheduler-configmap.yaml
kubectl apply -f $RAW/deployment.yaml
```

### 3. Verify

```bash
kubectl get pods -n smart-scheduler-system
kubectl logs -n smart-scheduler-system deploy/smart-scheduler | grep "smart-scheduler"
```

### 4. Submit jobs

```bash
kubectl apply -f https://raw.githubusercontent.com/ArrawAI/smart-scheduler/master/example/example-jobs.yaml
```

Watch the WSJF ordering in action:

```bash
kubectl get pods -n default -w
vcctl jobs list
```

---

## Building from Source

### Prerequisites

- Go 1.25+
- Volcano source cloned alongside this repo:
  ```bash
  git clone https://github.com/volcano-sh/volcano.git ../Orchestartion-VC/volcano
  ```
  *(or update the `replace` directives in `go.mod` to point to your local clone)*

### Build smart-scheduler only

```bash
git clone https://github.com/ArrawAI/smart-scheduler.git
cd smart-scheduler
go mod tidy
CGO_ENABLED=0 go build -o _output/bin/smart-scheduler ./cmd/smart-scheduler
```

Or via Make:

```bash
make build
```

### Build everything (smart-scheduler + full Volcano engine)

```bash
bash hack/build.sh
# All binaries land in _output/bin/
```

### Run tests

```bash
go test ./...
```

---

## Roadmap

| Feature | Status |
|---|---|
| WSJF core algorithm | ✅ Done |
| Workload auto-detection | ✅ Done |
| EWMA historical runtime learning | ✅ Done |
| YAML policy engine | ✅ Done |
| GPU-aware node scoring | ✅ Done |
| Anti-starvation aging | ✅ Done |
| Completion event watcher (real EWMA feedback loop) | 🔄 Planned |
| Prometheus metrics (score, estimate, confidence) | 🔄 Planned |
| Web UI for runtime history inspection | 🔄 Planned |
| Multi-cluster support | 🔄 Planned |
| ML-based runtime prediction (replace heuristic) | 🔄 Planned |

---

## License

Apache 2.0 — see [LICENSE](LICENSE)

---

*Built on [Volcano](https://volcano.sh) — the cloud-native batch scheduling system.*

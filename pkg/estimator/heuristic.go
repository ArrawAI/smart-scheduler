package estimator

import (
	"math"
	"time"

	"examar.io/smart-scheduler/pkg/analyzer"
)

// HeuristicEstimator uses rule-based domain knowledge to estimate runtimes
// when no historical data is available. Confidence is always low (0.2) because
// these estimates may be far from reality for any specific job.
type HeuristicEstimator struct{}

// NewHeuristicEstimator returns a ready estimator.
func NewHeuristicEstimator() *HeuristicEstimator { return &HeuristicEstimator{} }

// Estimate returns a heuristic EstimateResult for the given profile.
func (h *HeuristicEstimator) Estimate(p *analyzer.WorkloadProfile) EstimateResult {
	var est time.Duration

	switch p.WorkloadType {
	case analyzer.WorkloadTypeMLTraining:
		est = h.estimateMLTraining(p)
	case analyzer.WorkloadTypeMLInference:
		// Inference jobs are typically short bursts
		est = 5 * time.Minute
	case analyzer.WorkloadTypeSpark:
		est = h.estimateSpark(p)
	case analyzer.WorkloadTypeFlink:
		// Flink streaming jobs are long-lived; default to 4 h
		est = 4 * time.Hour
	case analyzer.WorkloadTypeMPI:
		est = h.estimateMPI(p)
	default:
		est = h.estimateBatch(p)
	}

	return EstimateResult{Estimate: est, Confidence: 0.2, Source: "heuristic"}
}

// estimateMLTraining: baseline is 2 h / GPU count.
// If the user provided epoch or dataset hints, use them to refine.
func (h *HeuristicEstimator) estimateMLTraining(p *analyzer.WorkloadProfile) time.Duration {
	gpus := max(p.GPURequest, 1)
	base := time.Duration(float64(2*time.Hour) / float64(gpus))

	if p.Epochs > 0 {
		// ~30 s per epoch on a single GPU, parallelised across GPUs
		epochEst := time.Duration(p.Epochs*30) * time.Second / time.Duration(gpus)
		if p.DataSizeGB > 0 {
			// Larger datasets slow down each epoch: +5 s per GB
			perEpochOverhead := time.Duration(p.DataSizeGB*5) * time.Second
			epochEst += perEpochOverhead * time.Duration(p.Epochs)
		}
		if epochEst > base {
			return epochEst
		}
	}

	if p.DataSizeGB > 0 {
		// Fallback: 10 s per GB on a single GPU
		dataEst := time.Duration(p.DataSizeGB*10) * time.Second / time.Duration(gpus)
		if dataEst > base {
			return dataEst
		}
	}

	return base
}

// estimateSpark: 60 s per GB of data split across executors.
// Default: 30 min when no hints are provided.
func (h *HeuristicEstimator) estimateSpark(p *analyzer.WorkloadProfile) time.Duration {
	executors := max(p.Executors, 1)
	if p.DataSizeGB > 0 {
		secs := p.DataSizeGB * 60.0 / float64(executors)
		return time.Duration(secs) * time.Second
	}
	return 30 * time.Minute
}

// estimateMPI: 1 h baseline, reduced logarithmically as CPU count grows
// (more ranks = faster, but with diminishing returns).
func (h *HeuristicEstimator) estimateMPI(p *analyzer.WorkloadProfile) time.Duration {
	cpus := math.Max(p.CPURequest, 1)
	secs := float64(time.Hour) / math.Log2(cpus+1)
	return time.Duration(secs)
}

// estimateBatch: 5 min per CPU core requested.
func (h *HeuristicEstimator) estimateBatch(p *analyzer.WorkloadProfile) time.Duration {
	cpus := math.Max(p.CPURequest, 1)
	return time.Duration(cpus*5) * time.Minute
}

func max[T int64 | float64](a, b T) T {
	if a > b {
		return a
	}
	return b
}

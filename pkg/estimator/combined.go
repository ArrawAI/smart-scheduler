package estimator

import (
	"time"

	"k8s.io/klog/v2"

	"examar.io/smart-scheduler/pkg/analyzer"
)

// CombinedEstimator merges three estimate sources in priority order:
//
//  1. User annotation  (confidence 1.0 — operator knows best)
//  2. Historical EWMA  (confidence grows with observation count, up to 0.9)
//  3. Heuristic rules  (confidence 0.2 — domain knowledge fallback)
//
// When historical confidence is between 0.3 and 0.5 the estimate is
// linearly blended with the heuristic so both sources contribute.
type CombinedEstimator struct {
	store     *RuntimeStore
	heuristic *HeuristicEstimator
}

// NewCombinedEstimator returns a ready estimator backed by the given store.
func NewCombinedEstimator(store *RuntimeStore) *CombinedEstimator {
	return &CombinedEstimator{
		store:     store,
		heuristic: NewHeuristicEstimator(),
	}
}

// Estimate returns the best available runtime prediction for the job.
func (c *CombinedEstimator) Estimate(profile *analyzer.WorkloadProfile) *EstimateResult {
	// --- 1. User-provided annotation wins ---
	if profile.UserEstimate > 0 {
		r := &EstimateResult{
			Estimate:   profile.UserEstimate,
			Confidence: 1.0,
			Source:     "user",
		}
		klog.V(5).Infof("[smart-scheduler/estimator] sig=%s source=user est=%v", profile.Signature, r.Estimate)
		return r
	}

	heurResult := c.heuristic.Estimate(profile)

	// --- 2. Historical data ---
	stats, hasHistory := c.store.Get(profile.Signature)
	if !hasHistory {
		klog.V(5).Infof("[smart-scheduler/estimator] sig=%s source=heuristic est=%v", profile.Signature, heurResult.Estimate)
		return &heurResult
	}

	historicalConf := c.store.Confidence(profile.Signature)

	// --- 3a. High confidence: trust history ---
	if historicalConf >= 0.5 {
		r := &EstimateResult{
			Estimate:   stats.EWMA,
			Confidence: historicalConf,
			Source:     "historical",
		}
		klog.V(5).Infof("[smart-scheduler/estimator] sig=%s source=historical est=%v conf=%.2f",
			profile.Signature, r.Estimate, historicalConf)
		return r
	}

	// --- 3b. Low confidence: linearly blend historical and heuristic ---
	blended := time.Duration(
		float64(stats.EWMA)*historicalConf +
			float64(heurResult.Estimate)*(1-historicalConf),
	)
	r := &EstimateResult{
		Estimate:   blended,
		Confidence: historicalConf,
		Source:     "blended",
	}
	klog.V(5).Infof("[smart-scheduler/estimator] sig=%s source=blended est=%v conf=%.2f",
		profile.Signature, r.Estimate, historicalConf)
	return r
}

// RecordCompletion feeds an observed runtime back into the historical store.
// Call this whenever a Volcano job reaches a terminal state.
func (c *CombinedEstimator) RecordCompletion(signature string, actual time.Duration) {
	c.store.Record(signature, actual)
}

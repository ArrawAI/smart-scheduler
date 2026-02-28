// Package estimator predicts how long a Volcano job will run.
// Estimates drive the WSJF (Weighted Shortest Job First) ordering in the plugin.
package estimator

import "time"

// EstimateResult is a runtime prediction with a confidence score.
type EstimateResult struct {
	// Estimate is the predicted total runtime.
	Estimate time.Duration

	// Confidence is in [0.0, 1.0].
	// 0.0 = pure guess, 1.0 = user-provided or highly reliable historical data.
	Confidence float64

	// Source describes how the estimate was produced:
	// "user", "historical", "heuristic", or "blended".
	Source string
}

// RuntimeStats holds the EWMA-smoothed runtime history for a job signature.
type RuntimeStats struct {
	// EWMA is the exponentially-weighted moving average of observed runtimes.
	EWMA time.Duration

	// Count is the total number of completions recorded.
	Count int
}

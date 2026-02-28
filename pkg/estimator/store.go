package estimator

import (
	"math"
	"sync"
	"time"

	"k8s.io/klog/v2"
)

// ewmaAlpha is the learning rate for exponentially-weighted moving average.
// 0.3 means recent observations have more weight but history still matters.
const ewmaAlpha = 0.3

// RuntimeStore keeps an in-memory history of observed job runtimes, keyed by
// job signature. It is safe for concurrent use.
type RuntimeStore struct {
	mu      sync.RWMutex
	records map[string]*RuntimeStats
}

// NewRuntimeStore returns an empty store.
func NewRuntimeStore() *RuntimeStore {
	return &RuntimeStore{records: make(map[string]*RuntimeStats)}
}

// Get returns the historical stats for a signature, or (nil, false) if unknown.
func (s *RuntimeStore) Get(sig string) (*RuntimeStats, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st, ok := s.records[sig]
	return st, ok
}

// Record integrates a new observed runtime into the history for sig.
// On first observation it creates the entry; on subsequent ones it applies EWMA.
func (s *RuntimeStore) Record(sig string, actual time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if st, ok := s.records[sig]; ok {
		updated := time.Duration(
			float64(actual)*ewmaAlpha + float64(st.EWMA)*(1-ewmaAlpha),
		)
		st.EWMA = updated
		st.Count++
		klog.V(4).Infof("[smart-scheduler/store] sig=%s ewma=%v count=%d", sig, updated, st.Count)
	} else {
		s.records[sig] = &RuntimeStats{EWMA: actual, Count: 1}
		klog.V(4).Infof("[smart-scheduler/store] new sig=%s first_obs=%v", sig, actual)
	}
}

// Confidence returns a [0, 0.9] confidence score based on how many
// observations have been recorded. Confidence grows at 0.1 per observation
// and is capped at 0.9 so heuristic input is never fully ignored.
func (s *RuntimeStore) Confidence(sig string) float64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st, ok := s.records[sig]
	if !ok {
		return 0.0
	}
	return math.Min(0.9, float64(st.Count)*0.1)
}

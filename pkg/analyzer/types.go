// Package analyzer classifies Volcano jobs into workload profiles so the
// scheduler can make runtime-aware decisions.
package analyzer

import "time"

// WorkloadType is the category of a batch job.
type WorkloadType string

const (
	WorkloadTypeMLTraining  WorkloadType = "ml-training"
	WorkloadTypeMLInference WorkloadType = "ml-inference"
	WorkloadTypeSpark       WorkloadType = "spark"
	WorkloadTypeFlink       WorkloadType = "flink"
	WorkloadTypeMPI         WorkloadType = "mpi"
	WorkloadTypeBatch       WorkloadType = "batch"
	WorkloadTypeUnknown     WorkloadType = "unknown"
)

// ResourceClass describes the dominant resource pressure of a job.
type ResourceClass string

const (
	ResourceClassGPUBound    ResourceClass = "gpu-bound"
	ResourceClassCPUBound    ResourceClass = "cpu-bound"
	ResourceClassMemoryBound ResourceClass = "memory-bound"
	ResourceClassBalanced    ResourceClass = "balanced"
)

// WorkloadProfile is the analysis result for a single Volcano job.
// It drives both runtime estimation and node scoring.
type WorkloadProfile struct {
	WorkloadType  WorkloadType
	ResourceClass ResourceClass

	// Aggregated resource requests across all tasks
	CPURequest    float64 // cores
	MemoryRequest float64 // GiB
	GPURequest    int64   // number of GPUs

	// Optional hints read from PodGroup / Job annotations
	UserEstimate   time.Duration // smart-scheduler.examar.io/estimated-runtime
	Epochs         int64         // smart-scheduler.examar.io/epochs
	DataSizeGB     float64       // smart-scheduler.examar.io/data-size-gb
	Executors      int64         // smart-scheduler.examar.io/executors
	PriorityWeight float64       // smart-scheduler.examar.io/priority-weight (default 1.0)

	// Signature groups similar jobs for historical matching.
	// Format: hex(md5(namePrefix:type:class:cpuBucket:memBucket:gpuCount)[:6])
	Signature string
}

// Annotation keys understood by the smart-scheduler.
const (
	AnnotationWorkloadType     = "smart-scheduler.examar.io/workload-type"
	AnnotationEstimatedRuntime = "smart-scheduler.examar.io/estimated-runtime"
	AnnotationEpochs           = "smart-scheduler.examar.io/epochs"
	AnnotationDataSizeGB       = "smart-scheduler.examar.io/data-size-gb"
	AnnotationExecutors        = "smart-scheduler.examar.io/executors"
	AnnotationPriorityWeight   = "smart-scheduler.examar.io/priority-weight"
)

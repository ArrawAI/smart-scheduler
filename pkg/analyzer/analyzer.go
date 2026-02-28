package analyzer

import (
	"crypto/md5"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"k8s.io/klog/v2"

	"volcano.sh/volcano/pkg/scheduler/api"
)

// image substrings used to auto-detect workload type
var mlImages = []string{
	"tensorflow", "pytorch", "torch", "mindspore", "paddlepaddle",
	"mxnet", "horovod", "deepspeed", "nvidia/cuda", "nvcr.io/nvidia",
	"huggingface", "transformers",
}

var sparkImages = []string{"spark", "pyspark", "apache/spark"}
var flinkImages = []string{"flink", "apache/flink"}

// WorkloadAnalyzer builds a WorkloadProfile from a Volcano JobInfo.
type WorkloadAnalyzer struct{}

// NewWorkloadAnalyzer returns a ready analyzer.
func NewWorkloadAnalyzer() *WorkloadAnalyzer { return &WorkloadAnalyzer{} }

// Analyze returns a WorkloadProfile for the given job. It never returns nil.
func (a *WorkloadAnalyzer) Analyze(job *api.JobInfo) *WorkloadProfile {
	p := &WorkloadProfile{
		WorkloadType:   WorkloadTypeUnknown,
		ResourceClass:  ResourceClassBalanced,
		PriorityWeight: 1.0,
	}

	// --- Aggregate resource requests across all tasks ---
	for _, task := range job.Tasks {
		if task.Resreq == nil {
			continue
		}
		p.CPURequest += task.Resreq.MilliCPU / 1000.0
		p.MemoryRequest += task.Resreq.Memory / (1024 * 1024 * 1024)
		if gpu, ok := task.Resreq.ScalarResources["nvidia.com/gpu"]; ok {
			p.GPURequest += int64(gpu / 1000)
		}
	}

	// --- Read annotations (PodGroup wins over Job annotations) ---
	annotations := make(map[string]string)
	if job.PodGroup != nil && job.PodGroup.Annotations != nil {
		for k, v := range job.PodGroup.Annotations {
			annotations[k] = v
		}
	}

	if wt, ok := annotations[AnnotationWorkloadType]; ok {
		p.WorkloadType = WorkloadType(wt)
	}
	if est, ok := annotations[AnnotationEstimatedRuntime]; ok {
		if d, err := time.ParseDuration(est); err == nil {
			p.UserEstimate = d
		}
	}
	if v, ok := annotations[AnnotationEpochs]; ok {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			p.Epochs = n
		}
	}
	if v, ok := annotations[AnnotationDataSizeGB]; ok {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			p.DataSizeGB = f
		}
	}
	if v, ok := annotations[AnnotationExecutors]; ok {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			p.Executors = n
		}
	}
	if v, ok := annotations[AnnotationPriorityWeight]; ok {
		if f, err := strconv.ParseFloat(v, 64); err == nil && f > 0 {
			p.PriorityWeight = f
		}
	}

	// --- Auto-detect workload type from container images if not explicit ---
	if p.WorkloadType == WorkloadTypeUnknown {
		p.WorkloadType = a.detectFromImages(job)
	}

	// --- GPU presence as final ML fallback ---
	if p.WorkloadType == WorkloadTypeUnknown && p.GPURequest > 0 {
		p.WorkloadType = WorkloadTypeMLTraining
	}

	// --- Classify dominant resource ---
	p.ResourceClass = classifyResources(p)

	// --- Build signature for historical grouping ---
	p.Signature = buildSignature(job, p)

	klog.V(4).Infof("[smart-scheduler] Job <%s/%s>: type=%s class=%s cpu=%.1f mem=%.1fGiB gpu=%d sig=%s",
		job.Namespace, job.Name, p.WorkloadType, p.ResourceClass,
		p.CPURequest, p.MemoryRequest, p.GPURequest, p.Signature)

	return p
}

func (a *WorkloadAnalyzer) detectFromImages(job *api.JobInfo) WorkloadType {
	for _, task := range job.Tasks {
		if task.Pod == nil {
			continue
		}
		for _, c := range task.Pod.Spec.Containers {
			img := strings.ToLower(c.Image)
			for _, pat := range mlImages {
				if strings.Contains(img, pat) {
					return WorkloadTypeMLTraining
				}
			}
			for _, pat := range sparkImages {
				if strings.Contains(img, pat) {
					return WorkloadTypeSpark
				}
			}
			for _, pat := range flinkImages {
				if strings.Contains(img, pat) {
					return WorkloadTypeFlink
				}
			}
		}
		// MPI label detection
		if task.Pod.Labels != nil {
			if _, ok := task.Pod.Labels["mpi-job-name"]; ok {
				return WorkloadTypeMPI
			}
		}
	}
	return WorkloadTypeBatch
}

func classifyResources(p *WorkloadProfile) ResourceClass {
	if p.GPURequest > 0 {
		return ResourceClassGPUBound
	}
	if p.MemoryRequest > p.CPURequest*4 {
		return ResourceClassMemoryBound
	}
	if p.CPURequest > p.MemoryRequest*2 {
		return ResourceClassCPUBound
	}
	return ResourceClassBalanced
}

// buildSignature creates a short stable identifier for a class of similar jobs.
// Jobs that share the same signature pool their historical runtime data.
func buildSignature(job *api.JobInfo, p *WorkloadProfile) string {
	// Use the job name prefix (up to first separator) to group reruns of the same workload
	prefix := job.Name
	if idx := strings.IndexAny(prefix, "-_."); idx > 0 {
		prefix = prefix[:idx]
	}

	cpuBkt := int(bucketize(p.CPURequest, []float64{1, 4, 8, 16, 32, 64, 128}))
	memBkt := int(bucketize(p.MemoryRequest, []float64{4, 16, 32, 64, 128, 256, 512}))

	raw := fmt.Sprintf("%s|%s|%s|cpu%d|mem%d|gpu%d",
		prefix, p.WorkloadType, p.ResourceClass, cpuBkt, memBkt, p.GPURequest)
	h := md5.Sum([]byte(raw))
	return fmt.Sprintf("%x", h[:6])
}

func bucketize(val float64, buckets []float64) float64 {
	for _, b := range buckets {
		if val <= b {
			return b
		}
	}
	top := buckets[len(buckets)-1]
	return math.Ceil(val/top) * top
}

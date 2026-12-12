package sim

import "slices"

type Percentiles struct {
	P50 int64 `json:"p50_us"`
	P95 int64 `json:"p95_us"`
	P99 int64 `json:"p99_us"`
}

type Result struct {
	Policy            Policy       `json:"policy"`
	Requests          int          `json:"requests"`
	TTFT              Percentiles  `json:"ttft"`
	EndToEnd          Percentiles  `json:"end_to_end"`
	Queue             Percentiles  `json:"queue"`
	PromptTokens      int64        `json:"prompt_tokens"`
	ReusedTokens      int64        `json:"reused_prompt_tokens"`
	OutputTokens      int64        `json:"output_tokens"`
	CacheHitPercent   float64      `json:"prompt_tokens_reused_pct"`
	Evictions         int64        `json:"cache_evictions"`
	SLOMet            int          `json:"slo_met"`
	SLOPercent        float64      `json:"slo_met_pct"`
	Goodput           float64      `json:"slo_requests_per_second"`
	SimulatedUS       int64        `json:"simulated_us"`
	ReplicaBusyPct    float64      `json:"replica_busy_pct"`
	Iterations        int64        `json:"iterations"`
	RouteCacheLookups int64        `json:"routing_cache_lookups"`
	Split             *SplitResult `json:"split,omitempty"`
}

type SplitResult struct {
	PrefillReplicas int         `json:"prefill_replicas"`
	DecodeReplicas  int         `json:"decode_replicas"`
	PrefillQueue    Percentiles `json:"prefill_queue"`
	FabricQueue     Percentiles `json:"fabric_queue"`
	Transfer        Percentiles `json:"kv_transfer"`
	DecodeQueue     Percentiles `json:"decode_queue"`
	KVBytes         uint64      `json:"kv_bytes_transferred"`
	PrefillBusyPct  float64     `json:"prefill_busy_pct"`
	FabricBusyPct   float64     `json:"fabric_busy_pct"`
	DecodeBusyPct   float64     `json:"decode_busy_pct"`
}

type splitMeasurements struct {
	result                              SplitResult
	prefillQueue, fabricQueue, transfer []int64
	decodeQueue                         []int64
	prefillBusyUS, fabricBusyUS         float64
}

type measurements struct {
	result           Result
	ttft, e2e, queue []int64
	replicaBusyUS    float64
	split            *splitMeasurements
}

func newMeasurements(policy Policy, count int, config Config) measurements {
	m := measurements{
		result: Result{Policy: policy},
		ttft:   make([]int64, 0, count),
		e2e:    make([]int64, 0, count),
		queue:  make([]int64, 0, count),
	}
	if config.PrefillReplicas > 0 {
		m.split = &splitMeasurements{
			result: SplitResult{
				PrefillReplicas: config.PrefillReplicas,
				DecodeReplicas:  config.Replicas - config.PrefillReplicas,
			},
			prefillQueue: make([]int64, 0, count),
			fabricQueue:  make([]int64, 0, count),
			transfer:     make([]int64, 0, count),
			decodeQueue:  make([]int64, 0, count),
		}
	}
	return m
}

func (m *measurements) summarize(elapsed int64, replicas int) Result {
	r := m.result
	r.Requests = len(m.e2e)
	r.TTFT, r.EndToEnd, r.Queue = percentiles(m.ttft), percentiles(m.e2e), percentiles(m.queue)
	r.CacheHitPercent = 100 * float64(r.ReusedTokens) / float64(r.PromptTokens)
	r.SLOPercent = 100 * float64(r.SLOMet) / float64(r.Requests)
	r.SimulatedUS = elapsed
	r.Goodput = float64(r.SLOMet) * 1_000_000 / float64(elapsed)
	r.ReplicaBusyPct = 100 * m.replicaBusyUS / (float64(elapsed) * float64(replicas))
	if s := m.split; s != nil {
		s.result.PrefillQueue = percentiles(s.prefillQueue)
		s.result.FabricQueue = percentiles(s.fabricQueue)
		s.result.Transfer = percentiles(s.transfer)
		s.result.DecodeQueue = percentiles(s.decodeQueue)
		s.result.PrefillBusyPct = 100 * s.prefillBusyUS / (float64(elapsed) * float64(s.result.PrefillReplicas))
		s.result.FabricBusyPct = 100 * s.fabricBusyUS / float64(elapsed)
		s.result.DecodeBusyPct = 100 * (m.replicaBusyUS - s.prefillBusyUS) / (float64(elapsed) * float64(s.result.DecodeReplicas))
		r.Split = &s.result
	}
	return r
}

func percentiles(values []int64) Percentiles {
	slices.Sort(values)
	rank := func(p int) int { return (p*len(values)+99)/100 - 1 }
	return Percentiles{P50: values[rank(50)], P95: values[rank(95)], P99: values[rank(99)]}
}

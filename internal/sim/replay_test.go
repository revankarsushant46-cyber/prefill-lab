package sim

import (
	"context"
	"testing"
)

func smallConfig() Config {
	return Config{
		Replicas: 1, BatchSize: 1, CacheBlocks: 2, BlockTokens: 4,
		PrefillBudget: 4, PrefillPerSecond: 1_000_000, StepOverheadUS: 1, DecodeStepUS: 5,
		TTFTTargetUS: 12, E2ETargetUS: 20,
	}
}

func TestReplayCountsPrefillReuseAndSLO(t *testing.T) {
	requests := []Request{
		{At: 0, Blocks: []uint64{1, 2}, Prompt: 8, Output: 2},
		{At: 22, Blocks: []uint64{1, 2}, Prompt: 8, Output: 1},
	}
	result, err := Replay(context.Background(), smallConfig(), requests, Balanced)
	if err != nil {
		t.Fatal(err)
	}
	if result.ReusedTokens != 7 || result.PromptTokens != 16 || result.OutputTokens != 3 {
		t.Fatalf("wrong token totals: %+v", result)
	}
	if result.TTFT != (Percentiles{P50: 8, P95: 16, P99: 16}) ||
		result.EndToEnd.P95 != 22 || result.SLOMet != 1 || result.SimulatedUS != 30 {
		t.Fatalf("wrong latency or SLO: %+v", result)
	}
}

func TestReplayBatchesEqualTimeArrivals(t *testing.T) {
	config := smallConfig()
	config.BatchSize = 2
	requests := []Request{{Prompt: 4, Output: 1}, {Prompt: 4, Output: 1}}
	result, err := Replay(context.Background(), config, requests, RoundRobin)
	if err != nil {
		t.Fatal(err)
	}
	if result.Queue.P95 != 0 || result.Iterations != 3 || result.TTFT.P50 != 15 || result.TTFT.P95 != 21 {
		t.Fatalf("wrong batch timing: %+v", result)
	}
}

func TestCacheCompletionBecomesVisibleAtArrivalTime(t *testing.T) {
	config := smallConfig()
	config.BatchSize = 2
	requests := []Request{
		{At: 0, Blocks: []uint64{1, 2}, Prompt: 8, Output: 2},
		{At: 10, Blocks: []uint64{1, 2}, Prompt: 8, Output: 1},
	}
	result, err := Replay(context.Background(), config, requests, Balanced)
	if err != nil {
		t.Fatal(err)
	}
	if result.ReusedTokens != 7 || result.Queue.P95 != 0 {
		t.Fatalf("arrival at prefill completion should see the published prefix: %+v", result)
	}
}

func TestCacheFirstAndBalancedTreatHotReplicaDifferently(t *testing.T) {
	config := smallConfig()
	f := fleet{config: config, policy: CacheFirst, workers: make([]replica, 2)}
	f.workers[0].cache.capacity = 2
	f.workers[0].cache.store([]uint64{1, 2})
	f.workers[0].prefillDebt = 100
	request := Request{Blocks: []uint64{1, 2}, Prompt: 8, Output: 1}
	if f.pick(request) != &f.workers[0] {
		t.Fatal("cache-first should prefer the hot replica")
	}
	f.policy = Balanced
	if f.pick(request) != &f.workers[1] {
		t.Fatal("balanced should prefer the idle replica when the queue erases the cache savings")
	}
}

func TestPrefixCacheEvictsAndStopsAtGaps(t *testing.T) {
	cache := prefixCache{capacity: 2}
	cache.store([]uint64{1, 2, 3})
	if cache.match([]uint64{1, 2, 3}) != 2 || cache.match([]uint64{9, 2}) != 0 {
		t.Fatal("cache should retain a contiguous leading prefix")
	}
	cache.store([]uint64{4})
	if cache.match([]uint64{1, 2}) != 1 || cache.evictions != 1 {
		t.Fatal("cache should evict the least recently used block")
	}
}

func TestSplitAddsFabricContentionAndDecodeWait(t *testing.T) {
	config := smallConfig()
	config.Replicas, config.PrefillReplicas = 2, 1
	config.BatchSize, config.PrefillBudget = 2, 8
	config.KVBytesPerToken, config.FabricMiBPerSec, config.FabricLatencyUS = 1, 1, 7
	requests := []Request{{Prompt: 4, Output: 1}, {Prompt: 4, Output: 1}}
	result, err := Replay(context.Background(), config, requests, Balanced)
	if err != nil {
		t.Fatal(err)
	}
	s := result.Split
	if s == nil || s.KVBytes != 8 || s.PrefillQueue.P95 != 0 || s.FabricQueue.P95 != 4 ||
		s.Transfer.P95 != 11 || s.DecodeQueue.P95 != 2 {
		t.Fatalf("wrong split stage timings: %+v", s)
	}
	if result.TTFT.P50 != 26 || result.TTFT.P95 != 32 || result.Queue.P95 != 6 ||
		result.SimulatedUS != 32 || s.FabricBusyPct != 25 || s.DecodeBusyPct != 37.5 {
		t.Fatalf("wrong split aggregate metrics: %+v, %+v", result, s)
	}
}

func TestSplitTransfersFullKVWhenPrefillReusesTokens(t *testing.T) {
	config := smallConfig()
	config.Replicas, config.PrefillReplicas = 2, 1
	config.KVBytesPerToken, config.FabricMiBPerSec = 16, 1024
	requests := []Request{
		{At: 0, Blocks: []uint64{1, 2}, Prompt: 8, Output: 1},
		{At: 10, Blocks: []uint64{1, 2}, Prompt: 8, Output: 1},
	}
	result, err := Replay(context.Background(), config, requests, CacheFirst)
	if err != nil {
		t.Fatal(err)
	}
	if result.ReusedTokens != 7 || result.Split.KVBytes != 256 || result.TTFT.P50 != 13 || result.TTFT.P95 != 17 {
		t.Fatalf("wrong split cache accounting: %+v, %+v", result, result.Split)
	}
}

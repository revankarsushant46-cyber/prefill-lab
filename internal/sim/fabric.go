package sim

import (
	"fmt"
	"math"
)

type transfer struct {
	request queuedRequest
	arrival int64
}

// One FIFO link serializes transfers at the configured aggregate bandwidth.
// Propagation latency may overlap the serialization of the next transfer.
type fabric struct {
	available int64
	inFlight  []transfer
}

func (f *fleet) transfer(q queuedRequest, now int64) error {
	payload := int64(q.Prompt) * f.config.KVBytesPerToken
	rate := f.config.FabricMiBPerSec * (1 << 20)
	wireTime := (payload*1_000_000 + rate - 1) / rate
	start := max(now, f.link.available)
	if start > math.MaxInt64-wireTime-f.config.FabricLatencyUS {
		return fmt.Errorf("simulation clock overflow while scheduling KV transfer")
	}
	m := f.metrics.split
	if uint64(payload) > math.MaxUint64-m.result.KVBytes {
		return fmt.Errorf("total KV transfer size overflow")
	}
	f.link.available = start + wireTime
	arrival := f.link.available + f.config.FabricLatencyUS
	q.queuedUS += start - now
	f.link.inFlight = append(f.link.inFlight, transfer{request: q, arrival: arrival})
	m.result.KVBytes += uint64(payload)
	m.fabricBusyUS += float64(wireTime)
	m.fabricQueue = append(m.fabricQueue, start-now)
	m.transfer = append(m.transfer, arrival-start)
	return nil
}

func (f *fleet) deliver(t transfer) {
	workers := f.workers[f.config.PrefillReplicas:]
	best := &workers[0]
	for i := 1; i < len(workers); i++ {
		if workers[i].outputDebt < best.outputDebt {
			best = &workers[i]
		}
	}
	q := t.request
	q.enteredAt = t.arrival
	best.queue = append(best.queue, q)
	best.outputDebt += int64(q.Output)
	f.markReady(best)
}

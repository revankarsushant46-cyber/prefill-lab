package sim

import (
	"container/heap"
	"context"
	"fmt"
	"math"
)

const MaxArrivalUS = 1_000_000_000_000_000

type stage uint8

const (
	colocated stage = iota
	prefillOnly
	decodeOnly
)

type queuedRequest struct {
	Request
	enteredAt int64
	queuedUS  int64
}

type session struct {
	request         queuedRequest
	prefill, output int
	ttft            int64
}

type replica struct {
	id          int
	stage       stage
	cache       prefixCache
	queue       []queuedRequest
	active      []session
	prefillDebt int64
	outputDebt  int64
	finish      int64
	busy, ready bool
}

type eventHeap []*replica

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].finish == h[j].finish {
		return h[i].id < h[j].id
	}
	return h[i].finish < h[j].finish
}
func (h eventHeap) Swap(i, j int)  { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(item any) { *h = append(*h, item.(*replica)) }
func (h *eventHeap) Pop() any {
	last := len(*h) - 1
	item := (*h)[last]
	*h = (*h)[:last]
	return item
}

type fleet struct {
	config   Config
	policy   Policy
	workers  []replica
	events   eventHeap
	link     fabric
	ready    []*replica
	rotation int
	metrics  measurements
}

// Replay starts with empty caches and leaves the input request slice unchanged.
func Replay(ctx context.Context, config Config, requests []Request, policy Policy) (Result, error) {
	if err := config.Validate(); err != nil {
		return Result{}, err
	}
	if !policy.Valid() {
		return Result{}, fmt.Errorf("unknown policy %q", policy)
	}
	if len(requests) == 0 {
		return Result{}, fmt.Errorf("trace contains no requests")
	}
	var previous int64
	for i, r := range requests {
		if i%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return Result{}, err
			}
		}
		if r.At < previous || r.At > MaxArrivalUS {
			return Result{}, fmt.Errorf("request %d has an invalid arrival time or is out of order", i+1)
		}
		if r.Prompt < 1 || r.Prompt > MaxPromptTokens || r.Output < 1 || r.Output > MaxOutputTokens ||
			len(r.Blocks) > r.Prompt/config.BlockTokens {
			return Result{}, fmt.Errorf("request %d has invalid prompt, output, or prefix lengths", i+1)
		}
		previous = r.At
	}
	f := fleet{
		config: config, policy: policy, workers: make([]replica, config.Replicas),
		metrics: newMeasurements(policy, len(requests), config),
	}
	for i := range f.workers {
		w := &f.workers[i]
		w.id = i
		w.cache.capacity = config.CacheBlocks
		w.active = make([]session, 0, config.BatchSize)
		if config.PrefillReplicas > 0 {
			w.stage = prefillOnly
			if i >= config.PrefillReplicas {
				w.stage = decodeOnly
				w.cache.capacity = 0
			}
		}
	}

	var now int64
	for next := 0; next < len(requests) || len(f.events) > 0 || len(f.link.inFlight) > 0; {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		now = math.MaxInt64
		if next < len(requests) {
			now = requests[next].At
		}
		if len(f.events) > 0 {
			now = min(now, f.events[0].finish)
		}
		if len(f.link.inFlight) > 0 {
			now = min(now, f.link.inFlight[0].arrival)
		}
		for len(f.events) > 0 && f.events[0].finish == now {
			w := heap.Pop(&f.events).(*replica)
			if err := f.finishStep(w, now); err != nil {
				return Result{}, err
			}
			f.markReady(w)
		}
		for len(f.link.inFlight) > 0 && f.link.inFlight[0].arrival == now {
			t := f.link.inFlight[0]
			f.link.inFlight[0] = transfer{}
			f.link.inFlight = f.link.inFlight[1:]
			f.deliver(t)
		}
		for next < len(requests) && requests[next].At == now {
			if next%256 == 0 {
				if err := ctx.Err(); err != nil {
					return Result{}, err
				}
			}
			f.dispatch(requests[next])
			next++
		}
		for _, w := range f.ready {
			if err := f.startStep(w, now); err != nil {
				return Result{}, err
			}
		}
		f.ready = f.ready[:0]
	}
	for i := range f.workers {
		f.metrics.result.Evictions += f.workers[i].cache.evictions
	}
	return f.metrics.summarize(now-requests[0].At, config.Replicas), nil
}

func (f *fleet) markReady(w *replica) {
	if !w.busy && !w.ready {
		w.ready = true
		f.ready = append(f.ready, w)
	}
}

func (f *fleet) dispatch(r Request) {
	w := f.pick(r)
	w.queue = append(w.queue, queuedRequest{Request: r, enteredAt: r.At})
	w.prefillDebt += int64(r.Prompt)
	if w.stage == colocated {
		w.outputDebt += int64(r.Output)
	}
	f.metrics.result.PromptTokens += int64(r.Prompt)
	f.metrics.result.OutputTokens += int64(r.Output)
	f.markReady(w)
}

func (f *fleet) pick(r Request) *replica {
	workers := f.workers
	if f.config.PrefillReplicas > 0 {
		workers = workers[:f.config.PrefillReplicas]
	}
	if f.policy == RoundRobin {
		w := &workers[f.rotation]
		f.rotation = (f.rotation + 1) % len(workers)
		return w
	}
	best, bestReuse, bestCost := 0, -1, math.Inf(1)
	for i := range workers {
		w := &workers[i]
		cost := float64(w.prefillDebt)*1_000_000/float64(f.config.PrefillPerSecond) +
			float64(w.outputDebt)*float64(f.config.DecodeStepUS)/float64(f.config.BatchSize)
		reuse := 0
		if f.policy != LeastWork {
			reuse = f.reuse(r, w.cache.match(r.Blocks))
			f.metrics.result.RouteCacheLookups++
		}
		if f.policy == Balanced {
			cost += float64(r.Prompt-reuse) * 1_000_000 / float64(f.config.PrefillPerSecond)
		}
		if reuse < bestReuse && f.policy == CacheFirst {
			continue
		}
		if (reuse > bestReuse && f.policy == CacheFirst) || cost < bestCost {
			best, bestReuse, bestCost = i, reuse, cost
		}
	}
	return &workers[best]
}

func (f *fleet) reuse(r Request, blocks int) int {
	return min(r.Prompt-1, blocks*f.config.BlockTokens)
}

func (f *fleet) startStep(w *replica, now int64) error {
	w.ready = false
	for len(w.active) < f.config.BatchSize && len(w.queue) > 0 {
		q := w.queue[0]
		w.queue[0] = queuedRequest{}
		w.queue = w.queue[1:]
		wait := now - q.enteredAt
		q.queuedUS += wait
		if w.stage == decodeOnly {
			w.active = append(w.active, session{request: q, output: q.Output})
			f.metrics.split.decodeQueue = append(f.metrics.split.decodeQueue, wait)
			f.metrics.queue = append(f.metrics.queue, q.queuedUS)
			continue
		}
		matched := w.cache.match(q.Blocks)
		w.cache.touch(q.Blocks[:matched])
		reused := f.reuse(q.Request, matched)
		w.prefillDebt -= int64(reused)
		w.active = append(w.active, session{request: q, prefill: q.Prompt - reused, output: q.Output})
		f.metrics.result.ReusedTokens += int64(reused)
		if w.stage == prefillOnly {
			f.metrics.split.prefillQueue = append(f.metrics.split.prefillQueue, wait)
		} else {
			f.metrics.queue = append(f.metrics.queue, q.queuedUS)
		}
	}
	if len(w.active) == 0 {
		return nil
	}
	prefill, decoding := 0, false
	for _, s := range w.active {
		prefill = min(f.config.PrefillBudget, prefill+s.prefill)
		decoding = decoding || s.prefill == 0
	}
	// Round up prefill time to a whole microsecond.
	duration := f.config.StepOverheadUS +
		(int64(prefill)*1_000_000+f.config.PrefillPerSecond-1)/f.config.PrefillPerSecond
	if decoding {
		duration += f.config.DecodeStepUS
	}
	if now > math.MaxInt64-duration {
		return fmt.Errorf("simulation clock overflow")
	}
	w.finish = now + duration
	w.busy = true
	f.metrics.replicaBusyUS += float64(duration)
	if w.stage == prefillOnly {
		f.metrics.split.prefillBusyUS += float64(duration)
	}
	f.metrics.result.Iterations++
	heap.Push(&f.events, w)
	return nil
}

func (f *fleet) finishStep(w *replica, now int64) error {
	w.busy = false
	budget := f.config.PrefillBudget
	kept := w.active[:0]
	for _, s := range w.active {
		if s.prefill > 0 {
			used := min(budget, s.prefill)
			s.prefill -= used
			budget -= used
			w.prefillDebt -= int64(used)
			if s.prefill == 0 {
				w.cache.store(s.request.Blocks)
				if w.stage == prefillOnly {
					if err := f.transfer(s.request, now); err != nil {
						return err
					}
					continue
				}
			}
		} else {
			if s.output == s.request.Output {
				s.ttft = now - s.request.At
				f.metrics.ttft = append(f.metrics.ttft, s.ttft)
			}
			s.output--
			w.outputDebt--
		}
		if s.output > 0 {
			kept = append(kept, s)
			continue
		}
		e2e := now - s.request.At
		f.metrics.e2e = append(f.metrics.e2e, e2e)
		if s.ttft <= f.config.TTFTTargetUS && e2e <= f.config.E2ETargetUS {
			f.metrics.result.SLOMet++
		}
	}
	clear(w.active[len(kept):])
	w.active = kept
	return nil
}

# Prefill Lab

Prefill Lab replays LLM inference traffic against a simulated GPU replica pool. It measures when routing to a warm prefix cache improves time to first token, and when the queue at that replica costs more than the cache saves.

An inference gateway can use both replica load and prefix-cache state when picking an endpoint. Prefill Lab lets you vary traffic, cache size, and fleet capacity on the same seeded or recorded trace. Each replay starts with empty caches and runs through the last completion. [Kubernetes Gateway API Inference Extension](https://github.com/kubernetes-sigs/gateway-api-inference-extension) · [NVIDIA Dynamo router design](https://docs.nvidia.com/dynamo/latest/knowledge-base/modular-components/router/router-design)

## What a request goes through

Imagine a support chatbot that puts the same 1,024-token handbook before each customer's question. The model first reads the prompt and builds an internal record called the **KV cache**. This step is **prefill**. The model then uses that record to generate the answer one token at a time. This step is **decode**.

If a replica still has the handbook's KV state, it can reuse it even when the question changes. Suppose that saves 40 ms of reading, but the warm replica has 150 ms more work queued than a cold replica. Routing to the cold replica can get the first token out sooner. If the warm replica is only 10 ms busier, the same cache hit can pay off.

Each simulated request has an arrival time, a list of reusable prefix blocks, an input length, and an output length. The simulator advances a virtual clock through queueing, compute, and evictions. It gives every routing policy the same inputs so differences come from how the policy handles the workload. A p95 time to first token of 630 ms means at least 95% of requests started answering within about 630 ms.

## Run

Requires Go 1.25 or later. The CLI uses the Go standard library.

```sh
go run ./cmd/prefill-lab
go run ./cmd/prefill-lab -requests 100000 -rate 160 -profile burst -seed 42
go run ./cmd/prefill-lab -trace examples/traffic.jsonl -format json
go run ./cmd/prefill-lab -h
```

The table reports prompt token reuse, queue latency, time to first token (TTFT), end-to-end latency, and SLO goodput. A request meets the SLO if it finishes within both thresholds. The defaults are 250 ms for TTFT and 3 seconds for end-to-end latency. Goodput divides the number that meet both thresholds by the simulated time from first arrival to last completion. JSON includes the configuration, p50/p95/p99 latencies, eviction counts, and replica utilization.

| Policy | Endpoint selection |
| --- | --- |
| `round-robin` | Rotate through replicas. |
| `least-work` | Minimize estimated outstanding prefill and decode work. |
| `cache-first` | Maximize contiguous prefix reuse, then minimize outstanding work. |
| `balanced` | Minimize outstanding work plus the estimated prefill time for this request's uncached tokens. |

## One million requests

```sh
go run ./cmd/prefill-lab -requests 1000000 -rate 160 -profile burst -seed 42 -parallel 4
```

Each policy replayed the same synthetic burst trace across eight replicas with 4,096 reusable blocks per replica. The four replays processed 77,775,073 simulated replica iterations in 46.43 seconds of wall time on an AMD Ryzen 5 5625U using Go 1.27.0 on Windows.

| Policy | Prompt reuse | p95 TTFT | p99 TTFT | p95 end to end | SLO met | SLO goodput |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Round robin | 68.1% | 864 ms | 1,292 ms | 1,641 ms | 71.6% | 114.5 req/s |
| Least work | 68.3% | 740 ms | 958 ms | 1,494 ms | 73.0% | 116.7 req/s |
| Cache first | 81.2% | 3,287 ms | 6,337 ms | 3,767 ms | 79.7% | 127.5 req/s |
| Balanced | 78.3% | 614 ms | 807 ms | 1,218 ms | 77.1% | 123.4 req/s |

Balanced cut p95 TTFT by 29% versus round robin. Cache first delivered the most SLO-compliant requests per second, with a p99 TTFT of 6.34 seconds. This trace exposes the tradeoff between serving more requests inside a fixed SLO and protecting the latency tail during hotspots.

## Split prefill and decode

A colocated replica reads the prompt and generates the answer on the same worker. A disaggregated fleet assigns those phases to separate pools. Each pool can be sized independently. Every request also needs to move its prompt KV state over the network before decoding can start. [NVIDIA Dynamo disaggregated serving](https://docs.nvidia.com/dynamo/v1.7.1/kubernetes/disaggregated-serving/overview)

```sh
go run ./cmd/prefill-lab -requests 50000 -rate 160 -seed 42 -policies balanced -splits 0,4,6
go run ./cmd/prefill-lab -requests 50000 -rate 160 -seed 42 -policies balanced -splits 0,4,6 -fabric-mib-per-sec 65000
```

`-splits 0,4,6` compares colocated serving, four prefill plus four decode replicas, and six prefill plus two decode replicas. All three get the same total of eight replicas and the same arrivals. `-kv-bytes-per-token`, `-fabric-mib-per-sec`, and `-fabric-latency-us` control the transfer model. JSON reports p50/p95/p99 for each stage, total bytes transferred, and utilization per pool and link.

| Fleet | Fabric bandwidth | p95 TTFT | p95 prefill queue | p95 link queue |
| --- | ---: | ---: | ---: | ---: |
| Colocated | — | 0.63 s | — | — |
| 4 prefill / 4 decode | 25,000 MiB/s | 234.29 s | 50.46 s | 183.36 s |
| 4 prefill / 4 decode | 65,000 MiB/s | 51.13 s | 50.46 s | 0.02 s |
| 6 prefill / 2 decode | 65,000 MiB/s | 1.53 s | 0.48 s | 0.67 s |

In this simulated burst workload, raising bandwidth cleared most of the transfer backlog while keeping the prefill bottleneck. Moving two replicas to prefill cut that queue, and the colocated fleet still had the best p95. Stage percentiles are computed independently. The p95 requests for different stages can be different requests.

## Trace input

Supply arrival-ordered JSON Lines using microseconds relative to the start of the trace. Records with the same timestamp retain their input order.

```json
{"arrival_us":22000,"tenant":"docs","prefix_blocks":[11,12,13],"prompt_tokens":224,"output_tokens":30}
```

`prefix_blocks` contains ordered IDs for the reusable leading token blocks. The default block size is 16 tokens. Give identical blocks the same ID within a tenant. Prefill Lab interns each block with its preceding prefix and tenant, so matching stops at the first divergent block. Omit the array for a request with no reusable prefix. Each row supplies the complete prompt length and a recorded or planned output length.

The synthetic workload uses Zipf-distributed prefix popularity across eight tenants. The `burst` profile periodically concentrates requests on one prefix while raising the arrival rate. The `steady` profile keeps the arrival rate and popularity distribution constant.

## System design

```mermaid
flowchart LR
    A[Trace or seeded generator] --> B[Immutable arrival stream]
    B --> C[One replay per routing policy]
    C --> D[Endpoint picker]
    D --> E[Per-replica FIFO and active batch]
    E --> F[Prefill iterations]
    F --> G[Per-replica LRU prefix cache]
    G --> D
    F -->|Colocated| H[Decode iterations]
    F -->|Split| I[Shared KV link]
    I --> J[Decode pool queue]
    J --> H
    H --> K[TTFT, completion, and SLO metrics]
```

- The simulation clock jumps to the next request arrival or replica iteration completion. It processes completions before arrivals at the same timestamp, then fills open batch slots from each replica's queue.
- An iteration processes up to the configured prefill token budget, shared FIFO among active prefills. Each active decoder emits one token in that iteration. A prefill that completes in this iteration starts emitting on the next one.
- Iteration time is fixed overhead plus prefill token time, with a decode-step cost when a batch emits output. A replica publishes reusable prefix blocks when prefill finishes. The router reads cache state without touching LRU order. Admission refreshes matching blocks and charges at least one prefill token.
- The work estimate converts queued and active prefill tokens to time, then adds outstanding output tokens times the decode-step cost divided by batch capacity. Queued prefills carry their full prompt cost until admission. Policies use replica order for exact score ties.
- In split mode the router selects a prefill replica. Its slot is released when prefill finishes. The full prompt KV payload then enters a shared FIFO link, including any blocks reused at prefill. The link serializes payloads at the configured bandwidth. Propagation latency can overlap transmission of the next payload. After delivery, the decode pool sends the request to the replica with the fewest remaining output tokens.
- Independent configurations and policies run in parallel over one immutable trace. Cache-aware selection checks each eligible replica and stops each prefix lookup at the first miss. The completion heap holds at most one compute event per replica. Exact percentiles use three request-sized latency arrays per replay and four more for split stages.

## Model scope

The simulator represents a homogeneous fleet with an idealized view of cache and queue state. It uses a linear prefill cost, a fixed batched decode cost, and separate capacity limits for active sessions and reusable cache blocks. Split serving assumes one shared link, full-prompt KV transfers, and no backpressure from the decode pool to prefill. The model omits tokenizer time, telemetry lag, active KV memory pressure, and hardware-specific throughput variation. Use calibrated timings and recorded traces to approximate a target deployment.

## Verify

```sh
go test ./...
go vet ./...
go test -race ./...
go test ./internal/workload -run '^$' -bench BenchmarkReplayBalanced -benchmem
```

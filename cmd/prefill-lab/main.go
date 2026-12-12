package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"prefill-lab/internal/sim"
	"prefill-lab/internal/workload"
)

type report struct {
	SchemaVersion int                 `json:"schema_version"`
	Source        string              `json:"source"`
	Synthetic     *workload.Synthetic `json:"synthetic,omitempty"`
	Config        sim.Config          `json:"config"`
	Splits        []int               `json:"prefill_replica_counts"`
	Parallel      int                 `json:"parallel_policies"`
	ReplaySeconds float64             `json:"replay_wall_seconds"`
	Results       []sim.Result        `json:"results"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "prefill-lab:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	config := sim.DefaultConfig()
	synthetic := workload.Synthetic{Requests: 20_000, Rate: 160, Profile: "burst", Seed: 42}
	flags := flag.NewFlagSet("prefill-lab", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.Usage = func() {
		fmt.Fprintln(stderr, "Replay an LLM inference trace across routing policies.")
		fmt.Fprintln(stderr, "Usage: prefill-lab [flags]")
		flags.PrintDefaults()
	}
	trace := flags.String("trace", "", "arrival-ordered JSON Lines file")
	flags.IntVar(&synthetic.Requests, "requests", synthetic.Requests, "synthetic request count")
	flags.Float64Var(&synthetic.Rate, "rate", synthetic.Rate, "mean synthetic arrival rate (requests/s)")
	flags.StringVar(&synthetic.Profile, "profile", synthetic.Profile, "synthetic arrival profile (steady or burst)")
	flags.Int64Var(&synthetic.Seed, "seed", synthetic.Seed, "synthetic trace seed")
	flags.IntVar(&config.Replicas, "replicas", config.Replicas, "number of inference replicas")
	splitList := flags.String("splits", "0", "comma-separated prefill replica counts (0 uses colocated replicas)")
	flags.IntVar(&config.BatchSize, "batch", config.BatchSize, "maximum active requests per replica")
	flags.IntVar(&config.CacheBlocks, "cache-blocks", config.CacheBlocks, "reusable prefix blocks per replica (0 disables reuse)")
	flags.IntVar(&config.BlockTokens, "block-tokens", config.BlockTokens, "tokens per prefix block")
	flags.IntVar(&config.PrefillBudget, "prefill-budget", config.PrefillBudget, "maximum prefill tokens per replica iteration")
	flags.Int64Var(&config.PrefillPerSecond, "prefill-rate", config.PrefillPerSecond, "prefill tokens per second per replica")
	flags.Int64Var(&config.StepOverheadUS, "step-overhead-us", config.StepOverheadUS, "fixed overhead per iteration in microseconds")
	flags.Int64Var(&config.DecodeStepUS, "decode-step-us", config.DecodeStepUS, "time to decode one token per active decoding request in a batch")
	flags.Int64Var(&config.TTFTTargetUS, "ttft-slo-us", config.TTFTTargetUS, "time-to-first-token target in microseconds")
	flags.Int64Var(&config.E2ETargetUS, "e2e-slo-us", config.E2ETargetUS, "end-to-end target in microseconds")
	flags.Int64Var(&config.KVBytesPerToken, "kv-bytes-per-token", config.KVBytesPerToken, "KV bytes transferred per prompt token in a split fleet")
	flags.Int64Var(&config.FabricMiBPerSec, "fabric-mib-per-sec", config.FabricMiBPerSec, "shared KV transfer bandwidth in MiB/s")
	flags.Int64Var(&config.FabricLatencyUS, "fabric-latency-us", config.FabricLatencyUS, "fixed KV transfer latency in microseconds")
	names := flags.String("policies", "round-robin,least-work,cache-first,balanced", "comma-separated routing policies")
	parallel := flags.Int("parallel", min(4, runtime.GOMAXPROCS(0)), "maximum concurrent replays")
	format := flags.String("format", "table", "output format (table or json)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected positional argument %q", flags.Arg(0))
	}
	if err := config.Validate(); err != nil {
		return err
	}
	if *parallel < 1 {
		return fmt.Errorf("parallel must be at least 1")
	}
	if *format != "json" && *format != "table" {
		return fmt.Errorf("format must be table or json")
	}
	policies, err := parsePolicies(*names)
	if err != nil {
		return err
	}
	splits, err := parseSplits(*splitList, config)
	if err != nil {
		return err
	}
	output := report{
		SchemaVersion: 1, Config: config, Splits: splits,
		Parallel: min(*parallel, len(policies)*len(splits)),
	}
	var requests []sim.Request
	if *trace == "" {
		output.Source, output.Synthetic = "synthetic", &synthetic
		requests, err = workload.Generate(ctx, synthetic, config.BlockTokens)
	} else {
		var conflictingFlag string
		flags.Visit(func(f *flag.Flag) {
			switch f.Name {
			case "requests", "rate", "seed", "profile":
				conflictingFlag = f.Name
			}
		})
		if conflictingFlag != "" {
			return fmt.Errorf("-trace cannot be combined with -%s", conflictingFlag)
		}
		output.Source = "trace"
		requests, err = readFile(ctx, *trace, config.BlockTokens)
	}
	if err != nil {
		return err
	}
	started := time.Now()
	output.Results, err = compare(ctx, config, requests, policies, splits, output.Parallel)
	if err != nil {
		return err
	}
	output.ReplaySeconds = time.Since(started).Seconds()
	if *format == "json" {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(output)
	}
	return printTable(stdout, output)
}

func parseSplits(input string, config sim.Config) ([]int, error) {
	var splits []int
	for _, value := range strings.Split(input, ",") {
		count, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil {
			return nil, fmt.Errorf("invalid split %q: expected a prefill replica count", value)
		}
		if slices.Contains(splits, count) {
			return nil, fmt.Errorf("split %d was specified twice", count)
		}
		config.PrefillReplicas = count
		if err := config.Validate(); err != nil {
			return nil, fmt.Errorf("split %d: %w", count, err)
		}
		splits = append(splits, count)
	}
	return splits, nil
}

func parsePolicies(input string) ([]sim.Policy, error) {
	var policies []sim.Policy
	for _, name := range strings.Split(input, ",") {
		policy := sim.Policy(strings.TrimSpace(name))
		if !policy.Valid() {
			return nil, fmt.Errorf("unknown policy %q", policy)
		}
		if slices.Contains(policies, policy) {
			return nil, fmt.Errorf("policy %q was specified twice", policy)
		}
		policies = append(policies, policy)
	}
	return policies, nil
}

func readFile(ctx context.Context, path string, blockTokens int) ([]sim.Request, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return workload.Read(ctx, file, blockTokens)
}

func compare(ctx context.Context, config sim.Config, requests []sim.Request, policies []sim.Policy, splits []int, parallel int) ([]sim.Result, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	count := len(policies) * len(splits)
	jobs := make(chan int, count)
	for i := range count {
		jobs <- i
	}
	close(jobs)
	results := make([]sim.Result, count)
	var group sync.WaitGroup
	for range parallel {
		group.Go(func() {
			for i := range jobs {
				policy := policies[i%len(policies)]
				scenario := config
				scenario.PrefillReplicas = splits[i/len(policies)]
				result, err := sim.Replay(ctx, scenario, requests, policy)
				if err != nil {
					cancel(fmt.Errorf("%s with %d dedicated prefill replicas: %w", policy, scenario.PrefillReplicas, err))
					return
				}
				results[i] = result
			}
		})
	}
	group.Wait()
	return results, context.Cause(ctx)
}

func printTable(out io.Writer, r report) error {
	if _, err := fmt.Fprintf(out, "%d requests across %d replicas (%s), replayed in %.2fs\n\n",
		r.Results[0].Requests, r.Config.Replicas, r.Source, r.ReplaySeconds); err != nil {
		return err
	}
	w := tabwriter.NewWriter(out, 0, 4, 3, ' ', 0)
	fmt.Fprintln(w, "FLEET\tPOLICY\tREUSE %\tP95 QUEUE\tP95 TTFT\tP99 TTFT\tP95 E2E\tSLO %\tGOODPUT/s")
	hasSplit := false
	for _, result := range r.Results {
		hasSplit = hasSplit || result.Split != nil
		fmt.Fprintf(w, "%s\t%s\t%.1f\t%.1fms\t%.1fms\t%.1fms\t%.1fms\t%.1f\t%.1f\n",
			fleetLabel(result.Split), result.Policy, result.CacheHitPercent, float64(result.Queue.P95)/1000,
			float64(result.TTFT.P95)/1000, float64(result.TTFT.P99)/1000,
			float64(result.EndToEnd.P95)/1000, result.SLOPercent, result.Goodput)
	}
	if err := w.Flush(); err != nil || !hasSplit {
		return err
	}
	fmt.Fprintln(w, "\nSplit fleet stages")
	fmt.Fprintln(w, "FLEET\tPOLICY\tP95 PREFILL QUEUE\tP95 LINK QUEUE\tP95 TRANSFER\tP95 DECODE QUEUE\tPREFILL BUSY\tLINK BUSY\tDECODE BUSY")
	for _, result := range r.Results {
		if s := result.Split; s != nil {
			fmt.Fprintf(w, "%s\t%s\t%.1fms\t%.1fms\t%.1fms\t%.1fms\t%.1f%%\t%.1f%%\t%.1f%%\n",
				fleetLabel(s), result.Policy, float64(s.PrefillQueue.P95)/1000, float64(s.FabricQueue.P95)/1000,
				float64(s.Transfer.P95)/1000, float64(s.DecodeQueue.P95)/1000,
				s.PrefillBusyPct, s.FabricBusyPct, s.DecodeBusyPct)
		}
	}
	return w.Flush()
}

func fleetLabel(split *sim.SplitResult) string {
	if split == nil {
		return "colocated"
	}
	return fmt.Sprintf("%dP+%dD", split.PrefillReplicas, split.DecodeReplicas)
}

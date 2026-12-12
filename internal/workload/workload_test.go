package workload

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"prefill-lab/internal/sim"
)

func TestReadCompilesTenantScopedPrefixChains(t *testing.T) {
	const input = `{"arrival_us":0,"tenant":"a","prefix_blocks":[1,2],"prompt_tokens":32,"output_tokens":3}
{"arrival_us":5,"tenant":"a","prefix_blocks":[1,3],"prompt_tokens":32,"output_tokens":3}
{"arrival_us":8,"tenant":"a","prefix_blocks":[0,2],"prompt_tokens":32,"output_tokens":3}
{"arrival_us":9,"tenant":"b","prefix_blocks":[1,2],"prompt_tokens":32,"output_tokens":3}`
	requests, err := Read(context.Background(), strings.NewReader(input), 16)
	if err != nil {
		t.Fatal(err)
	}
	first := requests[0].Blocks
	if requests[1].Blocks[0] != first[0] || requests[1].Blocks[1] == first[1] ||
		requests[2].Blocks[1] == first[1] || requests[3].Blocks[0] == first[0] {
		t.Fatalf("incorrect prefix identities: %+v", requests)
	}
}

func TestReadRejectsInvalidRecords(t *testing.T) {
	for _, input := range []string{
		"",
		`{"tenant":"a","prompt_tokens":16,"output_tokens":1}`,
		`{"arrival_us":1,"tenant":"a","prompt_tokens":16,"output_tokens":1} {}`,
		`{"arrival_us":1,"tenant":"a","prompt_tokens":16,"output_tokens":1,"prefix_blocks":[1,2]}`,
		`{"arrival_us":1,"tenant":"a","prompt_tokens":16,"output_tokens":1,"extra":5}`,
		`{"arrival_us":1,"tenant":"a","prompt_tokens":16,"output_tokens":1}
{"arrival_us":0,"tenant":"a","prompt_tokens":16,"output_tokens":1}`,
	} {
		if _, err := Read(context.Background(), strings.NewReader(input), 16); err == nil {
			t.Errorf("expected an error for %q", input)
		}
	}
}

func TestGenerateIsRepeatable(t *testing.T) {
	options := Synthetic{Requests: 4096, Rate: 160, Profile: "burst", Seed: 19}
	first, err := Generate(context.Background(), options, 16)
	if err != nil {
		t.Fatal(err)
	}
	second, err := Generate(context.Background(), options, 16)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatal("the same seed should generate an identical trace")
	}
}

func BenchmarkReplayBalanced(b *testing.B) {
	config := sim.DefaultConfig()
	requests, err := Generate(b.Context(), Synthetic{Requests: 10_000, Rate: 160, Profile: "burst", Seed: 42}, config.BlockTokens)
	if err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		result, err := sim.Replay(b.Context(), config, requests, sim.Balanced)
		if err != nil {
			b.Fatal(err)
		}
		if result.Requests != len(requests) {
			b.Fatalf("completed %d of %d requests", result.Requests, len(requests))
		}
	}
}

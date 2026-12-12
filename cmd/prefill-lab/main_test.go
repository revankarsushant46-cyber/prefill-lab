package main

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"testing"
)

func TestPolicyResultsStayOrderedAndDeterministic(t *testing.T) {
	runReport := func(parallel string) report {
		t.Helper()
		var stdout, stderr bytes.Buffer
		args := []string{
			"-format", "json", "-requests", "128", "-replicas", "3",
			"-policies", "balanced,round-robin", "-splits", "0,1", "-parallel", parallel,
		}
		if err := run(context.Background(), args, &stdout, &stderr); err != nil {
			t.Fatalf("run: %v\n%s", err, &stderr)
		}
		var result report
		if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	serial, parallel := runReport("1"), runReport("2")
	if len(parallel.Results) != 4 || parallel.Results[0].Policy != "balanced" ||
		parallel.Results[1].Policy != "round-robin" || parallel.Results[0].Split != nil ||
		parallel.Results[2].Split == nil || parallel.Results[2].Split.DecodeReplicas != 2 ||
		!reflect.DeepEqual(serial.Results, parallel.Results) {
		t.Fatalf("expected identical results in the requested policy order: %+v", parallel.Results)
	}
}

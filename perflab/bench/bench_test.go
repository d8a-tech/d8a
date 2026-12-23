package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func validResult() *result {
	sha := strings.Repeat("a", 40)
	storage := storageResult{Model: &storageModel{HitBytes: 1000}}
	return &result{
		Schema: resultSchema, Created: time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC), Rounds: 3,
		Head: revision{SHA: sha}, Base: revision{SHA: sha}, Storage: storage, BaseStorage: storage,
		Metrics: []comparison{{Scenario: "worker-ga4", Metric: "cpu_per_hit", Unit: "µs", Verdict: verdictSame}},
	}
}

func TestReadResult(t *testing.T) {
	testCases := []struct {
		name   string
		change func(*result)
		wantOK bool
	}{
		{name: "valid", change: func(*result) {}, wantOK: true},
		{name: "other schema", change: func(r *result) { r.Schema = 99 }},
		{name: "sha with markup", change: func(r *result) { r.Head.SHA = "<script>" }},
		{name: "metric with markup", change: func(r *result) { r.Metrics[0].Metric = "x|[link](y)" }},
		{name: "scenario with newline", change: func(r *result) { r.Metrics[0].Scenario = "a\nb" }},
		{name: "unknown unit", change: func(r *result) { r.Metrics[0].Unit = "|x|" }},
		{name: "unknown verdict", change: func(r *result) { r.Metrics[0].Verdict = "great" }},
		{name: "no metrics", change: func(r *result) { r.Metrics = nil }},
		{name: "no storage model", change: func(r *result) { r.Storage.Model = nil }},
		{name: "long title", change: func(r *result) { r.Head.Title = strings.Repeat("x", 1000) }},
		{name: "CPU with markup", change: func(r *result) { r.Env.CPU = "x\n@someone" }},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// given
			res := validResult()
			tc.change(res)
			data, err := json.Marshal(res)
			require.NoError(t, err)

			// when
			_, err = readResult(strings.NewReader(string(data)))

			// then
			assert.Equal(t, tc.wantOK, err == nil, "error: %v", err)
		})
	}
}

func TestCompare(t *testing.T) {
	testCases := []struct {
		name       string
		base, head []float64
		want       string
	}{
		{name: "identical", base: []float64{10, 10, 10}, head: []float64{10, 10, 10}, want: verdictSame},
		{name: "clearly slower", base: []float64{10, 11, 10}, head: []float64{12, 13.2, 12.1}, want: verdictWorse},
		{name: "clearly faster", base: []float64{10, 11, 10}, head: []float64{8, 8.8, 8.1}, want: verdictBetter},
		{name: "consistent but below the threshold", base: []float64{10, 10, 10}, head: []float64{10.2, 10.2, 10.2},
			want: verdictSame},
		{name: "large but noisy", base: []float64{10, 10, 10}, head: []float64{8, 16, 10}, want: verdictSame},
		{name: "slow machine phase hits both", base: []float64{10, 20, 10}, head: []float64{10, 20, 10},
			want: verdictSame},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// when
			got := compare(metricInfo{threshold: 0.05}, tc.base, tc.head)

			// then
			assert.Equal(t, tc.want, got.Verdict, "%+v", got)
		})
	}
}

func TestRegressionRecoversCoefficients(t *testing.T) {
	// given
	var r regression
	for _, x := range [][2]float64{{1, 10}, {2, 5}, {7, 1}, {3, 30}} {
		r.add(4*x[0]+0.5*x[1], x[0], x[1])
	}

	// when
	got := r.solve(2)

	// then
	assert.InDeltaSlice(t, []float64{4, 0.5}, got, 1e-6)
}

func TestWorkloadIsReproducible(t *testing.T) {
	for _, proto := range []string{protocolGA4, protocolMatomo} {
		t.Run(proto, func(t *testing.T) {
			// given
			requests := mixedTraffic(proto, 50, time.Minute, workloadSeed)
			again := mixedTraffic(proto, 50, time.Minute, workloadSeed)
			first, second := t.TempDir(), t.TempDir()

			// when
			chunks, err := writeQueue(first, proto, requests, workloadSeed)
			require.NoError(t, err)
			chunksAgain, err := writeQueue(second, proto, again, workloadSeed)
			require.NoError(t, err)

			// then
			assert.Equal(t, chunks, chunksAgain)
			assert.Greater(t, len(chunks), 5)
			require.Equal(t, len(requests), len(again))
			for i := range requests {
				require.Equal(t, requests[i].rawHTTP(), again[i].rawHTTP())
			}
		})
	}
}

func TestBuildSiteSkipsUnusableResults(t *testing.T) {
	// given
	source, out := t.TempDir(), t.TempDir()
	published := validResult()
	published.Origin = &origin{Kind: "master", Run: 7}
	require.NoError(t, writeJSON(filepath.Join(source, "good.json"), published))
	require.NoError(t, writeJSON(filepath.Join(source, "no-origin.json"), validResult()))
	require.NoError(t, os.WriteFile(filepath.Join(source, "broken.json"), []byte("{"), 0o600))

	// when
	err := buildSite(source, out)

	// then
	require.NoError(t, err)
	data, err := os.ReadFile(filepath.Join(out, "results.json"))
	require.NoError(t, err)
	var got []*result
	require.NoError(t, json.Unmarshal(data, &got))
	require.Len(t, got, 1)
	assert.Equal(t, int64(7), got[0].Origin.Run)
	assert.FileExists(t, filepath.Join(out, "index.html"))
}

func TestStorageMetrics_DiskDoesNotDependOnThePeak(t *testing.T) {
	// given: the same storage cost per hit, but the queue ran further ahead in one sample
	metrics := func(peakHits int64) measurements {
		return storageMetrics(
			&workerSample{Hits: 1000, PeakOpenHits: peakHits}, &boltState{HighWaterBytes: 3000 * peakHits},
		)
	}

	// when
	low, high := metrics(100), metrics(120)

	// then
	assert.InDelta(t, 3000, low["disk_per_stored_hit"], 0.001)
	assert.InDelta(t, low["disk_per_stored_hit"], high["disk_per_stored_hit"], 0.001)
}

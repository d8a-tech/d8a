package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"time"
)

const resultSchema = 1

type revision struct {
	SHA   string `json:"sha"`
	Title string `json:"title"`
}

type environment struct {
	CPU          string  `json:"cpu"`
	Cores        int     `json:"cores"`
	Go           string  `json:"go"`
	FsyncSeconds float64 `json:"fsync_seconds"`
}

const (
	verdictSame   = "same"
	verdictBetter = "better"
	verdictWorse  = "worse"
)

// comparison is one metric of both revisions. Change is relative; Low and High bound it with 95%
// confidence.
type comparison struct {
	Scenario string  `json:"scenario"`
	Metric   string  `json:"metric"`
	Unit     string  `json:"unit"`
	Base     float64 `json:"base"`
	Head     float64 `json:"head"`
	Change   float64 `json:"change"`
	Low      float64 `json:"low"`
	High     float64 `json:"high"`
	Verdict  string  `json:"verdict"`
}

type storageResult struct {
	Model  *storageModel  `json:"model"`
	Points []storagePoint `json:"points"`
}

// origin tells where a result comes from. It is set when publishing, from trusted data only.
type origin struct {
	Kind string `json:"kind"` // master or pr
	PR   int    `json:"pr,omitempty"`
	Run  int64  `json:"run"`
}

type result struct {
	Schema  int          `json:"schema"`
	Created time.Time    `json:"created"`
	Head    revision     `json:"head"`
	Base    revision     `json:"base"`
	Env     environment  `json:"env"`
	Rounds  int          `json:"rounds"`
	Metrics []comparison `json:"metrics"`
	// LostHits is the total over all rounds, for base and head. It should be zero.
	LostHits [2]int64      `json:"lost_hits"`
	Storage  storageResult `json:"storage"`
	// BaseStorage is the base revision's storage model.
	BaseStorage storageResult `json:"base_storage"`
	Origin      *origin       `json:"origin,omitempty"`
}

var (
	shaPattern  = regexp.MustCompile(`^[0-9a-f]{40}$`)
	namePattern = regexp.MustCompile(`^[a-z0-9_-]{1,40}$`)
	// envPattern leaves out what could break or abuse Markdown in a comment.
	envPattern = regexp.MustCompile(`^[\w .()/+:-]{0,100}$`)
)

const (
	maxResultBytes = 1 << 20
	maxTextLength  = 200
)

// readResult decodes and checks a result. Results of pull requests are untrusted input.
func readResult(r io.Reader) (*result, error) {
	decoder := json.NewDecoder(io.LimitReader(r, maxResultBytes))
	decoder.DisallowUnknownFields()
	res := &result{}
	if err := decoder.Decode(res); err != nil {
		return nil, err
	}
	if err := res.validate(); err != nil {
		return nil, err
	}
	return res, nil
}

func (r *result) validate() error {
	if r.Schema != resultSchema {
		return fmt.Errorf("unsupported schema %d", r.Schema)
	}
	if !shaPattern.MatchString(r.Head.SHA) || !shaPattern.MatchString(r.Base.SHA) {
		return errors.New("a revision is not a commit hash")
	}
	if len(r.Head.Title) > maxTextLength || len(r.Base.Title) > maxTextLength {
		return errors.New("a title is too long")
	}
	if !envPattern.MatchString(r.Env.CPU) || !envPattern.MatchString(r.Env.Go) {
		return errors.New("the environment has unexpected characters")
	}
	if len(r.Metrics) == 0 || len(r.Metrics) > 200 || r.Rounds < 1 {
		return errors.New("unexpected number of metrics or rounds")
	}
	for i := range r.Metrics {
		m := &r.Metrics[i]
		if !namePattern.MatchString(m.Scenario) || !namePattern.MatchString(m.Metric) {
			return fmt.Errorf("invalid metric name %q", m.Scenario+"/"+m.Metric)
		}
		if m.Unit != "" && m.Unit != "B" && m.Unit != "µs" {
			return fmt.Errorf("invalid unit %q", m.Unit)
		}
		switch m.Verdict {
		case verdictSame, verdictBetter, verdictWorse:
		default:
			return fmt.Errorf("invalid verdict %q", m.Verdict)
		}
	}
	for _, s := range []storageResult{r.Storage, r.BaseStorage} {
		if s.Model == nil || len(s.Points) > 20 {
			return errors.New("the storage model is missing or has too many points")
		}
		for i := range s.Points {
			if !namePattern.MatchString(s.Points[i].Profile) {
				return errors.New("invalid profile name")
			}
		}
	}
	return nil
}

// metricInfo describes a metric; for all of them lower is better.
type metricInfo struct {
	unit string
	// threshold is the smallest relative change worth reporting.
	threshold float64
}

var metricInfos = map[string]metricInfo{
	"cpu_per_hit":         {unit: "µs", threshold: 0.05},
	"allocs_per_hit":      {unit: "", threshold: 0.01},
	"bytes_per_hit":       {unit: "B", threshold: 0.02},
	"peak_memory":         {unit: "B", threshold: 0.10},
	"live_heap":           {unit: "B", threshold: 0.05},
	"disk_per_stored_hit": {unit: "B", threshold: 0.03},
	"latency_p50":         {unit: "µs", threshold: 0.10},
	"latency_p99":         {unit: "µs", threshold: 0.20},
}

// tValues are two-sided 95% quantiles of Student's t distribution by degrees of freedom, from 1.
var tValues = []float64{12.71, 4.30, 3.18, 2.78, 2.57, 2.45, 2.36, 2.31, 2.26, 2.23, 2.20, 2.18, 2.16, 2.14, 2.13}

// compare judges paired samples: base[i] and head[i] ran right after each other.
func compare(info metricInfo, base, head []float64) comparison {
	c := comparison{Unit: info.unit, Base: median(base), Head: median(head), Verdict: verdictSame}
	n := float64(len(base))
	logs := make([]float64, len(base))
	var mean, variance float64
	for i := range base {
		logs[i] = math.Log(head[i] / base[i])
		mean += logs[i] / n
	}
	for _, l := range logs {
		variance += (l - mean) * (l - mean) / max(1, n-1)
	}
	margin := math.Inf(1)
	if len(base) > 1 {
		margin = tValues[min(len(base)-2, len(tValues)-1)] * math.Sqrt(variance/n)
	}
	c.Change = math.Exp(mean) - 1
	c.Low, c.High = math.Exp(mean-margin)-1, min(math.Exp(mean+margin)-1, 1e6)
	switch {
	case c.Low > 0 && c.Change > info.threshold:
		c.Verdict = verdictWorse
	case c.High < 0 && c.Change < -info.threshold:
		c.Verdict = verdictBetter
	}
	return c
}

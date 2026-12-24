// Package main benchmarks two revisions of d8a against each other on one machine. See README.md.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/urfave/cli/v3"
)

func main() {
	app := &cli.Command{
		Name:  "bench",
		Usage: "Benchmark two revisions of d8a against each other",
		Commands: []*cli.Command{
			runCommand(), publishCommand(), siteCommand(), commentCommand(),
			{
				Name: "worker-child", Hidden: true,
				Action: func(ctx context.Context, c *cli.Command) error { return runWorkerChild(ctx, c.Args().First()) },
			},
			{
				Name: "seed-child", Hidden: true,
				Action: func(ctx context.Context, c *cli.Command) error { return seedTimingWheel(ctx, c.Args().First()) },
			},
			{
				Name: "receiver-child", Hidden: true, SkipFlagParsing: true,
				Action: func(ctx context.Context, c *cli.Command) error { return runReceiverChild(ctx, c.Args().Slice()) },
			},
		},
	}
	if err := app.Run(context.Background(), os.Args); err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
}

func runCommand() *cli.Command {
	return &cli.Command{
		Name:  "run",
		Usage: "Compare two builds of this tool, one per revision",
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "base", Usage: "Build of the base revision", Required: true},
			&cli.StringFlag{Name: "head", Usage: "Build of the head revision", Required: true},
			&cli.StringFlag{Name: "base-sha", Required: true},
			&cli.StringFlag{Name: "head-sha", Required: true},
			&cli.StringFlag{Name: "base-title"},
			&cli.StringFlag{Name: "head-title"},
			&cli.StringFlag{Name: "out", Value: "result.json"},
			&cli.StringFlag{Name: "only", Usage: "Run only scenarios whose name contains this"},
			&cli.StringFlag{Name: "dir", Usage: "Working directory; memory-backed gives steadier results", Value: "/dev/shm"},
			&cli.DurationFlag{Name: "budget", Usage: "No round starts that would end later", Value: 6 * time.Minute},
		},
		Action: func(_ context.Context, c *cli.Command) error {
			r := &runner{
				binaries: [2]string{c.String("base"), c.String("head")}, only: c.String("only"),
				deadline: time.Now().Add(c.Duration("budget")),
			}
			dir, err := os.MkdirTemp(c.String("dir"), "d8a-bench-")
			if err != nil {
				return err
			}
			defer func() { _ = os.RemoveAll(dir) }()
			if err := r.run(dir); err != nil {
				return err
			}
			res := r.result()
			res.Base = revision{SHA: c.String("base-sha"), Title: shorten(c.String("base-title"))}
			res.Head = revision{SHA: c.String("head-sha"), Title: shorten(c.String("head-title"))}
			if res.Env.FsyncSeconds, err = measureFsync("."); err != nil {
				return err
			}
			fmt.Print(res.table())
			return writeJSON(c.String("out"), res)
		},
	}
}

func shorten(s string) string {
	runes := []rune(s)
	return string(runes[:min(len(runes), maxTextLength/4)])
}

// cleanEnv replaces characters that validation rejects.
func cleanEnv(s string) string {
	return shorten(regexp.MustCompile(`[^\w .()/+:-]`).ReplaceAllString(s, " "))
}

func writeJSON(path string, v any) error {
	data, err := json.MarshalIndent(v, "", " ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644) //nolint:gosec // a public report
}

const minRounds = 3

type runner struct {
	binaries [2]string // base, head
	only     string
	deadline time.Time
	rounds   int
	samples  [2]map[string][]float64
}

func (r *runner) run(dir string) error {
	started := time.Now()
	r.samples = [2]map[string][]float64{{}, {}}
	var scenarios []scenario
	for _, s := range allScenarios() {
		if !strings.Contains(s.name(), r.only) {
			continue
		}
		if err := s.prepare(filepath.Join(dir, "workload")); err != nil {
			return fmt.Errorf("prepare %s: %w", s.name(), err)
		}
		scenarios = append(scenarios, s)
	}
	if len(scenarios) == 0 {
		return errors.New("no scenario matches")
	}
	fmt.Fprintf(os.Stderr, "generated the workload in %s\n", time.Since(started).Round(time.Millisecond))
	// The first samples are slower, so they don't count.
	for side := range 2 {
		if err := r.sample(scenarios[0], side, dir); err != nil {
			return fmt.Errorf("warm up %s: %w", scenarios[0].name(), err)
		}
	}
	r.samples = [2]map[string][]float64{{}, {}}
	var longest time.Duration
	for r.rounds < minRounds || time.Now().Add(longest).Before(r.deadline) {
		roundStart := time.Now()
		for _, s := range scenarios {
			// Swapping the order each round cancels out effects of running first or second.
			for turn := range 2 {
				side := (turn + r.rounds) % 2
				if err := r.sample(s, side, dir); err != nil {
					return fmt.Errorf("%s, %s: %w", s.name(), [2]string{"base", "head"}[side], err)
				}
			}
		}
		r.rounds++
		longest = max(longest, time.Since(roundStart))
		fmt.Fprintf(os.Stderr, "round %d took %s\n", r.rounds, time.Since(roundStart).Round(time.Millisecond))
	}
	return nil
}

func (r *runner) sample(s scenario, side int, dir string) error {
	workDir, err := os.MkdirTemp(dir, "sample-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(workDir) }()
	values, err := s.run(r.binaries[side], workDir)
	if err != nil {
		return err
	}
	for metric, value := range values {
		key := s.name() + "/" + metric
		r.samples[side][key] = append(r.samples[side][key], value)
	}
	return nil
}

func (r *runner) result() *result {
	res := &result{
		Schema: resultSchema, Created: time.Now().UTC().Truncate(time.Second), Rounds: r.rounds,
		Env: environment{CPU: cleanEnv(cpuModel()), Cores: runtime.NumCPU(), Go: cleanEnv(runtime.Version())},
	}
	var medians [2]map[string]float64
	for side := range medians {
		medians[side] = map[string]float64{}
		for key, values := range r.samples[side] {
			medians[side][key] = median(values)
			if strings.HasSuffix(key, "/"+rawPrefix+lostHits) {
				for _, v := range values {
					res.LostHits[side] += int64(v)
				}
			}
		}
	}
	for key, base := range r.samples[0] {
		if isRaw(key) {
			continue
		}
		name, metric, _ := strings.Cut(key, "/")
		c := compare(metricInfos[metric], base, r.samples[1][key])
		c.Scenario, c.Metric = name, metric
		res.Metrics = append(res.Metrics, c)
	}
	sort.Slice(res.Metrics, func(i, j int) bool {
		a, b := &res.Metrics[i], &res.Metrics[j]
		return a.Scenario+"/"+a.Metric < b.Scenario+"/"+b.Metric
	})
	res.BaseStorage.Model, res.BaseStorage.Points = fitModel(medians[0])
	res.Storage.Model, res.Storage.Points = fitModel(medians[1])
	return res
}

func cpuModel() string {
	data, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return runtime.GOARCH
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		if key, value, ok := strings.Cut(line, ":"); ok && strings.TrimSpace(key) == "model name" {
			return strings.TrimSpace(value)
		}
	}
	return runtime.GOARCH
}

// measureFsync returns the median time of a small write with fsync on the disk under dir.
func measureFsync(dir string) (float64, error) {
	file, err := os.CreateTemp(dir, "bench-fsync-")
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = file.Close()
		_ = os.Remove(file.Name())
	}()
	page := make([]byte, 4096)
	times := make([]float64, 0, 100)
	for i := range 100 {
		start := time.Now()
		if _, err := file.WriteAt(page, int64(i%8)*4096); err != nil {
			return 0, err
		}
		if err := file.Sync(); err != nil {
			return 0, err
		}
		times = append(times, time.Since(start).Seconds())
	}
	return median(times), nil
}

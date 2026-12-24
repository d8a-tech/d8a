package main

import (
	"context"
	_ "embed" // the report page
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/urfave/cli/v3"
)

//go:embed site/index.html
var indexPage []byte

func publishCommand() *cli.Command {
	return &cli.Command{
		Name:  "publish",
		Usage: "Check an untrusted result and record where it comes from",
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "in", Required: true},
			&cli.StringFlag{Name: "out", Required: true},
			&cli.IntFlag{Name: "pr", Usage: "Pull request number; none means master"},
			&cli.Int64Flag{Name: "run", Usage: "Workflow run ID", Required: true},
		},
		Action: func(_ context.Context, c *cli.Command) error {
			res, err := loadResult(c.String("in"))
			if err != nil {
				return err
			}
			res.Origin = &origin{Kind: "master", Run: c.Int64("run")}
			if pr := c.Int("pr"); pr > 0 {
				res.Origin.Kind, res.Origin.PR = "pr", pr
			}
			return writeJSON(c.String("out"), res)
		},
	}
}

func loadResult(path string) (*result, error) {
	file, err := os.Open(path) //nolint:gosec // given by the caller
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	return readResult(file)
}

func siteCommand() *cli.Command {
	return &cli.Command{
		Name:  "site",
		Usage: "Build the report site from published results",
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "results", Usage: "Directory searched for *.json", Required: true},
			&cli.StringFlag{Name: "out", Required: true},
		},
		Action: func(_ context.Context, c *cli.Command) error {
			return buildSite(c.String("results"), c.String("out"))
		},
	}
}

func buildSite(source, out string) error {
	var results []*result
	err := filepath.WalkDir(source, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() || filepath.Ext(path) != ".json" {
			return err
		}
		res, err := loadResult(path)
		if err == nil && res.Origin == nil {
			err = errors.New("the result has no origin")
		}
		if err != nil {
			// A result in an older format must not block the report of the others.
			fmt.Fprintf(os.Stderr, "skipping %s: %v\n", path, err)
			return nil
		}
		results = append(results, res)
		return nil
	})
	if err != nil {
		return err
	}
	sort.Slice(results, func(i, j int) bool { return results[i].Created.After(results[j].Created) })
	if err := os.MkdirAll(out, 0o755); err != nil { //nolint:gosec // a public site
		return err
	}
	if err := writeJSON(filepath.Join(out, "results.json"), results); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(out, "index.html"), indexPage, 0o644) //nolint:gosec // a public site
}

func commentCommand() *cli.Command {
	return &cli.Command{
		Name:  "comment",
		Usage: "Print a pull request comment for a published result",
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "in", Required: true},
			&cli.StringFlag{Name: "site", Usage: "URL of the report site", Required: true},
		},
		Action: func(_ context.Context, c *cli.Command) error {
			res, err := loadResult(c.String("in"))
			if err != nil {
				return err
			}
			if res.Origin == nil {
				return errors.New("the result was not published")
			}
			fmt.Printf("<!-- d8a-bench -->\n%s\n[Full report and storage projection](%s?run=%d)\n",
				res.table(), c.String("site"), res.Origin.Run)
			return nil
		},
	}
}

// table renders the comparison as Markdown.
func (r *result) table() string {
	var b strings.Builder
	changed := 0
	for i := range r.Metrics {
		if r.Metrics[i].Verdict != verdictSame {
			changed++
		}
	}
	fmt.Fprintf(&b, "### Benchmark: %s compared with %s\n\n", r.Head.SHA[:7], r.Base.SHA[:7])
	if changed == 0 {
		b.WriteString("No significant change.\n\n")
	} else {
		fmt.Fprintf(&b, "%d of %d metrics changed significantly.\n\n", changed, len(r.Metrics))
	}
	b.WriteString("| | Scenario | Metric | Base | Head | Change | 95% interval |\n|---|---|---|--:|--:|--:|--:|\n")
	marks := map[string]string{verdictSame: "", verdictBetter: "🟢", verdictWorse: "🔴"}
	for i := range r.Metrics {
		m := &r.Metrics[i]
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %+.1f%% | %+.1f%% to %+.1f%% |\n",
			marks[m.Verdict], m.Scenario, strings.ReplaceAll(m.Metric, "_", " "),
			formatValue(m.Base, m.Unit), formatValue(m.Head, m.Unit), m.Change*100, m.Low*100, m.High*100)
	}
	if r.LostHits != [2]int64{} {
		fmt.Fprintf(&b, "\n⚠️ Hits whose session was never closed, over all rounds: %d on base, %d on head.\n",
			r.LostHits[0], r.LostHits[1])
	}
	fmt.Fprintf(&b, "\n%d rounds on %s, %d cores. Lower is better everywhere.\n", r.Rounds, r.Env.CPU, r.Env.Cores)
	return b.String()
}

func formatValue(v float64, unit string) string {
	if unit == "B" && v >= 1<<20 {
		return fmt.Sprintf("%.1f MiB", v/(1<<20))
	}
	if unit == "B" && v >= 1<<10 {
		return fmt.Sprintf("%.1f KiB", v/(1<<10))
	}
	return strings.TrimSpace(fmt.Sprintf("%.1f %s", v, unit))
}

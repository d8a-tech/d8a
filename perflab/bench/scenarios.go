package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/valyala/fasthttp"
)

const (
	workloadSeed    = 42
	sampleTimeout   = 30 * time.Second
	loadConnections = 16
	// storageLookahead keeps the storage scenarios close to steady state; see workerSpec.Lookahead.
	storageLookahead = 10 * time.Minute
)

// measurements maps "scenario/metric" to one sample's value.
type measurements map[string]float64

// scenario runs one sample with the given build of the benchmark.
type scenario interface {
	name() string
	prepare(dir string) error
	run(binary, workDir string) (measurements, error)
}

// profile is steady traffic with one kind of session, used to measure storage.
type profile struct {
	Name              string  `json:"name"`
	SessionsPerSecond float64 `json:"sessions_per_second"`
	HitsPerSession    int     `json:"hits_per_session"`
	DurationSeconds   int     `json:"duration_seconds"`
	TimeoutSeconds    int     `json:"timeout_seconds"`
}

func (p *profile) duration() time.Duration { return time.Duration(p.DurationSeconds) * time.Second }

// span is long enough for the number of open sessions to stop growing.
func (p *profile) span() time.Duration {
	return p.duration() + time.Duration(p.TimeoutSeconds)*time.Second + storageLookahead + time.Minute
}

var storageProfiles = []profile{
	{Name: "bounces", SessionsPerSecond: 20, HitsPerSession: 1, DurationSeconds: 0, TimeoutSeconds: 600},
	{Name: "short", SessionsPerSecond: 4, HitsPerSession: 3, DurationSeconds: 60, TimeoutSeconds: 600},
	{Name: "typical", SessionsPerSecond: 1.5, HitsPerSession: 10, DurationSeconds: 300, TimeoutSeconds: 600},
	{Name: "long", SessionsPerSecond: 0.4, HitsPerSession: 60, DurationSeconds: 900, TimeoutSeconds: 600},
}

func allScenarios() []scenario {
	out := make([]scenario, 0, 4+len(storageProfiles))
	out = append(out,
		&receiverScenario{proto: protocolGA4},
		&receiverScenario{proto: protocolMatomo},
		&workerScenario{proto: protocolGA4},
		&workerScenario{proto: protocolMatomo},
	)
	for i := range storageProfiles {
		out = append(out, &storageScenario{profile: &storageProfiles[i]})
	}
	return out
}

const workerConfig = `filters:
  conditions:
    - name: internal
      type: exclude
      test_mode: false
      expression: 'inCidr(ip_address, "10.0.0.0/8")'
`

func workerArgs(workDir, proto string, timeout time.Duration, extra ...string) ([]string, error) {
	config := filepath.Join(workDir, "config.yaml")
	if err := os.WriteFile(config, []byte(workerConfig), 0o600); err != nil {
		return nil, err
	}
	return append([]string{
		"worker", "--config", config, "--protocol", proto, "--airgapped",
		"--warehouse-driver", "noop", "--device-detector-provider", "dd2",
		"--storage-bolt-directory", workDir,
		"--storage-queue-directory", filepath.Join(workDir, "queue"),
		"--storage-spool-directory", filepath.Join(workDir, "spool"),
		"--currency-destination-directory", filepath.Join(workDir, "currency"),
		"--sessions-timeout", timeout.String(),
		"--property-settings-split-by-max-events", "100",
		"--receiver-batch-timeout", "1h", // also the interval of the pings, which are of no use here
	}, extra...), nil
}

// runChild runs one sample in its own process and decodes the JSON it prints.
func runChild(out any, stdin io.Reader, binary string, args ...string) error {
	child := exec.Command(binary, args...) //nolint:gosec // the benchmark's own builds
	child.Env = append(os.Environ(), "GOMAXPROCS=4", "GOGC=100")
	child.Stdin = stdin
	var stderr strings.Builder
	child.Stderr = &stderr
	stdout, err := child.Output()
	if err != nil {
		return fmt.Errorf("%w\n%s", err, tail(stderr.String()))
	}
	return json.Unmarshal(stdout, out)
}

func tail(s string) string { return s[max(0, len(s)-2000):] }

func runWorker(binary string, spec *workerSpec) (*workerSample, error) {
	data, err := json.Marshal(spec)
	if err != nil {
		return nil, err
	}
	path := filepath.Join(spec.WorkDir, "spec.json")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return nil, err
	}
	seed := exec.Command(binary, "seed-child", spec.WorkDir) //nolint:gosec // the benchmark's own build
	if out, err := seed.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("seed the timing wheel: %w\n%s", err, out)
	}
	sample := &workerSample{}
	return sample, runChild(sample, nil, binary, "worker-child", path)
}

// workerScenario drains a queue of varied traffic until every session is closed.
type workerScenario struct {
	proto  string
	queue  string
	chunks []chunk
}

func (s *workerScenario) name() string { return "worker-" + s.proto }

func (s *workerScenario) prepare(dir string) error {
	const timeout = 10 * time.Minute
	const sessions = 1800
	requests := mixedTraffic(s.proto, sessions, 20*time.Minute, workloadSeed)
	// One more visitor, late enough for all other sessions to expire before.
	rng := rand.New(rand.NewPCG(workloadSeed, sessions)) //nolint:gosec // reproducible, not secret
	late := requests[len(requests)-1].at.Add(timeout + time.Minute)
	requests = append(requests, newRequest(rng, s.proto, newVisitor(rng, sessions), 0, late))
	s.queue = filepath.Join(dir, s.name())
	var err error
	s.chunks, err = writeQueue(s.queue, s.proto, requests, workloadSeed)
	return err
}

func (s *workerScenario) run(binary, workDir string) (measurements, error) {
	args, err := workerArgs(workDir, s.proto, 10*time.Minute, "--storage-spool-enabled=false")
	if err != nil {
		return nil, err
	}
	sample, err := runWorker(binary, &workerSpec{
		QueueSource: s.queue, WorkDir: workDir, Chunks: s.chunks, Args: args, Timeout: sampleTimeout,
		Lookahead: 24 * time.Hour,
	})
	if err != nil {
		return nil, err
	}
	n := float64(sample.Hits)
	last := s.chunks[len(s.chunks)-1]
	return measurements{
		rawPrefix + lostHits: n - float64(last.Hits) - float64(sample.Series[len(sample.Series)-1].HitsClosed),
		"cpu_per_hit":        sample.CPUSeconds / n * 1e6,
		"allocs_per_hit":     float64(sample.Allocs) / n,
		"bytes_per_hit":      float64(sample.AllocBytes) / n,
	}, nil
}

// storageScenario fills Bolt with steady traffic and stops with the sessions still open.
type storageScenario struct {
	profile *profile
	queue   string
	chunks  []chunk
}

func (s *storageScenario) name() string { return "storage-" + s.profile.Name }

func (s *storageScenario) prepare(dir string) error {
	s.queue = filepath.Join(dir, s.name())
	var err error
	s.chunks, err = writeQueue(s.queue, protocolGA4, steadyTraffic(s.profile, workloadSeed), workloadSeed)
	return err
}

func (s *storageScenario) run(binary, workDir string) (measurements, error) {
	sample, state, err := s.sample(binary, workDir)
	if err != nil {
		return nil, err
	}
	m := storageMetrics(sample, state)
	for key, value := range s.observations(sample, state) {
		m[rawPrefix+key] = value
	}
	return m, nil
}

// storageMetrics returns the compared metrics. The size of Bolt's file depends on the most hits
// stored at once, which varies with how far the queue runs ahead of the timing wheel. So the file
// is compared per hit stored at that moment.
func storageMetrics(sample *workerSample, state *boltState) measurements {
	return measurements{
		"cpu_per_hit":         sample.CPUSeconds / float64(sample.Hits) * 1e6,
		"disk_per_stored_hit": float64(state.HighWaterBytes) / max(1, float64(sample.PeakOpenHits)),
		"live_heap":           float64(sample.LiveHeapBytes),
		"peak_memory":         float64(sample.PeakAnonBytes),
	}
}

func (s *storageScenario) sample(binary, workDir string) (*workerSample, *boltState, error) {
	args, err := workerArgs(workDir, protocolGA4, time.Duration(s.profile.TimeoutSeconds)*time.Second)
	if err != nil {
		return nil, nil, err
	}
	sample, err := runWorker(binary, &workerSpec{
		QueueSource: s.queue, WorkDir: workDir, Chunks: s.chunks, Args: args, Timeout: sampleTimeout,
		Lookahead: storageLookahead,
	})
	if err != nil {
		return nil, nil, err
	}
	state, err := inspectBolt(filepath.Join(workDir, "bolt.db"))
	return sample, state, err
}

// receiverScenario sends requests over HTTP as fast as the receiver answers them.
type receiverScenario struct {
	proto    string
	requests [][]byte
	hits     int
}

const receiverRepeats = 4

func (s *receiverScenario) name() string { return "receiver-" + s.proto }

func (s *receiverScenario) prepare(string) error {
	p := benchProtocol(s.proto)
	for _, r := range mixedTraffic(s.proto, 1000, time.Minute, workloadSeed) {
		parsed, err := r.parse(p)
		if err != nil {
			return err
		}
		s.hits += len(parsed)
		s.requests = append(s.requests, r.rawHTTP())
	}
	return nil
}

func (s *receiverScenario) run(binary, workDir string) (measurements, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		return nil, err
	}
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	stdinReader, stdin := io.Pipe()
	var usage receiverUsage
	finished := make(chan error, 1)
	go func() {
		err := runChild(&usage, stdinReader, binary, "receiver-child",
			"receiver", "--config", filepath.Join(workDir, "none.yaml"), "--protocol", s.proto, "--airgapped",
			"--server-host", "127.0.0.1", "--server-port", port, "--warehouse-driver", "noop",
			"--storage-bolt-directory", workDir, "--storage-queue-directory", filepath.Join(workDir, "queue"),
			"--storage-spool-directory", filepath.Join(workDir, "spool"),
			"--currency-destination-directory", filepath.Join(workDir, "currency"))
		_ = stdinReader.CloseWithError(errors.New("the receiver exited"))
		finished <- err
	}()
	latencies, loadErr := s.load(address, stdin)
	_ = stdin.Close()
	if err := errors.Join(<-finished, loadErr); err != nil {
		return nil, err
	}
	n := float64(s.hits * receiverRepeats)
	return measurements{
		"cpu_per_hit":    usage.CPUSeconds / n * 1e6,
		"allocs_per_hit": float64(usage.Allocs) / n,
		"bytes_per_hit":  float64(usage.AllocBytes) / n,
		"latency_p50":    latencies[len(latencies)/2].Seconds() * 1e6,
		"latency_p99":    latencies[len(latencies)*99/100].Seconds() * 1e6,
	}, nil
}

func waitForPort(address string) error {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", address, time.Second)
		if err == nil {
			return conn.Close()
		}
		time.Sleep(20 * time.Millisecond)
	}
	return errors.New("the receiver did not start listening")
}

func (s *receiverScenario) load(address string, control io.Writer) ([]time.Duration, error) {
	if err := waitForPort(address); err != nil {
		return nil, err
	}
	if _, err := io.WriteString(control, "start\n"); err != nil {
		return nil, err
	}
	var wg sync.WaitGroup
	results := make([][]time.Duration, loadConnections)
	errs := make([]error, loadConnections)
	for i := range loadConnections {
		wg.Go(func() { results[i], errs[i] = s.sendShare(address, i) })
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	// The last batch goes to the queue a second after it began; wait for it, so it is always counted.
	time.Sleep(1200 * time.Millisecond)
	if _, err := io.WriteString(control, "stop\n"); err != nil {
		return nil, err
	}
	var all []time.Duration
	for _, r := range results {
		all = append(all, r...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	return all, nil
}

func (s *receiverScenario) sendShare(address string, share int) ([]time.Duration, error) {
	conn, err := net.Dial("tcp", address)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()
	reader := bufio.NewReader(conn)
	var response fasthttp.Response
	var latencies []time.Duration
	for range receiverRepeats {
		for i := share; i < len(s.requests); i += loadConnections {
			start := time.Now()
			if _, err := conn.Write(s.requests[i]); err != nil {
				return nil, err
			}
			if err := response.Read(reader); err != nil {
				return nil, err
			}
			if code := response.StatusCode(); code != fasthttp.StatusNoContent {
				return nil, fmt.Errorf("the receiver answered %d: %s", code, response.Body())
			}
			latencies = append(latencies, time.Since(start))
		}
	}
	return latencies, nil
}

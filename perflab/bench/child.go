package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/d8a-tech/d8a/pkg/bolt"
	"github.com/d8a-tech/d8a/pkg/cmd"
	"github.com/d8a-tech/d8a/pkg/protosessions"
	"github.com/sirupsen/logrus"
	bbolt "go.etcd.io/bbolt"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// workerSpec describes one worker run, executed in its own process. It ends once the worker has
// caught up with the last chunk.
type workerSpec struct {
	QueueSource string        `json:"queue_source"`
	WorkDir     string        `json:"work_dir"`
	Chunks      []chunk       `json:"chunks"`
	Args        []string      `json:"args"`
	Timeout     time.Duration `json:"timeout"`
	// Lookahead is how much virtual time may be queued ahead of the timing wheel. The wheel sleeps
	// for a second when it has nothing to close, so a short one leaves the worker idle.
	Lookahead time.Duration `json:"lookahead"`
}

// workerSample is what one worker run measured.
type workerSample struct {
	Hits          int64   `json:"hits"`
	CPUSeconds    float64 `json:"cpu_seconds"`
	Allocs        uint64  `json:"allocs"`
	AllocBytes    uint64  `json:"alloc_bytes"`
	PeakAnonBytes int64   `json:"peak_anon_bytes"`
	LiveHeapBytes uint64  `json:"live_heap_bytes"`
	// PeakOpenHits is the most hits stored at once. Bolt's file has the size it needed then.
	PeakOpenHits int64     `json:"peak_open_hits"`
	Series       []counter `json:"series"`
}

// settleTime lets the spool finish writing closed sessions in the background, so that their work is
// counted and they no longer take memory.
const settleTime = 500 * time.Millisecond

// counter is a snapshot of the worker's own metrics.
type counter struct {
	Buckets      uint64             `json:"buckets"`
	Batches      uint64             `json:"batches"`
	HitsReceived int64              `json:"hits_received"`
	HitsClosed   int64              `json:"hits_closed"`
	Seconds      map[string]float64 `json:"seconds"` // total time per step
}

const (
	stepBucket = "protosessions.process_bucket.duration"
	stepBatch  = "protosessions.process_batch.duration"
)

func snapshot(ctx context.Context, reader *sdkmetric.ManualReader) (counter, error) {
	c := counter{Seconds: map[string]float64{}}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		return c, err
	}
	for i := range data.ScopeMetrics {
		for _, m := range data.ScopeMetrics[i].Metrics {
			switch points := m.Data.(type) {
			case metricdata.Histogram[float64]:
				var count uint64
				for j := range points.DataPoints {
					count += points.DataPoints[j].Count
					c.Seconds[m.Name] += points.DataPoints[j].Sum
				}
				switch m.Name {
				case stepBucket:
					c.Buckets = count
				case stepBatch:
					c.Batches = count
				}
			case metricdata.Sum[int64]:
				var total int64
				for _, point := range points.DataPoints {
					total += point.Value
				}
				switch m.Name {
				case "protosessions.hits.received":
					c.HitsReceived = total
				case "protosessions.hits.closed":
					c.HitsClosed = total
				}
			}
		}
	}
	return c, nil
}

func cpuSeconds() float64 {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0
	}
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano()).Seconds()
}

// anonBytes is the resident memory that isn't backed by files, so without Bolt's mapped file.
func anonBytes() int64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		if value, ok := strings.CutPrefix(line, "RssAnon:"); ok {
			kb, _ := strconv.ParseInt(strings.Fields(value)[0], 10, 64)
			return kb * 1024
		}
	}
	return 0
}

// seedTimingWheel stores the first bucket to process, so the run starts at a known one. It needs
// its own process, because the KV can't be closed and keeps its file locked.
func seedTimingWheel(ctx context.Context, dir string) error {
	kv, err := bolt.NewBoltKV(filepath.Join(dir, "bolt_kv.db"))
	if err != nil {
		return err
	}
	backend := protosessions.NewGenericKVTimingWheelBackend("default", kv)
	return backend.SaveNextBucket(ctx, virtualStart.Unix())
}

// runWorkerChild runs d8a's worker command in this process and feeds it the prepared queue.
func runWorkerChild(ctx context.Context, specPath string) error {
	raw, err := os.ReadFile(specPath) //nolint:gosec // written by the parent process
	if err != nil {
		return err
	}
	var spec workerSpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		return err
	}
	logrus.SetOutput(os.Stderr)
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))

	ctx, cancel := context.WithTimeout(ctx, spec.Timeout)
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- cmd.Run(ctx, cancel, spec.Args) }()

	sample, err := feedAndMeasure(ctx, &spec, reader, stopped)
	if err != nil {
		return err
	}
	// Exits without a clean shutdown on purpose: that would spend time on flushing spools.
	return json.NewEncoder(os.Stdout).Encode(sample)
}

type feeder struct {
	spec *workerSpec
	next int
}

// feed links the chunks that end less than Lookahead after the wheel's position into the queue. The
// wheel only advances with new hits, so across a longer gap it gets the next chunk once it is idle.
func (f *feeder) feed(position time.Time) error {
	for f.next < len(f.spec.Chunks) {
		c := f.spec.Chunks[f.next]
		idle := f.next > 0 && !position.Before(f.spec.Chunks[f.next-1].End.Add(-chunkSpan))
		if c.End.After(position.Add(f.spec.Lookahead)) && !idle {
			return nil
		}
		target := filepath.Join(f.spec.WorkDir, "queue", c.File)
		if err := os.Link(filepath.Join(f.spec.QueueSource, c.File), target); err != nil {
			return err
		}
		f.next++
	}
	return nil
}

// done tells whether all hits were read and the wheel has caught up with the last chunk. When that
// chunk is late enough, every earlier session is closed by then. Closed hits are no criterion,
// because a revision may lose some.
func (f *feeder) done(c *counter, total int64) bool {
	if f.next < len(f.spec.Chunks) || c.HitsReceived < total {
		return false
	}
	last := f.spec.Chunks[len(f.spec.Chunks)-1].End.Add(-chunkSpan)
	return c.Buckets >= uint64(last.Unix()-virtualStart.Unix()) //nolint:gosec // always positive
}

func feedAndMeasure(
	ctx context.Context, spec *workerSpec, reader *sdkmetric.ManualReader, stopped <-chan error,
) (*workerSample, error) {
	f := &feeder{spec: spec}
	sample := &workerSample{}
	for _, c := range spec.Chunks {
		sample.Hits += int64(c.Hits)
	}
	if err := os.MkdirAll(filepath.Join(spec.WorkDir, "queue"), 0o750); err != nil {
		return nil, err
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	cpuBefore := cpuSeconds()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for tick := 0; ; tick++ {
		current, err := snapshot(ctx, reader)
		if err != nil {
			return nil, err
		}
		if n := len(sample.Series); n == 0 || current.Buckets >= sample.Series[n-1].Buckets+60 {
			sample.Series = append(sample.Series, current)
		}
		sample.PeakOpenHits = max(sample.PeakOpenHits, current.HitsReceived-current.HitsClosed)
		if tick%10 == 0 {
			sample.PeakAnonBytes = max(sample.PeakAnonBytes, anonBytes())
		}
		if f.done(&current, sample.Hits) {
			sample.Series = append(sample.Series, current)
			break
		}
		//nolint:gosec // a bucket count is far below the int64 range
		if err := f.feed(virtualStart.Add(time.Duration(current.Buckets) * time.Second)); err != nil {
			return nil, err
		}
		select {
		case err := <-stopped:
			return nil, fmt.Errorf("the worker stopped early: %w", errors.Join(err, ctx.Err()))
		case <-ctx.Done():
			return nil, fmt.Errorf("the worker did not finish in time, last metrics: %+v", current)
		case <-ticker.C:
		}
	}
	time.Sleep(settleTime)
	sample.CPUSeconds = cpuSeconds() - cpuBefore
	runtime.ReadMemStats(&after)
	sample.Allocs = after.Mallocs - before.Mallocs
	sample.AllocBytes = after.TotalAlloc - before.TotalAlloc
	runtime.GC()
	runtime.GC() // the second one frees what finalizers and sync.Pool still held
	runtime.ReadMemStats(&after)
	sample.LiveHeapBytes = after.HeapAlloc
	return sample, nil
}

// receiverUsage is the receiver process's resource use between "start" and "stop".
type receiverUsage struct {
	CPUSeconds float64 `json:"cpu_seconds"`
	Allocs     uint64  `json:"allocs"`
	AllocBytes uint64  `json:"alloc_bytes"`
}

// runReceiverChild runs d8a's receiver command; the parent sends the load and marks its start and
// end on stdin.
func runReceiverChild(ctx context.Context, args []string) error {
	logrus.SetOutput(os.Stderr)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- cmd.Run(ctx, cancel, args) }()
	lines := make(chan string)
	go func() {
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			lines <- scanner.Text()
		}
		close(lines)
	}()
	var before, after runtime.MemStats
	var cpuBefore float64
	for {
		select {
		case err := <-stopped:
			return fmt.Errorf("the receiver stopped early: %w", errors.Join(err, errors.New("no load was measured")))
		case line, open := <-lines:
			switch {
			case !open:
				return errors.New("the parent process is gone")
			case line == "start":
				runtime.ReadMemStats(&before)
				cpuBefore = cpuSeconds()
			case line == "stop":
				cpu := cpuSeconds() - cpuBefore
				runtime.ReadMemStats(&after)
				return json.NewEncoder(os.Stdout).Encode(receiverUsage{
					CPUSeconds: cpu, Allocs: after.Mallocs - before.Mallocs,
					AllocBytes: after.TotalAlloc - before.TotalAlloc,
				})
			}
		}
	}
}

// boltState is what a stopped worker left in its Bolt file.
type boltState struct {
	OpenSessions int64 `json:"open_sessions"`
	OpenHits     int64 `json:"open_hits"`
	HitBytes     int64 `json:"hit_bytes"`
	// HitPages estimates the pages that hold the hits, see hitPages.
	HitPages       float64 `json:"hit_pages"`
	HighWaterBytes int64   `json:"high_water_bytes"` // pages ever used: the file never gets smaller
	FileBytes      int64   `json:"file_bytes"`
}

func inspectBolt(path string) (*boltState, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{ReadOnly: true, Timeout: 5 * time.Second})
	if err != nil {
		return nil, err
	}
	defer func() { _ = db.Close() }()
	state := &boltState{FileBytes: info.Size()}
	err = db.View(func(tx *bbolt.Tx) error {
		state.HighWaterBytes = tx.Size()
		root := tx.Bucket([]byte("protosessions"))
		if root == nil {
			return errors.New("no protosessions bucket")
		}
		return root.ForEachBucket(func(name []byte) error {
			var size int64
			err := root.Bucket(name).ForEach(func(k, v []byte) error {
				state.OpenHits++
				size += int64(len(k) + len(v))
				return nil
			})
			state.OpenSessions++
			state.HitBytes += size
			state.HitPages += hitPages(float64(size))
			return err
		})
	})
	return state, err
}

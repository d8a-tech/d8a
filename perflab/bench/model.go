package main

import (
	"fmt"
	"math"
	"sort"
	"strings"
)

// rawPrefix marks values that only feed the storage model and are not compared.
const rawPrefix = "raw:"

// lostHits counts hits whose session was never closed, although its time had passed.
const lostHits = "lost_hits"

// storageModel predicts Bolt's disk and memory use and the time its steps take. Sizes are in bytes,
// times in seconds, measured without the cost of fsync.
type storageModel struct {
	HitBytes               float64 `json:"hit_bytes"`
	DiskPerSession         float64 `json:"disk_per_session"`
	DiskPerHitPage         float64 `json:"disk_per_hit_page"`
	HeapBase               float64 `json:"heap_base"`
	HeapPerSession         float64 `json:"heap_per_session"`
	HeapPerDecodedHit      float64 `json:"heap_per_decoded_hit"`
	BucketBase             float64 `json:"bucket_base"`
	BucketPerOpenSession   float64 `json:"bucket_per_open_session"`
	BucketPerClosedSession float64 `json:"bucket_per_closed_session"`
	BucketPerClosedHit     float64 `json:"bucket_per_closed_hit"`
	BatchBase              float64 `json:"batch_base"`
	BatchPerHit            float64 `json:"batch_per_hit"`
}

// spoolSessions is how many closed sessions the in-memory spool collects before it writes them to
// disk: the default of sessions.WithMaxSessions. Until then it holds their decoded hits. The last batch
// read from the queue also stays in memory, until the next one.
const spoolSessions = 100

// storagePoint is the state one profile ended in, kept to show how well the model fits.
type storagePoint struct {
	Profile      string  `json:"profile"`
	OpenSessions float64 `json:"open_sessions"`
	OpenHits     float64 `json:"open_hits"`
	Disk         float64 `json:"disk"`
	DiskModel    float64 `json:"disk_model"`
	LiveHeap     float64 `json:"live_heap"`
	HeapModel    float64 `json:"heap_model"`
	PeakMemory   float64 `json:"peak_memory"`
}

// hitPages estimates how many pages of Bolt's file the hits of one session take. A session has its
// own B+tree: one page while its hits fit there, otherwise a branch page and leaves that are half
// full, because hits are inserted in random order. The report has the same formula.
func hitPages(size float64) float64 {
	const page = 4096
	if size <= page-100 {
		return 1
	}
	return 1 + size/(page/2)
}

// observations returns what the model needs from one sample. Interval values are sums, so that
// their medians over the rounds stay consistent.
func (s *storageScenario) observations(sample *workerSample, state *boltState) measurements {
	spooled := sample.Series[len(sample.Series)-1].HitsClosed / int64(s.profile.HitsPerSession) % spoolSessions
	m := measurements{
		"open_sessions": float64(state.OpenSessions),
		"peak_ratio":    float64(sample.PeakOpenHits) / max(1, float64(state.OpenHits)),
		"open_hits":     float64(state.OpenHits),
		"disk":          float64(state.HighWaterBytes),
		"hit_pages":     state.HitPages,
		"decoded_hits":  float64(spooled*int64(s.profile.HitsPerSession)) + float64(s.chunks[len(s.chunks)-1].Hits),
		"hit_bytes":     float64(state.HitBytes) / max(1, float64(state.OpenHits)),
	}
	// The run is cut into parts: the open sessions grow, so each part sees another number of them.
	const parts = 4
	for part := range parts {
		first := sample.Series[(len(sample.Series)-1)*part/parts]
		last := sample.Series[(len(sample.Series)-1)*(part+1)/parts]
		open := (s.openSessions(&first) + s.openSessions(&last)) / 2
		buckets := float64(last.Buckets - first.Buckets)
		closed := float64(last.HitsClosed - first.HitsClosed)
		prefix := fmt.Sprintf("part%d_", part)
		m[prefix+"buckets"] = buckets
		m[prefix+"open_seconds"] = open * buckets
		m[prefix+"closed_sessions"] = closed / float64(s.profile.HitsPerSession)
		m[prefix+"closed_hits"] = closed
		m[prefix+"bucket_time"] = last.Seconds[stepBucket] - first.Seconds[stepBucket]
		m[prefix+"batches"] = float64(last.Batches - first.Batches)
		m[prefix+"hits"] = float64(last.HitsReceived - first.HitsReceived)
		m[prefix+"batch_time"] = last.Seconds[stepBatch] - first.Seconds[stepBatch]
	}
	return m
}

func (s *storageScenario) openSessions(c *counter) float64 {
	if c.Batches == 0 {
		return 0
	}
	fed := s.chunks[min(int(c.Batches), len(s.chunks))-1].End.Sub(virtualStart).Seconds() //nolint:gosec // small
	return s.profile.SessionsPerSecond*fed - float64(c.HitsClosed)/float64(s.profile.HitsPerSession)
}

// fitModel fits the storage model to the medians of the storage scenarios.
func fitModel(medians map[string]float64) (*storageModel, []storagePoint) {
	var disk, heap, bucket, batch regression
	model := &storageModel{}
	points := make([]storagePoint, 0, len(storageProfiles))
	for i := range storageProfiles {
		prefix := "storage-" + storageProfiles[i].Name + "/"
		raw := func(key string) float64 { return medians[prefix+rawPrefix+key] }
		p := storagePoint{
			Profile: storageProfiles[i].Name, OpenSessions: raw("open_sessions"), OpenHits: raw("open_hits"),
			Disk: raw("disk"), LiveHeap: medians[prefix+"live_heap"],
			PeakMemory: medians[prefix+"peak_memory"],
		}
		points = append(points, p)
		model.HitBytes += raw("hit_bytes") / float64(len(storageProfiles))
		disk.add(p.Disk, p.OpenSessions*raw("peak_ratio"), raw("hit_pages")*raw("peak_ratio"))
		heap.add(p.LiveHeap, 1, p.OpenSessions, raw("decoded_hits"))
		for part := 0; ; part++ {
			at := func(key string) float64 { return raw(fmt.Sprintf("part%d_%s", part, key)) }
			if at("bucket_time") == 0 {
				break
			}
			bucket.add(at("bucket_time"), at("buckets"), at("open_seconds"), at("closed_sessions"), at("closed_hits"))
			batch.add(at("batch_time"), at("batches"), at("hits"))
		}
	}
	d, h, k, b := disk.solve(2), heap.solve(3), bucket.solve(4), batch.solve(2)
	model.DiskPerSession, model.DiskPerHitPage = d[0], d[1]
	model.HeapBase, model.HeapPerSession, model.HeapPerDecodedHit = h[0], h[1], h[2]
	model.BucketBase, model.BucketPerOpenSession = k[0], k[1]
	model.BucketPerClosedSession, model.BucketPerClosedHit = k[2], k[3]
	model.BatchBase, model.BatchPerHit = b[0], b[1]
	for i := range points {
		raw := func(key string) float64 { return medians["storage-"+points[i].Profile+"/"+rawPrefix+key] }
		points[i].DiskModel = (d[0]*points[i].OpenSessions + d[1]*raw("hit_pages")) * raw("peak_ratio")
		points[i].HeapModel = h[0] + h[1]*points[i].OpenSessions +
			h[2]*raw("decoded_hits")
	}
	return model, points
}

// regression is a least squares fit with coefficients that can't be negative, because none of the
// costs here can. Every observation counts by its relative error.
type regression struct {
	rows    [][]float64
	targets []float64
}

func (r *regression) add(target float64, features ...float64) {
	if target <= 0 {
		return
	}
	row := make([]float64, len(features))
	for i, f := range features {
		row[i] = f / target
	}
	r.rows = append(r.rows, row)
	r.targets = append(r.targets, 1)
}

func (r *regression) solve(size int) []float64 {
	coefficients := make([]float64, size)
	residuals := append([]float64(nil), r.targets...)
	for range 20_000 {
		var change float64
		for j := range size {
			var dot, norm float64
			for i, row := range r.rows {
				dot += row[j] * residuals[i]
				norm += row[j] * row[j]
			}
			if norm == 0 {
				continue
			}
			next := max(0, coefficients[j]+dot/norm)
			delta := next - coefficients[j]
			for i, row := range r.rows {
				residuals[i] -= delta * row[j]
			}
			coefficients[j] = next
			change = max(change, math.Abs(delta)*math.Sqrt(norm))
		}
		if change < 1e-12 {
			break
		}
	}
	return coefficients
}

func median(values []float64) float64 {
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	n := len(sorted)
	if n == 0 {
		return 0
	}
	return (sorted[(n-1)/2] + sorted[n/2]) / 2
}

func isRaw(key string) bool { return strings.Contains(key, "/"+rawPrefix) }
